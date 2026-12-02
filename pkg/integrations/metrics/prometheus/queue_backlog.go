package prometheus

import (
	"maps"
	"slices"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

type QueueBacklog struct {
	Queue            string
	WorkflowName     string
	Count            int64
	OldestAgeSeconds float64
}

type queueBacklogSnapshot struct {
	rows       []QueueBacklog
	observedAt int64
}

type queueBacklogCollector struct {
	mu      sync.RWMutex
	tenants map[string]queueBacklogSnapshot
}

var (
	TenantQueueBacklogs = &queueBacklogCollector{tenants: make(map[string]queueBacklogSnapshot)}

	queueSizeDesc = prometheus.NewDesc(string(TenantQueueSizeTotal), "Number of queued items per queue and workflow",
		[]string{"tenant_id", "queue", "workflow_name"}, nil)
	queueOldestDesc = prometheus.NewDesc(string(TenantQueueOldestItemAgeSeconds), "Age in seconds of the oldest queued item per queue and workflow",
		[]string{"tenant_id", "queue", "workflow_name"}, nil)
	queueObservedAtDesc = prometheus.NewDesc(string(TenantQueueBacklogObservedAtSeconds), "Unix time in seconds at the start of the latest successful queue backlog read",
		[]string{"tenant_id"}, nil)
)

func init() {
	prometheus.MustRegister(TenantQueueBacklogs)
}

func (c *queueBacklogCollector) Set(tenant string, rows []QueueBacklog, observedAt int64) {
	snapshot := queueBacklogSnapshot{rows: slices.Clone(rows), observedAt: observedAt}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(rows) == 0 {
		delete(c.tenants, tenant)
		return
	}
	c.tenants[tenant] = snapshot
}

// Invalidate keeps the last counts available for monitoring but removes their freshness marker.
func (c *queueBacklogCollector) Invalidate(tenant string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if snapshot, ok := c.tenants[tenant]; ok {
		snapshot.observedAt = 0
		c.tenants[tenant] = snapshot
	}
}

func (c *queueBacklogCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- queueSizeDesc
	ch <- queueOldestDesc
	ch <- queueObservedAtDesc
}

func (c *queueBacklogCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	tenants := maps.Clone(c.tenants)
	c.mu.RUnlock()
	// Metric values come from the same immutable snapshot even if a poll completes during collection.
	for tenant, snapshot := range tenants {
		if snapshot.observedAt > 0 {
			ch <- prometheus.MustNewConstMetric(queueObservedAtDesc, prometheus.GaugeValue, float64(snapshot.observedAt), tenant)
		}
		for _, row := range snapshot.rows {
			ch <- prometheus.MustNewConstMetric(queueSizeDesc, prometheus.GaugeValue, float64(row.Count), tenant, row.Queue, row.WorkflowName)
			ch <- prometheus.MustNewConstMetric(queueOldestDesc, prometheus.GaugeValue, row.OldestAgeSeconds, tenant, row.Queue, row.WorkflowName)
		}
	}
}
