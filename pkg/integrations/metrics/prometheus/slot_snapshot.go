package prometheus

import (
	"maps"
	"sync"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

type WorkerSlotIdentity struct {
	ID   uuid.UUID
	Name string
}

type SlotCounts struct {
	Used       int
	Available  int
	ObservedAt int64
}

type QueueSlotSample struct {
	ActiveWorkers int
	Slots         *SlotCounts
}

type tenantSlotSnapshot struct {
	workers map[WorkerSlotIdentity]SlotCounts
	queues  map[string]QueueSlotSample
}

type slotSnapshotCollector struct {
	mu      sync.RWMutex
	tenants map[string]tenantSlotSnapshot
}

type slotDescriptors struct {
	total, used, available, observedAt *prometheus.Desc
}

var (
	TenantSlotSnapshots = &slotSnapshotCollector{tenants: make(map[string]tenantSlotSnapshot)}
	workerSlotLabels    = []string{"tenant_id", "worker_id", "worker_name"}
	queueSlotLabels     = []string{"tenant_id", "queue"}
	workerSlots         = slotDescriptors{
		prometheus.NewDesc(string(TenantWorkerSlotsTotal), "Total number of slots per worker pool", workerSlotLabels, nil),
		prometheus.NewDesc(string(TenantUsedWorkerSlotsTotal), "Number of used slots per worker pool", workerSlotLabels, nil),
		prometheus.NewDesc(string(TenantAvailableWorkerSlotsTotal), "Number of available slots per worker pool", workerSlotLabels, nil),
		prometheus.NewDesc(string(TenantWorkerSlotObservedAtSeconds), "Unix time of the worker slot observation", workerSlotLabels, nil),
	}
	queueSlots = slotDescriptors{
		prometheus.NewDesc(string(TenantQueueWorkerSlotsTotal), "Total number of worker slots per queue", queueSlotLabels, nil),
		prometheus.NewDesc(string(TenantQueueUsedWorkerSlotsTotal), "Number of used worker slots per queue", queueSlotLabels, nil),
		prometheus.NewDesc(string(TenantQueueAvailableWorkerSlotsTotal), "Number of available worker slots per queue", queueSlotLabels, nil),
		prometheus.NewDesc(string(TenantQueueSlotObservedAtSeconds), "Unix time of the queue slot observation", queueSlotLabels, nil),
	}
	queueActiveDesc = prometheus.NewDesc(string(TenantQueueActiveWorkersTotal), "Number of active workers per queue", queueSlotLabels, nil)
)

func init() {
	prometheus.MustRegister(TenantSlotSnapshots)
}

// Set publishes maps and values owned by this snapshot. Callers build a new map before making changes.
func (c *slotSnapshotCollector) Set(tenant string, workers map[WorkerSlotIdentity]SlotCounts, queues map[string]QueueSlotSample) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(workers) == 0 && len(queues) == 0 {
		delete(c.tenants, tenant)
		return
	}
	c.tenants[tenant] = tenantSlotSnapshot{workers: workers, queues: queues}
}

func (c *slotSnapshotCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []slotDescriptors{workerSlots, queueSlots} {
		ch <- desc.total
		ch <- desc.used
		ch <- desc.available
		ch <- desc.observedAt
	}
	ch <- queueActiveDesc
}

func (c *slotSnapshotCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	tenants := maps.Clone(c.tenants)
	c.mu.RUnlock()
	for tenant, snapshot := range tenants {
		for worker, slots := range snapshot.workers {
			workerSlots.collect(ch, slots, tenant, worker.ID.String(), worker.Name)
		}
		for queue, sample := range snapshot.queues {
			ch <- prometheus.MustNewConstMetric(queueActiveDesc, prometheus.GaugeValue, float64(sample.ActiveWorkers), tenant, queue)
			if sample.Slots != nil {
				queueSlots.collect(ch, *sample.Slots, tenant, queue)
			}
		}
	}
}

func (d slotDescriptors) collect(ch chan<- prometheus.Metric, slots SlotCounts, labels ...string) {
	ch <- prometheus.MustNewConstMetric(d.total, prometheus.GaugeValue, float64(slots.Used+slots.Available), labels...)
	ch <- prometheus.MustNewConstMetric(d.used, prometheus.GaugeValue, float64(slots.Used), labels...)
	ch <- prometheus.MustNewConstMetric(d.available, prometheus.GaugeValue, float64(slots.Available), labels...)
	if slots.ObservedAt > 0 {
		ch <- prometheus.MustNewConstMetric(d.observedAt, prometheus.GaugeValue, float64(slots.ObservedAt), labels...)
	}
}
