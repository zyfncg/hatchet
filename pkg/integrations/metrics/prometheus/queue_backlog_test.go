package prometheus

import (
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func TestQueueBacklogCollectionKeepsOneBatchDuringUpdate(t *testing.T) {
	c := &queueBacklogCollector{tenants: make(map[string]queueBacklogSnapshot)}
	c.Set("test-tenant", []QueueBacklog{{Queue: "test-queue", Count: 1, OldestAgeSeconds: 2}}, 100)
	metrics := make(chan prometheus.Metric)
	go func() {
		c.Collect(metrics)
		close(metrics)
	}()
	first := <-metrics
	c.Set("test-tenant", []QueueBacklog{{Queue: "test-queue", Count: 5, OldestAgeSeconds: 3}}, 101)
	values := map[*prometheus.Desc]float64{}
	read := func(metric prometheus.Metric) {
		var sample dto.Metric
		require.NoError(t, metric.Write(&sample))
		values[metric.Desc()] = sample.GetGauge().GetValue()
	}
	read(first)
	for metric := range metrics {
		read(metric)
	}
	require.Equal(t, map[*prometheus.Desc]float64{queueObservedAtDesc: 100, queueSizeDesc: 1, queueOldestDesc: 2}, values)
}

func TestSlotSnapshotCollectionKeepsOneBatchDuringUpdate(t *testing.T) {
	c := &slotSnapshotCollector{tenants: make(map[string]tenantSlotSnapshot)}
	worker := WorkerSlotIdentity{ID: uuid.New(), Name: "test-worker"}
	publish := func(observedAt int64, used int) {
		counts := SlotCounts{Used: used, Available: 1 - used, ObservedAt: observedAt}
		c.Set("test-tenant", map[WorkerSlotIdentity]SlotCounts{worker: counts},
			map[string]QueueSlotSample{"test-queue": {ActiveWorkers: 1, Slots: &counts}})
	}
	publish(100, 0)
	metrics := make(chan prometheus.Metric)
	go func() {
		c.Collect(metrics)
		close(metrics)
	}()
	<-metrics
	publish(101, 1)
	values := map[*prometheus.Desc]float64{}
	for metric := range metrics {
		var sample dto.Metric
		require.NoError(t, metric.Write(&sample))
		values[metric.Desc()] = sample.GetGauge().GetValue()
	}
	require.Equal(t, float64(100), values[workerSlots.observedAt])
	require.Equal(t, float64(100), values[queueSlots.observedAt])
	require.Contains(t, values, workerSlots.used)
	require.Contains(t, values, queueSlots.used)
	require.Zero(t, values[workerSlots.used])
	require.Zero(t, values[queueSlots.used])
}
