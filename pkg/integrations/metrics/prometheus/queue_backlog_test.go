package prometheus

import (
	"testing"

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
