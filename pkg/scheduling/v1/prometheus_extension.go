package v1

import (
	"context"
	"strconv"
	"sync"

	"github.com/google/uuid"

	"github.com/hatchet-dev/hatchet/pkg/integrations/metrics/prometheus"
	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
	"github.com/hatchet-dev/hatchet/pkg/telemetry"
)

type PrometheusExtension struct {
	mu                    sync.RWMutex
	tenants               map[uuid.UUID]*sqlcv1.Tenant
	tenantIdToWorkerSlots map[uuid.UUID]map[WorkerPromLabels]prometheus.SlotCounts
	tenantIdToLabelPairs  map[uuid.UUID]map[LabelPairPromLabels]struct{}
	tenantIdToQueueSlots  map[uuid.UUID]map[string]prometheus.QueueSlotSample

	promGate *prometheus.Gate
}

func NewPrometheusExtension(promGate *prometheus.Gate) *PrometheusExtension {
	return &PrometheusExtension{
		tenants:               make(map[uuid.UUID]*sqlcv1.Tenant),
		tenantIdToWorkerSlots: make(map[uuid.UUID]map[WorkerPromLabels]prometheus.SlotCounts),
		tenantIdToLabelPairs:  make(map[uuid.UUID]map[LabelPairPromLabels]struct{}),
		tenantIdToQueueSlots:  make(map[uuid.UUID]map[string]prometheus.QueueSlotSample),
		promGate:              promGate,
	}
}

func (p *PrometheusExtension) SetTenants(tenants []*sqlcv1.Tenant) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, tenant := range tenants {
		p.tenants[tenant.ID] = tenant
	}
}

type WorkerPromLabels = prometheus.WorkerSlotIdentity

type WorkerLabelPair struct {
	Key   string
	Value string
}

// LabelPairPromLabels identifies a label-pair slot series: one worker label pair
// combined with one slot type.
type LabelPairPromLabels struct {
	WorkerLabelPair
	SlotType string
}

type QueueSlotUtilization struct {
	ActiveWorkers    int
	UtilizedSlots    int
	NonUtilizedSlots int
	HasWarmedWorker  bool
}

func workerLabelPairs(labels []*sqlcv1.ListManyWorkerLabelsRow) []WorkerLabelPair {
	pairs := make([]WorkerLabelPair, 0, len(labels))
	seen := make(map[WorkerLabelPair]struct{}, len(labels))

	for _, label := range labels {
		var value string

		switch {
		case label.StrValue.Valid:
			value = label.StrValue.String
		case label.IntValue.Valid:
			value = strconv.Itoa(int(label.IntValue.Int32))
		default:
			continue
		}

		pair := WorkerLabelPair{Key: label.Key, Value: value}

		if _, ok := seen[pair]; ok {
			continue
		}

		seen[pair] = struct{}{}
		pairs = append(pairs, pair)
	}

	return pairs
}

func (p *PrometheusExtension) ReportSnapshot(ctx context.Context, tenantId uuid.UUID, input *SnapshotInput) {
	ctx, span := telemetry.NewSpan(ctx, "prometheus-extension-report-snapshot")
	defer span.End()

	p.mu.Lock()
	defer p.mu.Unlock()

	tenantIdStr := tenantId.String()

	telemetry.WithAttributes(span,
		telemetry.AttributeKV{Key: "tenant.id", Value: tenantIdStr},
		telemetry.AttributeKV{Key: "snapshot.worker_count", Value: len(input.Workers)},
	)

	tenantMetricsEnabled := p.promGate.Enabled(ctx, tenantId)

	workerPromLabelsToSlotData := make(map[WorkerPromLabels]*SlotUtilization)
	labelPairsToSlotData := make(map[LabelPairPromLabels]*SlotUtilization)
	queueToSlotData := make(map[string]*QueueSlotUtilization, len(input.Queues))

	for _, queueName := range input.Queues {
		if queueName == "" {
			continue
		}
		queueToSlotData[queueName] = &QueueSlotUtilization{}
	}

	workersWithActions := 0

	for workerId, utilization := range input.WorkerSlotUtilization {
		worker, ok := input.Workers[workerId]
		if !ok {
			continue
		}

		promLabels := WorkerPromLabels{
			ID:   worker.WorkerId,
			Name: worker.Name,
		}

		data, ok := workerPromLabelsToSlotData[promLabels]
		if ok {
			data.UtilizedSlots += utilization.UtilizedSlots
			data.NonUtilizedSlots += utilization.NonUtilizedSlots
		} else {
			workerPromLabelsToSlotData[promLabels] = &SlotUtilization{
				UtilizedSlots:    utilization.UtilizedSlots,
				NonUtilizedSlots: utilization.NonUtilizedSlots,
			}
		}

		if len(worker.Actions) > 0 {
			workersWithActions++
			seenActions := make(map[string]struct{}, len(worker.Actions))
			warmed := utilization.UtilizedSlots+utilization.NonUtilizedSlots > 0

			for _, actionId := range worker.Actions {
				if actionId == "" {
					continue
				}
				if _, seen := seenActions[actionId]; seen {
					continue
				}
				seenActions[actionId] = struct{}{}

				qData, ok := queueToSlotData[actionId]
				if !ok {
					qData = &QueueSlotUtilization{}
					queueToSlotData[actionId] = qData
				}
				qData.ActiveWorkers++
				if warmed {
					qData.UtilizedSlots += utilization.UtilizedSlots
					qData.NonUtilizedSlots += utilization.NonUtilizedSlots
					qData.HasWarmedWorker = true
				}
			}
		}

		// A worker's slots count towards every (key, value) label pair it carries,
		// so series for different label keys overlap and should not be summed
		// across keys. Slot types are disjoint capacity pools, so summing across
		// slot types is fine.
		for _, pair := range workerLabelPairs(worker.Labels) {
			for slotType, typeUtilization := range input.WorkerSlotUtilizationByType[workerId] {
				seriesLabels := LabelPairPromLabels{
					WorkerLabelPair: pair,
					SlotType:        slotType,
				}

				pairData, ok := labelPairsToSlotData[seriesLabels]
				if ok {
					pairData.UtilizedSlots += typeUtilization.UtilizedSlots
					pairData.NonUtilizedSlots += typeUtilization.NonUtilizedSlots
				} else {
					labelPairsToSlotData[seriesLabels] = &SlotUtilization{
						UtilizedSlots:    typeUtilization.UtilizedSlots,
						NonUtilizedSlots: typeUtilization.NonUtilizedSlots,
					}
				}
			}
		}
	}

	if known, ok := p.tenantIdToLabelPairs[tenantId]; ok {
		for pair := range known {
			if _, stillActive := labelPairsToSlotData[pair]; !stillActive {
				prometheus.TenantWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
				prometheus.TenantUsedWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
				prometheus.TenantAvailableWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
			}
		}
	}

	previousWorkers := p.tenantIdToWorkerSlots[tenantId]
	currentWorkers := make(map[WorkerPromLabels]prometheus.SlotCounts, len(workerPromLabelsToSlotData))
	for promLabels, utilization := range workerPromLabelsToSlotData {
		// Skip setting gauge values for workers with no slots yet to avoid reporting
		// transient 0-slot state between worker registration and slot replenishment.
		if tenantMetricsEnabled && utilization.UtilizedSlots+utilization.NonUtilizedSlots > 0 {
			currentWorkers[promLabels] = prometheus.SlotCounts{
				Used: utilization.UtilizedSlots, Available: utilization.NonUtilizedSlots, ObservedAt: input.ObservedAt,
			}
		} else if previous, ok := previousWorkers[promLabels]; ok {
			currentWorkers[promLabels] = previous
		}
	}

	currentPairs := make(map[LabelPairPromLabels]struct{}, len(labelPairsToSlotData))
	for pair, utilization := range labelPairsToSlotData {
		currentPairs[pair] = struct{}{}

		usedSlots := float64(utilization.UtilizedSlots)
		availableSlots := float64(utilization.NonUtilizedSlots)

		// Same transient 0-slot rule as the per-worker gauges: writing a 0 total
		// would make utilization queries divide by zero during replenishment gaps.
		if usedSlots+availableSlots == 0 {
			continue
		}

		if !tenantMetricsEnabled {
			continue
		}

		prometheus.TenantWorkerLabelSlots.WithLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType).Set(usedSlots + availableSlots)
		prometheus.TenantUsedWorkerLabelSlots.WithLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType).Set(usedSlots)
		prometheus.TenantAvailableWorkerLabelSlots.WithLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType).Set(availableSlots)
	}

	p.tenantIdToWorkerSlots[tenantId] = currentWorkers
	p.tenantIdToLabelPairs[tenantId] = currentPairs

	// When workers are present but none has loaded its action set yet (between
	// initial worker discovery and the first replenish cycle), skip updating per-queue
	// gauges so leased queues do not transiently report 0 active workers.
	previousQueues := p.tenantIdToQueueSlots[tenantId]
	currentQueues := previousQueues
	if len(input.Workers) == 0 || workersWithActions > 0 {
		currentQueues = make(map[string]prometheus.QueueSlotSample, len(queueToSlotData))
		for queueName, qData := range queueToSlotData {
			if !tenantMetricsEnabled {
				if previous, ok := previousQueues[queueName]; ok {
					currentQueues[queueName] = previous
				}
				continue
			}

			// Preserve previous slot values during transient replenishment gaps when
			// active workers exist on the queue but none has warmed slots yet. The
			// retained values keep their original observation timestamp.
			sample := prometheus.QueueSlotSample{ActiveWorkers: qData.ActiveWorkers, Slots: previousQueues[queueName].Slots}
			if qData.ActiveWorkers == 0 || qData.HasWarmedWorker {
				sample.Slots = &prometheus.SlotCounts{
					Used: qData.UtilizedSlots, Available: qData.NonUtilizedSlots, ObservedAt: input.ObservedAt,
				}
			}
			currentQueues[queueName] = sample
		}
	}
	p.tenantIdToQueueSlots[tenantId] = currentQueues
	prometheus.TenantSlotSnapshots.Set(tenantIdStr, currentWorkers, currentQueues)
}

func (p *PrometheusExtension) PostAssign(tenantId uuid.UUID, input *PostAssignInput) {}

func (p *PrometheusExtension) deleteGaugesForTenant(tenantId uuid.UUID) {
	tenantIdStr := tenantId.String()

	prometheus.TenantSlotSnapshots.Set(tenantIdStr, nil, nil)
	delete(p.tenantIdToWorkerSlots, tenantId)
	delete(p.tenantIdToQueueSlots, tenantId)

	if known, ok := p.tenantIdToLabelPairs[tenantId]; ok {
		for pair := range known {
			prometheus.TenantWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
			prometheus.TenantUsedWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
			prometheus.TenantAvailableWorkerLabelSlots.DeleteLabelValues(tenantIdStr, pair.Key, pair.Value, pair.SlotType)
		}

		delete(p.tenantIdToLabelPairs, tenantId)
	}

	delete(p.tenants, tenantId)
}

func (p *PrometheusExtension) CleanupTenant(tenantId uuid.UUID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.deleteGaugesForTenant(tenantId)
	return nil
}

func (p *PrometheusExtension) Cleanup() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	for tenantId := range p.tenantIdToWorkerSlots {
		p.deleteGaugesForTenant(tenantId)
	}

	for tenantId := range p.tenantIdToLabelPairs {
		p.deleteGaugesForTenant(tenantId)
	}

	for tenantId := range p.tenantIdToQueueSlots {
		p.deleteGaugesForTenant(tenantId)
	}

	p.tenants = make(map[uuid.UUID]*sqlcv1.Tenant)
	p.tenantIdToWorkerSlots = make(map[uuid.UUID]map[WorkerPromLabels]prometheus.SlotCounts)
	p.tenantIdToLabelPairs = make(map[uuid.UUID]map[LabelPairPromLabels]struct{})
	p.tenantIdToQueueSlots = make(map[uuid.UUID]map[string]prometheus.QueueSlotSample)
	return nil
}
