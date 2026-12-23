// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package activity

import (
	"context"
	"maps"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
)

const (
	decayLogPrefix = "[LA DecayController]"
	// fullCapacityStage is Stage 0, where lookahead runs at 100% capacity (multiplier 1.0).
	fullCapacityStage = 0
	// fullCapacityMultiplier is the Stage 0 multiplier (100% of tier lookahead capacity).
	fullCapacityMultiplier = 1.0

	stateSyncOpRead  = "read"
	stateSyncOpWrite = "write"

	initialWriteBackoff  = time.Minute
	maxWriteBackoff      = 30 * time.Minute
	stateWriteBackoffKey = "state-write"
)

// DecayController evaluates the activity-aware lookahead decay stage and capacity multiplier per
// (machineFamily, workloadID) using signals read from Tracker.
// DecayController is expected to be called from the main autoscaler loop only.
type DecayController struct {
	tracker             *Tracker
	clusterInfoProvider clusterInfoProvider
	metrics             decayMetrics
	store               *ConfigMapStore
	clock               clock.Clock

	states         map[workloadKey]*workloadDecayState
	reportedStages sets.Set[decayStageKey]
	loaded         bool
	lastPersisted  *PersistedState
	writeBackoff   *flowcontrol.Backoff
}

// NewDecayController returns a new initialized DecayController.
// store is optional; when nil, decay state is kept in memory only.
func NewDecayController(tracker *Tracker, clusterInfo clusterInfoProvider, metrics decayMetrics, store *ConfigMapStore, c clock.Clock) *DecayController {
	if c == nil {
		c = clock.RealClock{}
	}
	return &DecayController{
		tracker:             tracker,
		clusterInfoProvider: clusterInfo,
		metrics:             metrics,
		store:               store,
		clock:               c,
		states:              make(map[workloadKey]*workloadDecayState),
		reportedStages:      sets.New[decayStageKey](),
		writeBackoff:        newWriteBackoff(c),
	}
}

// Load recovers decay and activity state once from the ConfigMap store when at least one family
// in enabledStrategies has activity-aware lookahead enabled. It is a no-op after the first load
// attempt or when store is nil, and fails open on read errors.
func (c *DecayController) Load(ctx context.Context, enabledStrategies map[string]strategy.LookaheadPodStrategy) {
	if c == nil || c.store == nil || c.loaded || !hasActivityAwareStrategy(enabledStrategies) {
		return
	}

	c.loaded = true
	state, err := c.store.load(ctx)
	if err != nil {
		if c.metrics != nil {
			c.metrics.RegisterLookaheadStateSyncError(stateSyncOpRead)
		}
		klog.Warningf("%s Failed to load persisted lookahead activity state, starting fresh: %v", decayLogPrefix, err)
		return
	}
	if state == nil {
		return
	}

	c.restoreStates(state.Workloads, enabledStrategies)
	c.tracker.restoreSnapshot(state.Workloads, enabledStrategies)

	if now := c.clock.Now(); state.LastHeartbeatTime.After(now) {
		state.LastHeartbeatTime = now
	}
	c.lastPersisted = state

	klog.Infof("%s Recovered %d workload separations from ConfigMap %s/%s (lastHeartbeat=%v)",
		decayLogPrefix, len(c.states), c.store.namespace, c.store.name, state.LastHeartbeatTime)
}

// Multiplier evaluates the current decay stage for (machineFamily, workloadID) and returns its
// lookahead capacity multiplier in [0.0, 1.0]. It returns 1.0 (Stage 0) when the controller or
// tracker is nil, when activityAwareConfig is disabled/absent in laStrategy, or when the cluster
// is within the new-cluster window (Signal 3).
//
// Once the cluster is no longer considered new, inactivity is measured from the latest Signal 1 or
// Signal 2 event:
//   - If no activity events have been recorded, the time this workload separation was first seen
//     is used as the reference point.
//   - Otherwise, the latest activity timestamp is used as the reference point.
func (c *DecayController) Multiplier(machineFamily, workloadID string, laStrategy strategy.LookaheadPodStrategy) float64 {
	if c == nil || c.tracker == nil {
		return fullCapacityMultiplier
	}
	key := workloadKey{machineFamily: machineFamily, workloadID: workloadID}
	if !laStrategy.HasActivityAwareConfig() {
		delete(c.states, key)
		return fullCapacityMultiplier
	}

	now := c.clock.Now()
	state, exists := c.states[key]
	if !exists {
		state = &workloadDecayState{
			stage:     fullCapacityStage,
			firstSeen: now,
		}
		c.states[key] = state
	}

	// For new clusters we return full-capacity lookahead right away. Activity is still tracked in
	// the background for all workload separations, so a new cluster with very low activity may
	// transition to Stage 1 shortly after the newClusterMaxAgeHours deadline passes.
	if c.isNewCluster(laStrategy, now) {
		c.updateStage(key, state, fullCapacityStage, fullCapacityMultiplier, TriggerNone)
		return fullCapacityMultiplier
	}

	latestActivity, hadActivity := c.tracker.WorkloadState(machineFamily, workloadID)

	idleSince := state.firstSeen
	trigger := TriggerNone
	if hadActivity && !latestActivity.LastActivityTime.IsZero() {
		idleSince = latestActivity.LastActivityTime
		trigger = latestActivity.LastTrigger
	}
	idleDuration := max(now.Sub(idleSince), 0)

	targetStage, multiplier := evaluateDecayStage(idleDuration, laStrategy.ActivityAwareConfig.DecayStages)
	c.updateStage(key, state, targetStage, multiplier, trigger)
	return multiplier
}

// Reconcile prunes tracked decay state for any (machineFamily, workloadID) not present in
// activeRequests or belonging to a family without activity-aware lookahead enabled, emits
// per-stage workload separation gauges, and periodically persists limitedRequests (the top-N
// workload separations selected by the limiter, including churn-backed-off entries) to the
// ConfigMap store.
func (c *DecayController) Reconcile(ctx context.Context, activeRequests, limitedRequests map[string]map[string]apiv1.ResourceList, enabledStrategies map[string]strategy.LookaheadPodStrategy) {
	if c == nil {
		return
	}
	for key := range c.states {
		laStrategy := enabledStrategies[key.machineFamily]
		if !laStrategy.HasActivityAwareConfig() {
			delete(c.states, key)
			continue
		}
		if _, active := activeRequests[key.machineFamily][key.workloadID]; !active {
			delete(c.states, key)
		}
	}
	c.updateStageMetrics()
	c.persistState(ctx, c.clock.Now(), limitedRequests, enabledStrategies)
}

func (c *DecayController) updateStageMetrics() {
	if c.metrics == nil || (len(c.states) == 0 && len(c.reportedStages) == 0) {
		return
	}
	counts := make(map[decayStageKey]int)
	for key, state := range c.states {
		counts[decayStageKey{machineFamily: key.machineFamily, stage: state.stage}]++
	}
	for key := range c.reportedStages {
		if _, found := counts[key]; !found {
			c.metrics.UpdateLookaheadWorkloadSeparationsPerDecayStage(key.machineFamily, key.stage, 0)
		}
	}
	reportedStages := sets.New[decayStageKey]()
	for key, count := range counts {
		c.metrics.UpdateLookaheadWorkloadSeparationsPerDecayStage(key.machineFamily, key.stage, count)
		reportedStages.Insert(key)
	}
	c.reportedStages = reportedStages
}

type clusterInfoProvider interface {
	GetClusterCreateTime() time.Time
}

type decayMetrics interface {
	UpdateLookaheadWorkloadSeparationsPerDecayStage(machineFamily string, stage, count int)
	RegisterLookaheadDecayStageTransition(machineFamily string, fromStage, toStage int, trigger string)
	RegisterLookaheadStateSyncError(operation string)
}

type decayStageKey struct {
	machineFamily string
	stage         int
}

type workloadDecayState struct {
	stage int
	// firstSeen anchors idle time when no activity event has been recorded yet for this workload
	// separation (e.g., a steady idle cluster after CA startup).
	firstSeen time.Time
}

func (c *DecayController) isNewCluster(laStrategy strategy.LookaheadPodStrategy, now time.Time) bool {
	if c.clusterInfoProvider == nil {
		return false
	}
	createTime := c.clusterInfoProvider.GetClusterCreateTime()
	if createTime.IsZero() {
		return false
	}
	return laStrategy.TieredStrategy.IsNewCluster(now.Sub(createTime))
}

func (c *DecayController) updateStage(key workloadKey, state *workloadDecayState, targetStage int, multiplier float64, trigger Trigger) {
	if targetStage == state.stage {
		return
	}
	prevStage := state.stage
	state.stage = targetStage
	if targetStage > prevStage {
		trigger = TriggerInactivityTimeout
	}
	if c.metrics != nil && trigger != TriggerNone {
		c.metrics.RegisterLookaheadDecayStageTransition(key.machineFamily, prevStage, targetStage, string(trigger))
	}
	klog.V(4).Infof("%s Transitioned workload ID %q in machine family %q from stage %d to stage %d (multiplier=%.2f, trigger=%s)",
		decayLogPrefix, key.workloadID, key.machineFamily, prevStage, targetStage, multiplier, trigger)
}

func (c *DecayController) restoreStates(workloads map[string]map[string]PersistedEntry, enabledStrategies map[string]strategy.LookaheadPodStrategy) {
	for family, byWorkload := range workloads {
		laStrategy := enabledStrategies[family]
		if !laStrategy.HasActivityAwareConfig() {
			continue
		}
		for workloadID, entry := range byWorkload {
			if entry.FirstSeen.IsZero() {
				continue
			}
			key := workloadKey{machineFamily: family, workloadID: workloadID}
			c.states[key] = &workloadDecayState{
				stage:     max(entry.Stage, fullCapacityStage),
				firstSeen: entry.FirstSeen,
			}
		}
	}
}

func (c *DecayController) persistState(ctx context.Context, now time.Time, limitedRequests map[string]map[string]apiv1.ResourceList, enabledStrategies map[string]strategy.LookaheadPodStrategy) {
	if c.store == nil || c.writeBackoff.IsInBackOffSinceUpdate(stateWriteBackoffKey, now) {
		return
	}
	snapshot := c.buildSnapshot(now, limitedRequests)
	if c.lastPersisted == nil {
		if len(snapshot.Workloads) == 0 {
			return
		}
	} else {
		heartbeatInterval := minHeartbeatInterval(snapshot.Workloads, enabledStrategies)
		heartbeatDue := len(snapshot.Workloads) > 0 && heartbeatInterval > 0 && now.Sub(c.lastPersisted.LastHeartbeatTime) >= heartbeatInterval
		if !heartbeatDue && workloadsEqual(snapshot.Workloads, c.lastPersisted.Workloads) {
			return
		}
	}
	if err := c.store.save(ctx, snapshot); err != nil {
		if c.metrics != nil {
			c.metrics.RegisterLookaheadStateSyncError(stateSyncOpWrite)
		}
		c.writeBackoff.Next(stateWriteBackoffKey, now)
		klog.Warningf("%s Failed to persist lookahead activity state to ConfigMap %s/%s (retrying after %v): %v",
			decayLogPrefix, c.store.namespace, c.store.name, c.writeBackoff.Get(stateWriteBackoffKey), err)
		return
	}
	c.lastPersisted = &snapshot
	c.writeBackoff.Reset(stateWriteBackoffKey)
}

func (c *DecayController) buildSnapshot(now time.Time, limitedRequests map[string]map[string]apiv1.ResourceList) PersistedState {
	workloads := make(map[string]map[string]PersistedEntry)
	for key, state := range c.states {
		if _, ok := limitedRequests[key.machineFamily][key.workloadID]; !ok {
			continue
		}
		byWorkload := workloads[key.machineFamily]
		if byWorkload == nil {
			byWorkload = make(map[string]PersistedEntry)
			workloads[key.machineFamily] = byWorkload
		}
		byWorkload[key.workloadID] = PersistedEntry{
			Stage:     state.stage,
			FirstSeen: state.firstSeen,
		}
	}
	// Retrieve active decay-tracked workloads' latest activity and CPU baseline.
	c.tracker.populateSnapshot(workloads)
	return PersistedState{
		Version:           stateSchemaVersion,
		LastHeartbeatTime: now,
		Workloads:         workloads,
	}
}

func newWriteBackoff(c clock.Clock) *flowcontrol.Backoff {
	backoff := flowcontrol.NewBackOff(initialWriteBackoff, maxWriteBackoff)
	backoff.Clock = c
	// Disable idle expiry so backoff resets only after a successful write.
	backoff.HasExpiredFunc = func(_, _ time.Time, _ time.Duration) bool {
		return false
	}
	return backoff
}

func minHeartbeatInterval(workloads map[string]map[string]PersistedEntry, enabledStrategies map[string]strategy.LookaheadPodStrategy) time.Duration {
	var minInterval time.Duration
	for family := range workloads {
		laStrategy := enabledStrategies[family]
		if !laStrategy.HasActivityAwareConfig() {
			continue
		}
		interval := time.Duration(laStrategy.ActivityAwareConfig.HeartbeatIntervalMinutes) * time.Minute
		if interval <= 0 {
			continue
		}
		if minInterval == 0 || interval < minInterval {
			minInterval = interval
		}
	}
	return minInterval
}

func hasActivityAwareStrategy(enabledStrategies map[string]strategy.LookaheadPodStrategy) bool {
	for _, laStrategy := range enabledStrategies {
		if laStrategy.HasActivityAwareConfig() {
			return true
		}
	}
	return false
}

func workloadsEqual(a, b map[string]map[string]PersistedEntry) bool {
	return maps.EqualFunc(a, b, func(x, y map[string]PersistedEntry) bool {
		return maps.EqualFunc(x, y, entriesEqual)
	})
}

func entriesEqual(a, b PersistedEntry) bool {
	return a.Stage == b.Stage &&
		a.LastTrigger == b.LastTrigger &&
		a.LastRecordedCPUMilli == b.LastRecordedCPUMilli &&
		a.FirstSeen.Equal(b.FirstSeen) &&
		a.LastActivityTime.Equal(b.LastActivityTime)
}

// evaluateDecayStage returns the 1-indexed decay stage and multiplier for idleDuration.
// Stage 0 (multiplier 1.0) is returned when idleDuration is below the first stage's threshold or
// when decayStages is empty. decayStages are assumed sorted by strictly increasing InactivityHours when we parse the LA config.
func evaluateDecayStage(idleDuration time.Duration, decayStages []strategy.DecayStage) (int, float64) {
	stage := fullCapacityStage
	multiplier := fullCapacityMultiplier
	for i, ds := range decayStages {
		if idleDuration < time.Duration(ds.InactivityHours)*time.Hour {
			break
		}
		stage = i + 1
		multiplier = ds.Multiplier
	}
	return stage, multiplier
}
