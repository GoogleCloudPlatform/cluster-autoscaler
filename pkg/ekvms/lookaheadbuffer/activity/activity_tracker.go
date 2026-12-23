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

// Package activity tracks workload activity signals for activity-aware lookahead decay.
package activity

import (
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/eligibility"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podkind"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

const logPrefix = "[LA ActivityTracker]"

// Trigger identifies what caused a workload separation's last activity or decay stage transition.
type Trigger string

const (
	// TriggerNone represents no recorded trigger.
	TriggerNone Trigger = ""
	// TriggerPodScheduled indicates activity triggered by real user pods scheduling via resizable
	// VM upsize or triggering a new resizable node scale-up (Signal 1).
	TriggerPodScheduled Trigger = "pod_scheduled"
	// TriggerCPUSpike indicates activity triggered by requested CPU growth exceeding the threshold
	// (Signal 2).
	TriggerCPUSpike Trigger = "cpu_spike"
	// TriggerInactivityTimeout indicates a decay stage transition due to elapsed inactivity.
	TriggerInactivityTimeout Trigger = "inactivity_timeout"
)

// WorkloadState holds the latest recorded activity event for a single (machineFamily, workloadID).
type WorkloadState struct {
	LastActivityTime time.Time
	LastTrigger      Trigger
}

// Tracker tracks workload activity signals per (machineFamily, workloadID) for
// activity-aware lookahead decay.
// RecordScheduled, RecordScheduledPods, and WorkloadState are safe for concurrent use because
// ScaleUpStatusProcessor callbacks may run asynchronously; RecordRequestedCPU must be called from
// the main autoscaler loop so strategyProvider is never accessed concurrently.
type Tracker struct {
	strategyProvider     strategyProvider
	mcpGetter            machineConfigProviderGetter
	systemPodsClassifier systempods.Classifier
	cccLister            lister.Lister
	taintConfig          taints.TaintConfig
	clock                clock.PassiveClock

	mu                   sync.RWMutex
	enabledConfigs       map[string]*strategy.ActivityAwareConfig
	latestEvents         map[workloadKey]WorkloadState
	userPodsCPUBaselines map[workloadKey]*cpuBaseline
}

// NewTracker returns a new initialized Tracker.
func NewTracker(
	provider strategyProvider,
	mcpGetter machineConfigProviderGetter,
	systemPodsClassifier systempods.Classifier,
	cccLister lister.Lister,
	taintConfig taints.TaintConfig,
	c clock.PassiveClock,
) *Tracker {
	if systemPodsClassifier == nil {
		systemPodsClassifier = systempods.NewClassifier(nil)
	}
	if c == nil {
		c = clock.RealClock{}
	}
	return &Tracker{
		strategyProvider:     provider,
		mcpGetter:            mcpGetter,
		systemPodsClassifier: systemPodsClassifier,
		cccLister:            cccLister,
		taintConfig:          taintConfig,
		clock:                c,
		enabledConfigs:       make(map[string]*strategy.ActivityAwareConfig),
		latestEvents:         make(map[workloadKey]WorkloadState),
		userPodsCPUBaselines: make(map[workloadKey]*cpuBaseline),
	}
}

// RecordScheduled records Signal 1 activity for each lookahead-eligible node belonging to a
// machine family with a cached enabled activityAwareConfig.
func (t *Tracker) RecordScheduled(nodes []*apiv1.Node) {
	if t == nil || len(nodes) == 0 {
		return
	}

	t.mu.RLock()
	enabledConfigs := t.enabledConfigs
	t.mu.RUnlock()
	if len(enabledConfigs) == 0 || t.mcpGetter == nil {
		return
	}
	mcp := t.mcpGetter.MachineConfigProvider()
	if mcp == nil {
		return
	}

	var eligibleKeys []workloadKey
	for _, node := range nodes {
		if node == nil {
			continue
		}
		family, err := utils.GetMachineFamilyName(node)
		if err != nil {
			klog.V(4).Infof("%s Skipping node %q: cannot retrieve machine family: %v", logPrefix, node.Name, err)
			continue
		}
		if _, ok := enabledConfigs[family]; !ok {
			continue
		}
		if !eligibility.IsNodeSupported(node, &t.taintConfig, mcp, t.cccLister) {
			klog.V(4).Infof("%s Skipping node %q: not eligible for lookahead", logPrefix, node.Name)
			continue
		}
		eligibleKeys = append(eligibleKeys, workloadKey{
			machineFamily: family,
			workloadID:    podrequirements.ExtractWorkloadID(node),
		})
	}
	if len(eligibleKeys) == 0 {
		return
	}

	now := t.clock.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, key := range eligibleKeys {
		if _, ok := t.enabledConfigs[key.machineFamily]; !ok {
			continue
		}
		t.record(key.machineFamily, key.workloadID, now, TriggerPodScheduled)
	}
}

// RecordScheduledPods records Signal 1 activity for each node in podsByNode that received at least
// one real user workload pod (excluding system, DaemonSet, and synthetic CA-injected pods).
func (t *Tracker) RecordScheduledPods(podsByNode map[*apiv1.Node][]*apiv1.Pod) {
	if t == nil || len(podsByNode) == 0 {
		return
	}
	nodes := make([]*apiv1.Node, 0, len(podsByNode))
	for node, pods := range podsByNode {
		if node == nil || !hasRealUserWorkload(pods, t.systemPodsClassifier) {
			continue
		}
		nodes = append(nodes, node)
	}
	t.RecordScheduled(nodes)
}

// RecordRequestedCPU evaluates Signal 2 (requested CPU growth) for each (machineFamily, workloadID)
// present in requestsByFamily, using a TtlMaxWindow to smooth downward baseline updates after
// scale-downs. Tracked state for disabled machine families is pruned immediately; for
// activity-enabled families, stale CPU baselines absent from requestsByFamily are pruned once
// their smoothing window expires, while absent latestEvents entries are pruned once their last
// activity is older than the family's maximum decay stage inactivity window.
func (t *Tracker) RecordRequestedCPU(requestsByFamily map[string]map[string]apiv1.ResourceList) {
	if t == nil {
		return
	}

	now := t.clock.Now()
	configs := t.fetchEnabledConfigs()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enabledConfigs = configs
	t.pruneDisabledFamilies(configs)
	if len(configs) == 0 {
		return
	}

	for family, cfg := range configs {
		thresholdMilliCPU := int64(cfg.ActivityThresholdMilliCPU)
		if thresholdMilliCPU <= 0 {
			thresholdMilliCPU = strategy.DefaultActivityThresholdMilliCPU
		}
		smoothingTTL := cpuBaselineSmoothingTTL(cfg)

		for workloadID, resources := range requestsByFamily[family] {
			t.recordWorkloadCPU(cpuObservation{
				key:               workloadKey{machineFamily: family, workloadID: workloadID},
				currentMilliCPU:   resources.Cpu().MilliValue(),
				thresholdMilliCPU: thresholdMilliCPU,
				smoothingTTL:      smoothingTTL,
				now:               now,
			})
		}
	}

	t.pruneStaleCPUBaselines(requestsByFamily)
	t.pruneStaleLatestEvents(configs, requestsByFamily, now)
}

// WorkloadState returns a copy of the tracked activity state for the given machine family and
// workload ID, or (zero, false) if no activity has been recorded.
func (t *Tracker) WorkloadState(machineFamily, workloadID string) (WorkloadState, bool) {
	if t == nil {
		return WorkloadState{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	state, ok := t.latestEvents[workloadKey{machineFamily: machineFamily, workloadID: workloadID}]
	return state, ok
}

type workloadKey struct {
	machineFamily string
	workloadID    string
}

type cpuObservation struct {
	key               workloadKey
	currentMilliCPU   int64
	thresholdMilliCPU int64
	smoothingTTL      time.Duration
	now               time.Time
}

type strategyProvider interface {
	Strategy(machineFamily string) (strategy.LookaheadPodStrategy, error)
}

type machineConfigProviderGetter interface {
	MachineConfigProvider() *machinetypes.MachineConfigProvider
}

func (t *Tracker) fetchEnabledConfigs() map[string]*strategy.ActivityAwareConfig {
	configs := map[string]*strategy.ActivityAwareConfig{}
	if t.strategyProvider == nil || t.mcpGetter == nil {
		return configs
	}
	mcp := t.mcpGetter.MachineConfigProvider()
	if mcp == nil {
		return configs
	}
	for _, family := range mcp.ResizableFamilyNames() {
		laStrategy, err := t.strategyProvider.Strategy(family)
		if err != nil {
			klog.Errorf("%s Error while fetching lookahead buffer strategy for machine family %q: %v", logPrefix, family, err)
			continue
		}
		if laStrategy.HasActivityAwareConfig() {
			configs[family] = laStrategy.ActivityAwareConfig
		}
	}
	return configs
}

func (t *Tracker) pruneDisabledFamilies(configs map[string]*strategy.ActivityAwareConfig) {
	for key := range t.latestEvents {
		if _, enabled := configs[key.machineFamily]; !enabled {
			delete(t.latestEvents, key)
		}
	}
	for key := range t.userPodsCPUBaselines {
		if _, enabled := configs[key.machineFamily]; !enabled {
			delete(t.userPodsCPUBaselines, key)
		}
	}
}

func (t *Tracker) recordWorkloadCPU(obs cpuObservation) {
	baseline, initialized := t.userPodsCPUBaselines[obs.key]
	if !initialized {
		t.userPodsCPUBaselines[obs.key] = newCPUBaseline(t.clock, obs.smoothingTTL, obs.currentMilliCPU)
		return
	}

	spiked, err := baseline.update(obs.currentMilliCPU, obs.thresholdMilliCPU, obs.smoothingTTL)
	if err != nil {
		klog.Warningf("%s Failed to read smoothing window max CPU for workload ID %q and machine family %q: %v", logPrefix, obs.key.workloadID, obs.key.machineFamily, err)
		return
	}
	if spiked {
		t.record(obs.key.machineFamily, obs.key.workloadID, obs.now, TriggerCPUSpike)
	}
}

// pruneStaleCPUBaselines removes a baseline only once its smoothing TTL expires after the workload becomes inactive.
func (t *Tracker) pruneStaleCPUBaselines(requestsByFamily map[string]map[string]apiv1.ResourceList) {
	for key, baseline := range t.userPodsCPUBaselines {
		if _, active := requestsByFamily[key.machineFamily][key.workloadID]; active {
			continue
		}
		if baseline.isExpired() {
			delete(t.userPodsCPUBaselines, key)
		}
	}
}

func (t *Tracker) pruneStaleLatestEvents(configs map[string]*strategy.ActivityAwareConfig, requestsByFamily map[string]map[string]apiv1.ResourceList, now time.Time) {
	for key, state := range t.latestEvents {
		cfg, enabled := configs[key.machineFamily]
		if !enabled || len(cfg.DecayStages) == 0 {
			continue
		}
		if _, active := requestsByFamily[key.machineFamily][key.workloadID]; active {
			continue
		}
		maxInactivity := time.Duration(cfg.DecayStages[len(cfg.DecayStages)-1].InactivityHours) * time.Hour
		if maxInactivity > 0 && now.Sub(state.LastActivityTime) > maxInactivity {
			delete(t.latestEvents, key)
		}
	}
}

func (t *Tracker) record(machineFamily, workloadID string, now time.Time, trigger Trigger) {
	t.latestEvents[workloadKey{machineFamily: machineFamily, workloadID: workloadID}] = WorkloadState{
		LastActivityTime: now,
		LastTrigger:      trigger,
	}
	klog.V(4).Infof("%s Recorded %s activity for workload ID %q and machine family %q", logPrefix, trigger, workloadID, machineFamily)
}

// populateSnapshot enriches each existing workload entry in workloads with its latest activity
// event and CPU baseline from Tracker. Keys not already present in workloads are ignored so
// persisted state stays bounded to active decay-tracked workload separations.
func (t *Tracker) populateSnapshot(workloads map[string]map[string]PersistedEntry) {
	if t == nil {
		return
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for family, byWorkload := range workloads {
		for workloadID, entry := range byWorkload {
			key := workloadKey{machineFamily: family, workloadID: workloadID}
			if event, ok := t.latestEvents[key]; ok && !event.LastActivityTime.IsZero() {
				entry.LastActivityTime = event.LastActivityTime
				entry.LastTrigger = event.LastTrigger
			}
			if b := t.userPodsCPUBaselines[key]; b != nil && b.milliCPU > 0 {
				entry.LastRecordedCPUMilli = b.milliCPU
			}
			byWorkload[workloadID] = entry
		}
	}
}

func (t *Tracker) restoreSnapshot(workloads map[string]map[string]PersistedEntry, enabledStrategies map[string]strategy.LookaheadPodStrategy) {
	if t == nil || len(workloads) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for family, byWorkload := range workloads {
		laStrategy := enabledStrategies[family]
		if !laStrategy.HasActivityAwareConfig() {
			continue
		}
		smoothingTTL := cpuBaselineSmoothingTTL(laStrategy.ActivityAwareConfig)
		for workloadID, entry := range byWorkload {
			key := workloadKey{machineFamily: family, workloadID: workloadID}
			if !entry.LastActivityTime.IsZero() {
				t.latestEvents[key] = WorkloadState{
					LastActivityTime: entry.LastActivityTime,
					LastTrigger:      entry.LastTrigger,
				}
			}
			if entry.LastRecordedCPUMilli > 0 {
				t.userPodsCPUBaselines[key] = newCPUBaseline(t.clock, smoothingTTL, entry.LastRecordedCPUMilli)
			}
		}
	}
}

func cpuBaselineSmoothingTTL(cfg *strategy.ActivityAwareConfig) time.Duration {
	if cfg != nil && cfg.CPUBaselineSmoothingMinutes > 0 {
		return time.Duration(cfg.CPUBaselineSmoothingMinutes) * time.Minute
	}
	return time.Duration(strategy.DefaultCPUBaselineSmoothingMinutes) * time.Minute
}

// cpuBaseline tracks Signal 2's private CPU baseline and smoothing window for a workload separation.
type cpuBaseline struct {
	milliCPU   int64
	cpuHistory utils.MaxWindow
}

func newCPUBaseline(c clock.PassiveClock, smoothingTTL time.Duration, initialMilliCPU int64) *cpuBaseline {
	cpuHistory := utils.NewTtlMaxWindow(c, smoothingTTL)
	cpuHistory.Add(size.Allocatable{MilliCpus: initialMilliCPU})
	return &cpuBaseline{
		milliCPU:   initialMilliCPU,
		cpuHistory: cpuHistory,
	}
}

func (b *cpuBaseline) update(currentMilliCPU, thresholdMilliCPU int64, smoothingTTL time.Duration) (spiked bool, err error) {
	b.cpuHistory.UpdateTtl(smoothingTTL)
	b.cpuHistory.Add(size.Allocatable{MilliCpus: currentMilliCPU})

	// Only raise the baseline on a spike so gradual sub-threshold increases accumulate.
	if currentMilliCPU-b.milliCPU >= thresholdMilliCPU {
		b.milliCPU = currentMilliCPU
		return true, nil
	}

	// Decay the baseline to the recent window max so transient dips (e.g. pod restarts) don't trigger false spikes.
	recentMaxMilliCPU, err := b.cpuHistory.MaxMilliCpus()
	if err != nil {
		return false, err
	}
	b.milliCPU = min(b.milliCPU, recentMaxMilliCPU)
	return false, nil
}

func (b *cpuBaseline) isExpired() bool {
	_, err := b.cpuHistory.MaxMilliCpus()
	return err != nil
}

// isRealUserWorkload reports whether p represents real customer workload demand for activity
// tracking (i.e. not synthetic per podkind.IsSynthetic and a user workload per
// systempods.IsUserWorkload).
func isRealUserWorkload(p *apiv1.Pod, classifier systempods.Classifier) bool {
	if podkind.IsSynthetic(p) {
		return false
	}
	return systempods.IsUserWorkload(p, classifier)
}

func hasRealUserWorkload(pods []*apiv1.Pod, classifier systempods.Classifier) bool {
	for _, p := range pods {
		if isRealUserWorkload(p, classifier) {
			return true
		}
	}
	return false
}
