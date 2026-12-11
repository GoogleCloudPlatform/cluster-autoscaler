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
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
)

const logPrefix = "[LA ActivityTracker]"

// Trigger identifies what caused a workload separation's last activity or decay stage transition.
type Trigger string

const (
	// TriggerNone represents no recorded trigger.
	TriggerNone Trigger = ""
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
type Tracker struct {
	strategyProvider strategyProvider
	mcpGetter        machineConfigProviderGetter
	clock            clock.PassiveClock

	latestEvents         map[workloadKey]WorkloadState
	userPodsCPUBaselines map[workloadKey]*cpuBaseline
}

// NewTracker returns a new initialized Tracker.
func NewTracker(provider strategyProvider, mcpGetter machineConfigProviderGetter, c clock.PassiveClock) *Tracker {
	if c == nil {
		c = clock.RealClock{}
	}
	return &Tracker{
		strategyProvider:     provider,
		mcpGetter:            mcpGetter,
		clock:                c,
		latestEvents:         make(map[workloadKey]WorkloadState),
		userPodsCPUBaselines: make(map[workloadKey]*cpuBaseline),
	}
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
	configs := t.enabledConfigs()
	t.pruneDisabledFamilies(configs)
	if len(configs) == 0 {
		return
	}

	for family, cfg := range configs {
		thresholdMilliCPU := int64(cfg.ActivityThresholdMilliCPU)
		if thresholdMilliCPU <= 0 {
			thresholdMilliCPU = strategy.DefaultActivityThresholdMilliCPU
		}
		smoothingMinutes := cfg.CPUBaselineSmoothingMinutes
		if smoothingMinutes <= 0 {
			smoothingMinutes = strategy.DefaultCPUBaselineSmoothingMinutes
		}
		smoothingTTL := time.Duration(smoothingMinutes) * time.Minute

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

func (t *Tracker) enabledConfigs() map[string]*strategy.ActivityAwareConfig {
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
