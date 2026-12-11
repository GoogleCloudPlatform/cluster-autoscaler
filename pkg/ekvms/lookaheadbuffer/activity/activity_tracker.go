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

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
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

	latestEvents map[workloadKey]WorkloadState
}

// NewTracker returns a new initialized Tracker.
func NewTracker(provider strategyProvider, mcpGetter machineConfigProviderGetter, c clock.PassiveClock) *Tracker {
	if c == nil {
		c = clock.RealClock{}
	}
	return &Tracker{
		strategyProvider: provider,
		mcpGetter:        mcpGetter,
		clock:            c,
		latestEvents:     make(map[workloadKey]WorkloadState),
	}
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

func (t *Tracker) record(machineFamily, workloadID string, now time.Time, trigger Trigger) {
	t.latestEvents[workloadKey{machineFamily: machineFamily, workloadID: workloadID}] = WorkloadState{
		LastActivityTime: now,
		LastTrigger:      trigger,
	}
	klog.V(4).Infof("%s Recorded %s activity for workload ID %q and machine family %q", logPrefix, trigger, workloadID, machineFamily)
}
