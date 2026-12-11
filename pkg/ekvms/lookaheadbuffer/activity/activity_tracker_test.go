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
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	fakeclock "k8s.io/utils/clock/testing"
)

const testWorkloadID = "NoSchedule:group:one"

var (
	testMCP       = machinetypes.NewMachineConfigProvider(nil)
	testMCPGetter = fakeMCPGetter{mcp: testMCP}
	ekFamily      = machinetypes.EK.Name()
	e4aFamily     = machinetypes.E4A.Name()
)

type fakeMCPGetter struct {
	mcp *machinetypes.MachineConfigProvider
}

func (f fakeMCPGetter) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	return f.mcp
}

func TestEnabledConfigs(t *testing.T) {
	ekCfg := &strategy.ActivityAwareConfig{
		Enabled:     true,
		DecayStages: []strategy.DecayStage{{InactivityHours: 24, Multiplier: 0.67}},
	}
	for _, tc := range []struct {
		desc     string
		provider strategyProvider
		mcp      machineConfigProviderGetter
		want     map[string]*strategy.ActivityAwareConfig
	}{
		{
			desc: "returns only enabled strategies with enabled activityAwareConfig",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: ekCfg,
					},
					e4aFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{Enabled: false},
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{ekFamily: ekCfg},
		},
		{
			desc: "skips disabled strategy even when activityAwareConfig is enabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status:              strategy.Disabled,
						ActivityAwareConfig: ekCfg,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "skips enabled strategy with nil activityAwareConfig (V1 or V2 strategy)",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status: strategy.Enabled,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "skips families returning strategy error and continues with remaining families",
			provider: &fakeStrategyProvider{
				errs: map[string]error{ekFamily: errors.New("boom")},
				strategies: map[string]strategy.LookaheadPodStrategy{
					e4aFamily: {
						Status:              strategy.Enabled,
						ActivityAwareConfig: ekCfg,
					},
				},
			},
			mcp:  testMCPGetter,
			want: map[string]*strategy.ActivityAwareConfig{e4aFamily: ekCfg},
		},
		{
			desc:     "nil strategyProvider returns empty map",
			provider: nil,
			mcp:      testMCPGetter,
			want:     map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "nil mcpGetter returns empty map",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()},
			},
			mcp:  nil,
			want: map[string]*strategy.ActivityAwareConfig{},
		},
		{
			desc: "nil MachineConfigProvider returns empty map",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()},
			},
			mcp:  fakeMCPGetter{mcp: nil},
			want: map[string]*strategy.ActivityAwareConfig{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			tracker := NewTracker(tc.provider, tc.mcp, fakeclock.NewFakeClock(time.Now()))
			got := tracker.enabledConfigs()
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("enabledConfigs() (%s) diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestRecordRequestedCPU(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}
	ekRecentSepKey := workloadKey{machineFamily: ekFamily, workloadID: "NoSchedule:group:two"}
	e4aDefaultKey := workloadKey{machineFamily: e4aFamily}
	e4aSepKey := workloadKey{machineFamily: e4aFamily, workloadID: testWorkloadID}

	type cpuStep struct {
		at       time.Time
		provider strategyProvider // optional; replaces tracker.strategyProvider before this step
		requests map[string]map[string]apiv1.ResourceList
	}

	ekOnlyProvider := &fakeStrategyProvider{
		strategies: map[string]strategy.LookaheadPodStrategy{
			ekFamily: enabledActivityStrategy(),
		},
	}
	ekCustomProvider := func(thresholdMilliCPU, smoothingMinutes int) strategyProvider {
		return &fakeStrategyProvider{
			strategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily: {
					Status: strategy.Enabled,
					ActivityAwareConfig: &strategy.ActivityAwareConfig{
						Enabled:                     true,
						ActivityThresholdMilliCPU:   thresholdMilliCPU,
						CPUBaselineSmoothingMinutes: smoothingMinutes,
						DecayStages:                 []strategy.DecayStage{{InactivityHours: 24, Multiplier: 0.67}},
					},
				},
			},
		}
	}

	for _, tc := range []struct {
		desc               string
		provider           strategyProvider
		latestEventsBefore map[workloadKey]WorkloadState
		steps              []cpuStep
		wantLatestEvents   map[workloadKey]WorkloadState
		wantBaselines      map[workloadKey]int64
	}{
		{
			desc:     "first observation initializes baseline without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "first CPU observation after existing event preserves timestamp and trigger",
			provider: ekOnlyProvider,
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(-5 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(-5 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "CPU spike at exact milliCPU threshold triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2500})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4500})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4500,
			},
		},
		{
			desc:     "CPU increase below threshold keeps baseline anchored without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2500})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4499})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 2500,
			},
		},
		{
			desc:     "gradual small increases accumulate and trigger cpu_spike once delta reaches threshold",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 5000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc:     "scale-down and bounce back within smoothing window does not lower baseline or record activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(5 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(10 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 10000,
			},
		},
		{
			desc:     "sustained scale-down lowers baseline without recording activity",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc:     "sustained scale-down past smoothing window lowers baseline so subsequent spike triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(20 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 8000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(20 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 8000,
			},
		},
		{
			desc:     "brief dip to zero pods preserves baseline so returning bigger triggers cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 6000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekSepKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
				ekSepKey:     6000,
			},
		},
		{
			desc:     "brief dip to zero pods preserves baseline so returning at same size does not trigger cpu_spike",
			provider: ekOnlyProvider,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
				ekSepKey:     3000,
			},
		},
		{
			desc:     "prunes stale CPU baselines after smoothing window expires while preserving recorded activity events within decay window",
			provider: ekOnlyProvider,
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekSepKey:     {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000, ekSepKey: 3000})},
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekSepKey:     {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc: "prunes stale latestEvents for absent workloads past max decay window while keeping live idle workloads",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {
						Status: strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{
							Enabled: true,
							DecayStages: []strategy.DecayStage{
								{InactivityHours: 24, Multiplier: 0.67},
								{InactivityHours: 72, Multiplier: 0.33},
							},
						},
					},
					e4aFamily: {
						Status: strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{
							Enabled: true,
							DecayStages: []strategy.DecayStage{
								{InactivityHours: 144, Multiplier: 0.0},
							},
						},
					},
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey:   {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekSepKey:       {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekRecentSepKey: {LastActivityTime: t0.Add(2 * time.Hour), LastTrigger: TriggerCPUSpike},
				e4aDefaultKey:  {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0.Add(73 * time.Hour), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey:   {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				ekRecentSepKey: {LastActivityTime: t0.Add(2 * time.Hour), LastTrigger: TriggerCPUSpike},
				e4aDefaultKey:  {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc: "prunes tracked state when activityAwareConfig is disabled",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily: {Status: strategy.Enabled},
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines:    map[workloadKey]int64{},
		},
		{
			desc:     "custom ActivityThresholdMilliCPU overrides default threshold",
			provider: ekCustomProvider(5000, 15),
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 2000})},
				{at: t0.Add(time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(2 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 7000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0.Add(2 * time.Minute), LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 7000,
			},
		},
		{
			desc:     "custom CPUBaselineSmoothingMinutes and mid-run UpdateTtl control baseline lowering",
			provider: ekCustomProvider(2000, 30),
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 10000})},
				// 16m > 15m default, but within custom 30m smoothing window so baseline stays at 10000
				// and rebounding to 8500 does not trigger a false cpu_spike.
				{at: t0.Add(16 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000})},
				{at: t0.Add(17 * time.Minute), requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 8500})},
				// Shrink smoothing window to 1m via UpdateTtl; earlier samples expire so baseline drops to 6000.
				{
					at:       t0.Add(19 * time.Minute),
					provider: ekCustomProvider(2000, 1),
					requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 6000}),
				},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 6000,
			},
		},
		{
			desc: "prunes disabled family while keeping enabled family",
			provider: &fakeStrategyProvider{
				strategies: map[string]strategy.LookaheadPodStrategy{
					ekFamily:  enabledActivityStrategy(),
					e4aFamily: enabledActivityStrategy(),
				},
			},
			latestEventsBefore: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
				e4aSepKey:    {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			steps: []cpuStep{
				{
					at: t0,
					requests: cpuRequests(map[workloadKey]int64{
						ekDefaultKey: 4000,
						e4aSepKey:    3000,
					}),
				},
				{
					at: t0.Add(time.Minute),
					provider: &fakeStrategyProvider{
						strategies: map[string]strategy.LookaheadPodStrategy{
							ekFamily:  enabledActivityStrategy(),
							e4aFamily: {Status: strategy.Enabled},
						},
					},
					requests: cpuRequests(map[workloadKey]int64{
						ekDefaultKey: 4000,
						e4aSepKey:    3000,
					}),
				},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{
				ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike},
			},
			wantBaselines: map[workloadKey]int64{
				ekDefaultKey: 4000,
			},
		},
		{
			desc:     "no-op when strategyProvider is nil",
			provider: nil,
			steps: []cpuStep{
				{at: t0, requests: cpuRequests(map[workloadKey]int64{ekDefaultKey: 4000})},
			},
			wantLatestEvents: map[workloadKey]WorkloadState{},
			wantBaselines:    map[workloadKey]int64{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakePassiveClock(t0)
			tracker := NewTracker(tc.provider, testMCPGetter, fakeClock)
			if tc.latestEventsBefore != nil {
				tracker.latestEvents = tc.latestEventsBefore
			}

			for _, step := range tc.steps {
				fakeClock.SetTime(step.at)
				if step.provider != nil {
					tracker.strategyProvider = step.provider
				}
				tracker.RecordRequestedCPU(step.requests)
			}

			if diff := cmp.Diff(tc.wantLatestEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordRequestedCPU() (%s) latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
			gotBaselines := make(map[workloadKey]int64, len(tracker.userPodsCPUBaselines))
			for k, b := range tracker.userPodsCPUBaselines {
				gotBaselines[k] = b.milliCPU
			}
			if diff := cmp.Diff(tc.wantBaselines, gotBaselines, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("RecordRequestedCPU() (%s) cpuBaselines diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestRecordRequestedCPUNilTracker(t *testing.T) {
	var tracker *Tracker
	tracker.RecordRequestedCPU(cpuRequests(map[workloadKey]int64{{machineFamily: ekFamily}: 4000}))
}

func TestWorkloadState(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	populatedTracker := NewTracker(
		&fakeStrategyProvider{strategies: map[string]strategy.LookaheadPodStrategy{ekFamily: enabledActivityStrategy()}},
		testMCPGetter,
		fakeclock.NewFakeClock(now),
	)
	populatedTracker.record(ekFamily, "", now, TriggerCPUSpike)

	for _, tc := range []struct {
		desc          string
		tracker       *Tracker
		machineFamily string
		workloadID    string
		want          WorkloadState
		wantOK        bool
	}{
		{
			desc:          "nil tracker returns zero activity",
			tracker:       nil,
			machineFamily: ekFamily,
			wantOK:        false,
		},
		{
			desc:          "recorded workload returns activity state",
			tracker:       populatedTracker,
			machineFamily: ekFamily,
			want:          WorkloadState{LastActivityTime: now, LastTrigger: TriggerCPUSpike},
			wantOK:        true,
		},
		{
			desc:          "unknown workload ID returns zero activity",
			tracker:       populatedTracker,
			machineFamily: ekFamily,
			workloadID:    testWorkloadID,
			wantOK:        false,
		},
		{
			desc:          "unknown machine family returns zero activity",
			tracker:       populatedTracker,
			machineFamily: e4aFamily,
			wantOK:        false,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got, ok := tc.tracker.WorkloadState(tc.machineFamily, tc.workloadID)
			if ok != tc.wantOK {
				t.Fatalf("WorkloadState(%q, %q) [%s] ok = %v, want %v", tc.machineFamily, tc.workloadID, tc.desc, ok, tc.wantOK)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("WorkloadState(%q, %q) [%s] diff (-want +got):\n%s", tc.machineFamily, tc.workloadID, tc.desc, diff)
			}
		})
	}
}

func cpuRequests(milliCPUByKey map[workloadKey]int64) map[string]map[string]apiv1.ResourceList {
	reqs := make(map[string]map[string]apiv1.ResourceList)
	for key, milliCPU := range milliCPUByKey {
		if reqs[key.machineFamily] == nil {
			reqs[key.machineFamily] = make(map[string]apiv1.ResourceList)
		}
		reqs[key.machineFamily][key.workloadID] = apiv1.ResourceList{
			apiv1.ResourceCPU: *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
		}
	}
	return reqs
}

type fakeStrategyProvider struct {
	strategies map[string]strategy.LookaheadPodStrategy
	errs       map[string]error
}

func (f *fakeStrategyProvider) Strategy(machineFamily string) (strategy.LookaheadPodStrategy, error) {
	if err, ok := f.errs[machineFamily]; ok {
		return strategy.LookaheadPodStrategy{}, err
	}
	return f.strategies[machineFamily], nil
}

func enabledActivityStrategy() strategy.LookaheadPodStrategy {
	return strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled: true,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 24, Multiplier: 0.67},
			},
		},
	}
}
