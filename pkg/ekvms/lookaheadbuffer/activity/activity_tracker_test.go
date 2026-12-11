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
