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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	fakeclock "k8s.io/utils/clock/testing"
)

func TestEvaluateDecayStage(t *testing.T) {
	standardStages := []strategy.DecayStage{
		{InactivityHours: 24, Multiplier: 0.67},
		{InactivityHours: 72, Multiplier: 0.33},
		{InactivityHours: 144, Multiplier: 0.0},
	}

	for _, tc := range []struct {
		desc           string
		idleDuration   time.Duration
		decayStages    []strategy.DecayStage
		wantStage      int
		wantMultiplier float64
	}{
		{
			desc:           "empty decay stages stays at stage 0",
			idleDuration:   200 * time.Hour,
			decayStages:    nil,
			wantStage:      0,
			wantMultiplier: 1.0,
		},
		{
			desc:           "negative idle duration stays at stage 0",
			idleDuration:   -5 * time.Minute,
			decayStages:    standardStages,
			wantStage:      0,
			wantMultiplier: 1.0,
		},
		{
			desc:           "zero idle duration stays at stage 0",
			idleDuration:   0,
			decayStages:    standardStages,
			wantStage:      0,
			wantMultiplier: 1.0,
		},
		{
			desc:           "just below stage 1 threshold stays at stage 0",
			idleDuration:   24*time.Hour - time.Second,
			decayStages:    standardStages,
			wantStage:      0,
			wantMultiplier: 1.0,
		},
		{
			desc:           "exact stage 1 boundary enters stage 1",
			idleDuration:   24 * time.Hour,
			decayStages:    standardStages,
			wantStage:      1,
			wantMultiplier: 0.67,
		},
		{
			desc:           "between stage 1 and stage 2 stays at stage 1",
			idleDuration:   50 * time.Hour,
			decayStages:    standardStages,
			wantStage:      1,
			wantMultiplier: 0.67,
		},
		{
			desc:           "exact stage 2 boundary enters stage 2",
			idleDuration:   72 * time.Hour,
			decayStages:    standardStages,
			wantStage:      2,
			wantMultiplier: 0.33,
		},
		{
			desc:           "exact stage 3 boundary enters stage 3",
			idleDuration:   144 * time.Hour,
			decayStages:    standardStages,
			wantStage:      3,
			wantMultiplier: 0.0,
		},
		{
			desc:           "far past final stage stays at final stage",
			idleDuration:   500 * time.Hour,
			decayStages:    standardStages,
			wantStage:      3,
			wantMultiplier: 0.0,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			gotStage, gotMult := evaluateDecayStage(tc.idleDuration, tc.decayStages)
			if gotStage != tc.wantStage || gotMult != tc.wantMultiplier {
				t.Errorf("evaluateDecayStage(%v) = (stage=%d, mult=%v), want (stage=%d, mult=%v)",
					tc.idleDuration, gotStage, gotMult, tc.wantStage, tc.wantMultiplier)
			}
		})
	}
}

func TestDecayControllerMultiplier(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}
	e4aDefaultKey := workloadKey{machineFamily: e4aFamily}

	threeStageStrategy := strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled: true,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 24, Multiplier: 0.67},
				{InactivityHours: 72, Multiplier: 0.33},
				{InactivityHours: 144, Multiplier: 0.0},
			},
		},
	}
	newClusterStrategy := threeStageStrategy
	newClusterStrategy.TieredStrategy = &strategy.TieredStrategy{NewClusterMaxAgeHours: 48}

	type evalStep struct {
		at             time.Time
		family         string
		workloadID     string
		laStrategy     strategy.LookaheadPodStrategy
		setActivity    map[workloadKey]WorkloadState
		wantMultiplier float64
	}

	for _, tc := range []struct {
		desc              string
		clusterCreateTime time.Time
		steps             []evalStep
		wantStages        map[workloadKey]int
	}{
		{
			desc: "disabled strategy returns 1.0 without tracking state",
			steps: []evalStep{
				{
					at:     t0,
					family: ekFamily,
					laStrategy: strategy.LookaheadPodStrategy{
						Status:              strategy.Disabled,
						ActivityAwareConfig: threeStageStrategy.ActivityAwareConfig,
					},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{},
		},
		{
			desc: "nil activityAwareConfig (V1 or V2 strategy) returns 1.0 without tracking state",
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     strategy.LookaheadPodStrategy{Status: strategy.Enabled},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{},
		},
		{
			desc: "disabled activityAwareConfig returns 1.0 without tracking state",
			steps: []evalStep{
				{
					at:     t0,
					family: ekFamily,
					laStrategy: strategy.LookaheadPodStrategy{
						Status:              strategy.Enabled,
						ActivityAwareConfig: &strategy.ActivityAwareConfig{Enabled: false},
					},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{},
		},
		{
			desc: "switching from V3 to V2 clears tracked state for the workload",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 1.0},
				{at: t0.Add(24 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.67},
				{at: t0.Add(25 * time.Hour), family: ekFamily, laStrategy: strategy.LookaheadPodStrategy{Status: strategy.Enabled}, wantMultiplier: 1.0},
			},
			wantStages: map[workloadKey]int{},
		},
		{
			desc: "steady idle workload decays through all stages",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 1.0},
				{at: t0.Add(24*time.Hour - time.Second), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 1.0},
				{at: t0.Add(24 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.67},
				{at: t0.Add(72 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.33},
				{at: t0.Add(144 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.0},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 3},
		},
		{
			desc: "repeated activity while in stage 0 refreshes idle timer",
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(20 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0.Add(20 * time.Hour), LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(30 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(44 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					wantMultiplier: 0.67,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 1},
		},
		{
			desc: "activity resets stage 3 back to stage 0",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 1.0},
				{at: t0.Add(150 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.0},
				{
					at:             t0.Add(151 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0.Add(151 * time.Hour), LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 0},
		},
		{
			desc: "Signal 2 cpu_spike instantly resets stage 2 back to stage 0",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 1.0},
				{at: t0.Add(80 * time.Hour), family: ekFamily, laStrategy: threeStageStrategy, wantMultiplier: 0.33},
				{
					at:             t0.Add(81 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0.Add(81 * time.Hour), LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 0},
		},
		{
			desc:              "Signal 3 new cluster bypasses decay without resetting lastActivityTime",
			clusterCreateTime: t0.Add(-time.Hour),
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     newClusterStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(46 * time.Hour),
					family:         ekFamily,
					laStrategy:     newClusterStrategy,
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(47 * time.Hour),
					family:         ekFamily,
					laStrategy:     newClusterStrategy,
					wantMultiplier: 0.67,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 1},
		},
		{
			desc: "unknown cluster create time is treated as mature",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: newClusterStrategy, wantMultiplier: 1.0},
				{at: t0.Add(24 * time.Hour), family: ekFamily, laStrategy: newClusterStrategy, wantMultiplier: 0.67},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 1},
		},
		{
			desc: "workloads and machine families decay independently",
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0,
					family:         ekFamily,
					workloadID:     testWorkloadID,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekSepKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0,
					family:         e4aFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{e4aDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(25 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					wantMultiplier: 0.67,
				},
				{
					at:             t0.Add(25 * time.Hour),
					family:         ekFamily,
					workloadID:     testWorkloadID,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekSepKey: {LastActivityTime: t0.Add(25 * time.Hour), LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(73 * time.Hour),
					family:         e4aFamily,
					laStrategy:     threeStageStrategy,
					wantMultiplier: 0.33,
				},
			},
			wantStages: map[workloadKey]int{
				ekDefaultKey:  1,
				ekSepKey:      0,
				e4aDefaultKey: 2,
			},
		},
		{
			desc: "activity timestamp slightly ahead of clock clamps idle duration to 0",
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0.Add(time.Second), LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 0},
		},
		{
			desc: "recorded activity with zero LastActivityTime falls back to firstSeen",
			steps: []evalStep{
				{
					at:             t0,
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					setActivity:    map[workloadKey]WorkloadState{ekDefaultKey: {LastTrigger: TriggerCPUSpike}},
					wantMultiplier: 1.0,
				},
				{
					at:             t0.Add(24 * time.Hour),
					family:         ekFamily,
					laStrategy:     threeStageStrategy,
					wantMultiplier: 0.67,
				},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 1},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakePassiveClock(t0)
			tracker := &Tracker{
				latestEvents: map[workloadKey]WorkloadState{},
			}
			ctrl := NewDecayController(tracker, fakeClusterInfo{createTime: tc.clusterCreateTime}, fakeClock)

			for i, step := range tc.steps {
				fakeClock.SetTime(step.at)
				for k, act := range step.setActivity {
					tracker.latestEvents[k] = act
				}
				got := ctrl.Multiplier(step.family, step.workloadID, step.laStrategy)
				if got != step.wantMultiplier {
					t.Fatalf("step %d: ctrl.Multiplier(%q, %q, ...) [%s] at %v = %v, want %v",
						i, step.family, step.workloadID, tc.desc, step.at, got, step.wantMultiplier)
				}
			}

			gotStages := make(map[workloadKey]int, len(ctrl.states))
			for k, s := range ctrl.states {
				gotStages[k] = s.stage
			}
			if diff := cmp.Diff(tc.wantStages, gotStages, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ctrl.Multiplier(%q) states diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestDecayControllerMultiplierNilController(t *testing.T) {
	var ctrl *DecayController
	if got := ctrl.Multiplier(ekFamily, "", enabledActivityStrategy()); got != 1.0 {
		t.Errorf("ctrl.Multiplier(%q, %q, ...) = %v, want 1.0", ekFamily, "", got)
	}
}

func TestDecayControllerMultiplierNilTracker(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	laStrategy := enabledActivityStrategy()
	fakeClock := fakeclock.NewFakePassiveClock(t0)
	ctrl := NewDecayController(nil, nil, fakeClock)

	if got := ctrl.Multiplier(ekFamily, "", laStrategy); got != 1.0 {
		t.Errorf("ctrl.Multiplier(%q, %q, ...) at t0 = %v, want 1.0", ekFamily, "", got)
	}
	fakeClock.SetTime(t0.Add(24 * time.Hour))
	if got := ctrl.Multiplier(ekFamily, "", laStrategy); got != 1.0 {
		t.Errorf("ctrl.Multiplier(%q, %q, ...) at t0+24h = %v, want 1.0", ekFamily, "", got)
	}
	if len(ctrl.states) != 0 {
		t.Errorf("ctrl.states after nil-tracker Multiplier() = %v, want empty", ctrl.states)
	}
}

func TestDecayControllerReconcile(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	laStrategy := enabledActivityStrategy()

	for _, tc := range []struct {
		desc           string
		activeRequests map[string]map[string]apiv1.ResourceList
		wantKeys       map[workloadKey]bool
	}{
		{
			desc: "prunes disappeared workload and disabled family while keeping active workload",
			activeRequests: map[string]map[string]apiv1.ResourceList{
				ekFamily: {"": {}},
			},
			wantKeys: map[workloadKey]bool{ekDefaultKey: true},
		},
		{
			desc:           "nil activeRequests prunes all tracked states",
			activeRequests: nil,
			wantKeys:       map[workloadKey]bool{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ctrl := NewDecayController(&Tracker{}, nil, fakeclock.NewFakePassiveClock(t0))
			ctrl.Multiplier(ekFamily, "", laStrategy)
			ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy)
			ctrl.Multiplier(e4aFamily, "", laStrategy)

			ctrl.Reconcile(tc.activeRequests)

			gotKeys := make(map[workloadKey]bool, len(ctrl.states))
			for k := range ctrl.states {
				gotKeys[k] = true
			}
			if diff := cmp.Diff(tc.wantKeys, gotKeys, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ctrl.Reconcile() (%s) states keys diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestDecayControllerReconcileResetsFirstSeenWhenWorkloadReappears(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	fakeClock := fakeclock.NewFakePassiveClock(t0)
	ctrl := NewDecayController(&Tracker{}, nil, fakeClock)
	laStrategy := enabledActivityStrategy()

	ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy)
	ctrl.Reconcile(nil)

	fakeClock.SetTime(t0.Add(30 * time.Hour))
	if got := ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy); got != 1.0 {
		t.Errorf("ctrl.Multiplier(%q, %q, ...) after prune and reappear = %v, want 1.0", ekFamily, testWorkloadID, got)
	}
}

func TestDecayControllerReconcileNilController(t *testing.T) {
	var ctrl *DecayController
	ctrl.Reconcile(nil)
}

type fakeClusterInfo struct {
	createTime time.Time
}

func (f fakeClusterInfo) GetClusterCreateTime() time.Time {
	return f.createTime
}
