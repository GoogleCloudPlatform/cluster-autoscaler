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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	fakeclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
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

func TestDecayControllerLoad(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	v3Strategies := map[string]strategy.LookaheadPodStrategy{
		ekFamily: {
			Status: strategy.Enabled,
			ActivityAwareConfig: &strategy.ActivityAwareConfig{
				Enabled:                     true,
				CPUBaselineSmoothingMinutes: 15,
				HeartbeatIntervalMinutes:    60,
				DecayStages: []strategy.DecayStage{
					{InactivityHours: 24, Multiplier: 0.67},
				},
			},
		},
	}
	v2Strategies := map[string]strategy.LookaheadPodStrategy{
		ekFamily: {Status: strategy.Enabled},
	}

	const limitedWorkloadID = "NoSchedule:group:limited"
	defaultKey := workloadKey{machineFamily: ekFamily}
	sepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}
	limitedKey := workloadKey{machineFamily: ekFamily, workloadID: limitedWorkloadID}

	validCM := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
		Data: map[string]string{
			stateDataKey: `{
  "version": 1,
  "lastHeartbeatTime": "2026-10-01T11:50:00Z",
  "workloads": {
    "ek": {
      "": {
        "lastActivityTime": "2026-10-01T10:00:00Z",
        "lastTrigger": "cpu_spike",
        "lastRecordedCpuMilli": 8000,
        "firstSeen": "2026-09-30T11:00:00Z",
        "stage": 1
      },
      "NoSchedule:group:one": {
        "firstSeen": "2026-09-28T04:00:00Z",
        "stage": 2
      },
      "NoSchedule:group:limited": {
        "lastActivityTime": "2026-10-01T11:00:00Z",
        "lastTrigger": "pod_scheduled",
        "lastRecordedCpuMilli": 6000
      }
    },
    "e4a": {
      "": {
        "lastActivityTime": "2026-10-01T11:00:00Z",
        "lastTrigger": "pod_scheduled",
        "lastRecordedCpuMilli": 4000,
        "firstSeen": "2026-09-30T11:00:00Z",
        "stage": 1
      }
    }
  }
}`,
		},
	}
	skewedCM := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
		Data: map[string]string{
			stateDataKey: `{
  "version": 1,
  "lastHeartbeatTime": "2026-10-01T13:00:00Z",
  "workloads": {
    "ek": {
      "": {
        "firstSeen": "2026-09-30T11:00:00Z",
        "stage": -2
      }
    }
  }
}`,
		},
	}
	emptyOldCM := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
		Data: map[string]string{
			stateDataKey: `{"version":1,"lastHeartbeatTime":"2026-09-24T12:00:00Z"}`,
		},
	}
	invalidCM := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
		Data:       map[string]string{stateDataKey: "{not-valid-json"},
	}

	for _, tc := range []struct {
		desc              string
		initialLoaded     bool
		initialStates     map[workloadKey]*workloadDecayState
		configMap         *apiv1.ConfigMap
		getErr            error
		strategies        map[string]strategy.LookaheadPodStrategy
		wantLoaded        bool
		wantGetCalls      int
		wantLastHeartbeat time.Time
		wantStates        map[workloadKey]*workloadDecayState
		wantEvents        map[workloadKey]WorkloadState
		wantCPUBaselines  map[workloadKey]int64
		wantSyncErrors    map[string]int
	}{
		{
			desc:              "loaded false and empty state recovers valid ConfigMap",
			configMap:         validCM,
			strategies:        v3Strategies,
			wantLoaded:        true,
			wantGetCalls:      1,
			wantLastHeartbeat: t0.Add(-10 * time.Minute),
			wantStates: map[workloadKey]*workloadDecayState{
				defaultKey: {stage: 1, firstSeen: t0.Add(-25 * time.Hour)},
				sepKey:     {stage: 2, firstSeen: t0.Add(-80 * time.Hour)},
			},
			wantEvents: map[workloadKey]WorkloadState{
				defaultKey: {LastActivityTime: t0.Add(-2 * time.Hour), LastTrigger: TriggerCPUSpike},
				limitedKey: {LastActivityTime: t0.Add(-time.Hour), LastTrigger: TriggerPodScheduled},
			},
			wantCPUBaselines: map[workloadKey]int64{
				defaultKey: 8000,
				limitedKey: 6000,
			},
		},
		{
			desc:              "loaded false clamps future lastHeartbeatTime and negative stage",
			configMap:         skewedCM,
			strategies:        v3Strategies,
			wantLoaded:        true,
			wantGetCalls:      1,
			wantLastHeartbeat: t0,
			wantStates: map[workloadKey]*workloadDecayState{
				defaultKey: {stage: fullCapacityStage, firstSeen: t0.Add(-25 * time.Hour)},
			},
		},
		{
			desc:          "loaded true and empty state skips ConfigMap read",
			initialLoaded: true,
			configMap:     validCM,
			strategies:    v3Strategies,
			wantLoaded:    true,
		},
		{
			desc:           "loaded false and empty state with invalid JSON sets loaded, increments read error, and keeps state empty",
			configMap:      invalidCM,
			strategies:     v3Strategies,
			wantLoaded:     true,
			wantGetCalls:   1,
			wantSyncErrors: map[string]int{stateSyncOpRead: 1},
		},
		{
			desc:          "loaded true and non-empty state with invalid JSON returns early without modifying state",
			initialLoaded: true,
			initialStates: map[workloadKey]*workloadDecayState{
				defaultKey: {stage: 2, firstSeen: t0.Add(-80 * time.Hour)},
			},
			configMap:  invalidCM,
			strategies: v3Strategies,
			wantLoaded: true,
			wantStates: map[workloadKey]*workloadDecayState{
				defaultKey: {stage: 2, firstSeen: t0.Add(-80 * time.Hour)},
			},
		},
		{
			desc:           "loaded false with API Get error fails open and sets loaded",
			getErr:         apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultStateConfigMapName, nil),
			strategies:     v3Strategies,
			wantLoaded:     true,
			wantGetCalls:   1,
			wantSyncErrors: map[string]int{stateSyncOpRead: 1},
		},
		{
			desc:              "loaded false with empty workloads and old lastHeartbeatTime preserves heartbeat and empty state",
			configMap:         emptyOldCM,
			strategies:        v3Strategies,
			wantLoaded:        true,
			wantGetCalls:      1,
			wantLastHeartbeat: t0.Add(-7 * 24 * time.Hour),
		},
		{
			desc:         "loaded false with missing ConfigMap sets loaded and keeps state empty",
			strategies:   v3Strategies,
			wantLoaded:   true,
			wantGetCalls: 1,
		},
		{
			desc:       "V2-only strategy skips ConfigMap read and leaves loaded false",
			configMap:  validCM,
			strategies: v2Strategies,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			var objs []runtime.Object
			if tc.configMap != nil {
				objs = append(objs, tc.configMap.DeepCopy())
			}
			client := fake.NewSimpleClientset(objs...)
			getCalls := 0
			client.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
				getCalls++
				if tc.getErr != nil {
					return true, nil, tc.getErr
				}
				return false, nil, nil
			})

			fakeClock := fakeclock.NewFakeClock(t0)
			tracker := NewTracker(nil, nil, nil, nil, taints.TaintConfig{}, fakeClock)
			store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)
			metricsMock := &fakeDecayMetrics{}
			ctrl := NewDecayController(tracker, nil, metricsMock, store, fakeClock)
			ctrl.loaded = tc.initialLoaded
			for k, st := range tc.initialStates {
				copied := *st
				ctrl.states[k] = &copied
			}

			ctrl.Load(t.Context(), tc.strategies)

			if ctrl.loaded != tc.wantLoaded {
				t.Errorf("DecayController.Load() [%s] loaded = %v, want %v", tc.desc, ctrl.loaded, tc.wantLoaded)
			}
			if getCalls != tc.wantGetCalls {
				t.Errorf("DecayController.Load() [%s] Get calls = %d, want %d", tc.desc, getCalls, tc.wantGetCalls)
			}
			var gotLastHeartbeat time.Time
			if ctrl.lastPersisted != nil {
				gotLastHeartbeat = ctrl.lastPersisted.LastHeartbeatTime
			}
			if !gotLastHeartbeat.Equal(tc.wantLastHeartbeat) {
				t.Errorf("DecayController.Load() [%s] lastPersisted.LastHeartbeatTime = %v, want %v", tc.desc, gotLastHeartbeat, tc.wantLastHeartbeat)
			}
			if diff := cmp.Diff(tc.wantStates, ctrl.states, cmp.AllowUnexported(workloadDecayState{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Load() [%s] states diff (-want +got):\n%s", tc.desc, diff)
			}
			if diff := cmp.Diff(tc.wantEvents, tracker.latestEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Load() [%s] latestEvents diff (-want +got):\n%s", tc.desc, diff)
			}
			gotBaselines := make(map[workloadKey]int64, len(tracker.userPodsCPUBaselines))
			for k, b := range tracker.userPodsCPUBaselines {
				gotBaselines[k] = b.milliCPU
			}
			if diff := cmp.Diff(tc.wantCPUBaselines, gotBaselines, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Load() [%s] cpuBaselines diff (-want +got):\n%s", tc.desc, diff)
			}
			if diff := cmp.Diff(tc.wantSyncErrors, metricsMock.syncErrors, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Load() [%s] syncErrors diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestDecayControllerLoadBehavior(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekStrategy := strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled:                     true,
			ActivityThresholdMilliCPU:   2000,
			CPUBaselineSmoothingMinutes: 15,
			HeartbeatIntervalMinutes:    60,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 24, Multiplier: 0.5},
			},
		},
	}
	strategies := map[string]strategy.LookaheadPodStrategy{ekFamily: ekStrategy}

	// Persisted Stage 1 workload (FirstSeen 30h ago) with an 8000m CPU baseline.
	persistedCM := &apiv1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceSystem, Name: DefaultStateConfigMapName},
		Data: map[string]string{
			stateDataKey: `{"version":1,"lastHeartbeatTime":"2026-10-01T11:55:00Z","workloads":{"ek":{"":{"lastRecordedCpuMilli":8000,"firstSeen":"2026-09-30T06:00:00Z","stage":1}}}}`,
		},
	}

	type behaviorStep struct {
		offset         time.Duration
		cpuMilli       int64
		wantMultiplier float64
	}

	for _, tc := range []struct {
		desc  string
		steps []behaviorStep
	}{
		{
			desc: "steady CPU after restart preserves recovered decay stage without false spike",
			steps: []behaviorStep{
				{offset: 0, cpuMilli: 8000, wantMultiplier: 0.5},
			},
		},
		{
			desc: "CPU spike above restored baseline wakes recovered stage to full capacity",
			steps: []behaviorStep{
				{offset: 0, cpuMilli: 10000, wantMultiplier: 1.0},
			},
		},
		{
			desc: "restored smoothingTTL suppresses false spike on transient dip within window",
			steps: []behaviorStep{
				{offset: 5 * time.Minute, cpuMilli: 4000, wantMultiplier: 0.5},
				{offset: 10 * time.Minute, cpuMilli: 8000, wantMultiplier: 0.5},
			},
		},
		{
			desc: "restored smoothingTTL decays baseline after smoothing window expires",
			steps: []behaviorStep{
				{offset: 16 * time.Minute, cpuMilli: 4000, wantMultiplier: 0.5},
				{offset: 17 * time.Minute, cpuMilli: 6000, wantMultiplier: 1.0},
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakeClock(t0)
			tracker := NewTracker(&fakeStrategyProvider{strategies: strategies}, testMCPGetter, nil, nil, taints.TaintConfig{}, fakeClock)
			store := NewConfigMapStore(fake.NewSimpleClientset(persistedCM.DeepCopy()), metav1.NamespaceSystem, DefaultStateConfigMapName)
			ctrl := NewDecayController(tracker, nil, nil, store, fakeClock)

			ctrl.Load(t.Context(), strategies)

			for i, step := range tc.steps {
				fakeClock.SetTime(t0.Add(step.offset))
				tracker.RecordRequestedCPU(map[string]map[string]apiv1.ResourceList{
					ekFamily: {
						"": {apiv1.ResourceCPU: *resource.NewMilliQuantity(step.cpuMilli, resource.DecimalSI)},
					},
				})
				if got := ctrl.Multiplier(ekFamily, "", ekStrategy); got != step.wantMultiplier {
					t.Errorf("step %d: ctrl.Multiplier() [%s] = %v, want %v", i, tc.desc, got, step.wantMultiplier)
				}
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
		wantTransitions   map[transitionMetricKey]int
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
				{machineFamily: ekFamily, fromStage: 1, toStage: 2, trigger: string(TriggerInactivityTimeout)}: 1,
				{machineFamily: ekFamily, fromStage: 2, toStage: 3, trigger: string(TriggerInactivityTimeout)}: 1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 3, trigger: string(TriggerInactivityTimeout)}: 1,
				{machineFamily: ekFamily, fromStage: 3, toStage: 0, trigger: string(TriggerCPUSpike)}:          1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 2, trigger: string(TriggerInactivityTimeout)}: 1,
				{machineFamily: ekFamily, fromStage: 2, toStage: 0, trigger: string(TriggerCPUSpike)}:          1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
		},
		{
			desc: "unknown cluster create time is treated as mature",
			steps: []evalStep{
				{at: t0, family: ekFamily, laStrategy: newClusterStrategy, wantMultiplier: 1.0},
				{at: t0.Add(24 * time.Hour), family: ekFamily, laStrategy: newClusterStrategy, wantMultiplier: 0.67},
			},
			wantStages: map[workloadKey]int{ekDefaultKey: 1},
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}:  1,
				{machineFamily: e4aFamily, fromStage: 0, toStage: 2, trigger: string(TriggerInactivityTimeout)}: 1,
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
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakeClock(t0)
			tracker := &Tracker{
				latestEvents: map[workloadKey]WorkloadState{},
			}
			metricsMock := &fakeDecayMetrics{}
			ctrl := NewDecayController(tracker, fakeClusterInfo{createTime: tc.clusterCreateTime}, metricsMock, nil, fakeClock)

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
			if diff := cmp.Diff(tc.wantTransitions, metricsMock.transitions, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ctrl.Multiplier(%q) transition metrics diff (-want +got):\n%s", tc.desc, diff)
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
	fakeClock := fakeclock.NewFakeClock(t0)
	ctrl := NewDecayController(nil, nil, nil, nil, fakeClock)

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
		desc              string
		activeRequests    map[string]map[string]apiv1.ResourceList
		enabledStrategies map[string]strategy.LookaheadPodStrategy
		wantKeys          map[workloadKey]bool
	}{
		{
			desc: "prunes disappeared workload and disabled family while keeping active workload",
			activeRequests: map[string]map[string]apiv1.ResourceList{
				ekFamily: {"": {}},
			},
			enabledStrategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily: laStrategy,
			},
			wantKeys: map[workloadKey]bool{ekDefaultKey: true},
		},
		{
			desc: "prunes family switched from V3 to V2 even when requests remain active",
			activeRequests: map[string]map[string]apiv1.ResourceList{
				ekFamily:  {"": {}},
				e4aFamily: {"": {}},
			},
			enabledStrategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily:  laStrategy,
				e4aFamily: {Status: strategy.Enabled},
			},
			wantKeys: map[workloadKey]bool{ekDefaultKey: true},
		},
		{
			desc: "nil activeRequests prunes all tracked states",
			enabledStrategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily:  laStrategy,
				e4aFamily: laStrategy,
			},
			wantKeys: map[workloadKey]bool{},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ctrl := NewDecayController(&Tracker{}, nil, nil, nil, fakeclock.NewFakeClock(t0))
			ctrl.Multiplier(ekFamily, "", laStrategy)
			ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy)
			ctrl.Multiplier(e4aFamily, "", laStrategy)

			ctrl.Reconcile(t.Context(), tc.activeRequests, tc.activeRequests, tc.enabledStrategies)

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
	fakeClock := fakeclock.NewFakeClock(t0)
	ctrl := NewDecayController(&Tracker{}, nil, nil, nil, fakeClock)
	laStrategy := enabledActivityStrategy()

	ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy)
	ctrl.Reconcile(t.Context(), nil, nil, nil)

	fakeClock.SetTime(t0.Add(30 * time.Hour))
	if got := ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy); got != 1.0 {
		t.Errorf("ctrl.Multiplier(%q, %q, ...) after prune and reappear = %v, want 1.0", ekFamily, testWorkloadID, got)
	}
}

func TestDecayControllerReconcileNilController(t *testing.T) {
	var ctrl *DecayController
	ctrl.Reconcile(t.Context(), nil, nil, nil)
}

func TestDecayControllerDecayStageMetrics(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	ekDefaultKey := workloadKey{machineFamily: ekFamily}
	ekSepKey := workloadKey{machineFamily: ekFamily, workloadID: testWorkloadID}

	v3Strategy := strategy.LookaheadPodStrategy{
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
	v2Strategy := strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
	}

	type workloadEval struct {
		family     string
		workloadID string
		laStrategy strategy.LookaheadPodStrategy
	}
	type loopStep struct {
		at          time.Time
		setActivity map[workloadKey]WorkloadState
		evals       []workloadEval
		wantMetrics map[decayStageKey]int
	}

	for _, tc := range []struct {
		desc            string
		loops           []loopStep
		wantTransitions map[transitionMetricKey]int
	}{
		{
			desc: "disabled activityAwareConfig emits no stage metrics",
			loops: []loopStep{
				{
					at:          t0,
					evals:       []workloadEval{{family: ekFamily, laStrategy: v2Strategy}},
					wantMetrics: map[decayStageKey]int{},
				},
			},
		},
		{
			desc: "aggregates workload separations per (machineFamily, stage)",
			loops: []loopStep{
				{
					at: t0,
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
						{family: e4aFamily, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}:  2,
						{machineFamily: e4aFamily, stage: 0}: 1,
					},
				},
			},
		},
		{
			desc: "transitioning all workloads out of a stage emits explicit 0 for the previous stage",
			loops: []loopStep{
				{
					at: t0,
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 2,
					},
				},
				{
					at: t0.Add(24 * time.Hour),
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 0,
						{machineFamily: ekFamily, stage: 1}: 2,
					},
				},
			},
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 2,
			},
		},
		{
			desc: "fast ramp-up updates both old and new stage counts",
			loops: []loopStep{
				{
					at: t0,
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 2,
					},
				},
				{
					at: t0.Add(144 * time.Hour),
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 0,
						{machineFamily: ekFamily, stage: 3}: 2,
					},
				},
				{
					at:          t0.Add(145 * time.Hour),
					setActivity: map[workloadKey]WorkloadState{ekSepKey: {LastActivityTime: t0.Add(145 * time.Hour), LastTrigger: TriggerCPUSpike}},
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 1,
						{machineFamily: ekFamily, stage: 3}: 1,
					},
				},
			},
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 3, trigger: string(TriggerInactivityTimeout)}: 2,
				{machineFamily: ekFamily, fromStage: 3, toStage: 0, trigger: string(TriggerCPUSpike)}:          1,
			},
		},
		{
			desc: "rolling back from V3 to V2 zeroes out previously reported stage",
			loops: []loopStep{
				{
					at:          t0,
					setActivity: map[workloadKey]WorkloadState{ekDefaultKey: {LastActivityTime: t0, LastTrigger: TriggerCPUSpike}},
					evals:       []workloadEval{{family: ekFamily, laStrategy: v3Strategy}},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 1,
					},
				},
				{
					at:    t0.Add(time.Minute),
					evals: []workloadEval{{family: ekFamily, laStrategy: v2Strategy}},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 0,
					},
				},
			},
		},
		{
			desc: "pruning disappeared workload updates and zeroes vacated stage",
			loops: []loopStep{
				{
					at: t0,
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: ekFamily, workloadID: testWorkloadID, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 2,
					},
				},
				{
					at:    t0.Add(time.Minute),
					evals: []workloadEval{{family: ekFamily, laStrategy: v3Strategy}},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 1,
					},
				},
				{
					at:    t0.Add(2 * time.Minute),
					evals: nil,
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}: 0,
					},
				},
			},
		},
		{
			desc: "disabling lookahead globally zeroes out all previously reported stages",
			loops: []loopStep{
				{
					at: t0,
					evals: []workloadEval{
						{family: ekFamily, laStrategy: v3Strategy},
						{family: e4aFamily, laStrategy: v3Strategy},
					},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}:  1,
						{machineFamily: e4aFamily, stage: 0}: 1,
					},
				},
				{
					at:    t0.Add(24 * time.Hour),
					evals: []workloadEval{{family: ekFamily, laStrategy: v3Strategy}},
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}:  0,
						{machineFamily: ekFamily, stage: 1}:  1,
						{machineFamily: e4aFamily, stage: 0}: 0,
					},
				},
				{
					at:    t0.Add(25 * time.Hour),
					evals: nil,
					wantMetrics: map[decayStageKey]int{
						{machineFamily: ekFamily, stage: 0}:  0,
						{machineFamily: ekFamily, stage: 1}:  0,
						{machineFamily: e4aFamily, stage: 0}: 0,
					},
				},
			},
			wantTransitions: map[transitionMetricKey]int{
				{machineFamily: ekFamily, fromStage: 0, toStage: 1, trigger: string(TriggerInactivityTimeout)}: 1,
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakeClock(t0)
			tracker := &Tracker{
				latestEvents: map[workloadKey]WorkloadState{},
			}
			metricsMock := &fakeDecayMetrics{}
			ctrl := NewDecayController(tracker, nil, metricsMock, nil, fakeClock)

			for i, loop := range tc.loops {
				fakeClock.SetTime(loop.at)
				for k, act := range loop.setActivity {
					tracker.latestEvents[k] = act
				}
				var activeRequests map[string]map[string]apiv1.ResourceList
				var enabledStrategies map[string]strategy.LookaheadPodStrategy
				if len(loop.evals) > 0 {
					activeRequests = make(map[string]map[string]apiv1.ResourceList)
					enabledStrategies = make(map[string]strategy.LookaheadPodStrategy)
					for _, e := range loop.evals {
						ctrl.Multiplier(e.family, e.workloadID, e.laStrategy)
						if activeRequests[e.family] == nil {
							activeRequests[e.family] = make(map[string]apiv1.ResourceList)
						}
						activeRequests[e.family][e.workloadID] = apiv1.ResourceList{}
						enabledStrategies[e.family] = e.laStrategy
					}
				}
				ctrl.Reconcile(t.Context(), activeRequests, activeRequests, enabledStrategies)

				if diff := cmp.Diff(loop.wantMetrics, metricsMock.stages, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("loop %d: DecayController.Reconcile() for %q stage metrics diff (-want +got):\n%s", i, tc.desc, diff)
				}
			}
			if diff := cmp.Diff(tc.wantTransitions, metricsMock.transitions, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Reconcile() for %q transition metrics diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestDecayControllerPersistsState(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	strategyWith := func(heartbeatMinutes, inactivityHours int) strategy.LookaheadPodStrategy {
		return strategy.LookaheadPodStrategy{
			Status: strategy.Enabled,
			ActivityAwareConfig: &strategy.ActivityAwareConfig{
				Enabled:                  true,
				HeartbeatIntervalMinutes: heartbeatMinutes,
				DecayStages: []strategy.DecayStage{
					{InactivityHours: inactivityHours, Multiplier: 0.5},
				},
			},
		}
	}
	defaultStrategies := map[string]strategy.LookaheadPodStrategy{
		ekFamily: strategyWith(15, 1),
	}

	const limitedWorkloadID = "NoSchedule:group:limited"
	defaultKey := workloadKey{machineFamily: ekFamily}
	limitedKey := workloadKey{machineFamily: ekFamily, workloadID: limitedWorkloadID}

	type persistStep struct {
		at                   time.Time
		reconcileWorkloadIDs []string
		events               map[workloadKey]WorkloadState
		cpu                  map[workloadKey]int64
		wantWorkloads        map[string]PersistedEntry
		wantWriteTime        time.Time
	}

	for _, tc := range []struct {
		desc              string
		enabledStrategies map[string]strategy.LookaheadPodStrategy
		steps             []persistStep
	}{
		{
			desc: "initial workload and new activity in stage 0 write immediately",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(time.Minute),
					reconcileWorkloadIDs: []string{""},
					events:               map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0.Add(time.Minute), LastTrigger: TriggerPodScheduled}},
					cpu:                  map[workloadKey]int64{defaultKey: 12000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastActivityTime: t0.Add(time.Minute), LastTrigger: TriggerPodScheduled, LastRecordedCPUMilli: 12000},
					},
					wantWriteTime: t0.Add(time.Minute),
				},
			},
		},
		{
			desc: "adding and removing workload separation write immediately",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(time.Minute),
					reconcileWorkloadIDs: []string{"", testWorkloadID},
					wantWorkloads: map[string]PersistedEntry{
						"":             {FirstSeen: t0},
						testWorkloadID: {FirstSeen: t0.Add(time.Minute)},
					},
					wantWriteTime: t0.Add(time.Minute),
				},
				{
					at:                   t0.Add(2 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0},
					},
					wantWriteTime: t0.Add(2 * time.Minute),
				},
			},
		},
		{
			desc: "workloads tracked only in tracker are not persisted",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(time.Minute),
					reconcileWorkloadIDs: []string{""},
					events:               map[workloadKey]WorkloadState{limitedKey: {LastActivityTime: t0.Add(time.Minute), LastTrigger: TriggerCPUSpike}},
					cpu:                  map[workloadKey]int64{limitedKey: 8000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0},
					},
					wantWriteTime: t0,
				},
			},
		},
		{
			desc: "unchanged state skips writes until heartbeat (15 min) elapses",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(14 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(15 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0.Add(15 * time.Minute),
				},
			},
		},
		{
			desc: "stage transition writes immediately before next heartbeat",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					events:               map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0.Add(-55 * time.Minute), LastTrigger: TriggerPodScheduled}},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastActivityTime: t0.Add(-55 * time.Minute), LastTrigger: TriggerPodScheduled},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(6 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					events:               map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0.Add(-55 * time.Minute), LastTrigger: TriggerPodScheduled}},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastActivityTime: t0.Add(-55 * time.Minute), LastTrigger: TriggerPodScheduled, Stage: 1},
					},
					wantWriteTime: t0.Add(6 * time.Minute),
				},
			},
		},
		{
			desc: "removing last workload writes empty snapshot and skips subsequent heartbeats",
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					events:               map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0, LastTrigger: TriggerPodScheduled}},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastActivityTime: t0, LastTrigger: TriggerPodScheduled},
					},
					wantWriteTime: t0,
				},
				{
					at:            t0.Add(time.Minute),
					events:        map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0, LastTrigger: TriggerPodScheduled}},
					wantWriteTime: t0.Add(time.Minute),
				},
				{
					at:            t0.Add(time.Hour),
					events:        map[workloadKey]WorkloadState{defaultKey: {LastActivityTime: t0, LastTrigger: TriggerPodScheduled}},
					wantWriteTime: t0.Add(time.Minute),
				},
			},
		},
		{
			desc: "multiple families use shortest positive heartbeat interval",
			enabledStrategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily:  strategyWith(15, 24),
				e4aFamily: strategyWith(5, 24),
			},
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(4 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(5 * time.Minute),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0.Add(5 * time.Minute),
				},
			},
		},
		{
			desc: "non-positive heartbeat interval skips steady-state heartbeats but persists state changes",
			enabledStrategies: map[string]strategy.LookaheadPodStrategy{
				ekFamily: strategyWith(0, 24),
			},
			steps: []persistStep{
				{
					at:                   t0,
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(2 * time.Hour),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 4000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 4000},
					},
					wantWriteTime: t0,
				},
				{
					at:                   t0.Add(2*time.Hour + time.Minute),
					reconcileWorkloadIDs: []string{""},
					cpu:                  map[workloadKey]int64{defaultKey: 8000},
					wantWorkloads: map[string]PersistedEntry{
						"": {FirstSeen: t0, LastRecordedCPUMilli: 8000},
					},
					wantWriteTime: t0.Add(2*time.Hour + time.Minute),
				},
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakeClock(t0)
			store := NewConfigMapStore(fake.NewSimpleClientset(), metav1.NamespaceSystem, DefaultStateConfigMapName)
			tracker := &Tracker{}
			ctrl := NewDecayController(tracker, nil, nil, store, fakeClock)
			strategies := tc.enabledStrategies
			if strategies == nil {
				strategies = defaultStrategies
			}

			for i, step := range tc.steps {
				fakeClock.SetTime(step.at)
				tracker.latestEvents = map[workloadKey]WorkloadState{}
				for k, ev := range step.events {
					tracker.latestEvents[k] = ev
				}
				tracker.userPodsCPUBaselines = map[workloadKey]*cpuBaseline{}
				for k, milliCPU := range step.cpu {
					tracker.userPodsCPUBaselines[k] = &cpuBaseline{milliCPU: milliCPU}
				}
				var active map[string]map[string]apiv1.ResourceList
				var enabledStrategies map[string]strategy.LookaheadPodStrategy
				if len(step.reconcileWorkloadIDs) > 0 {
					active = make(map[string]map[string]apiv1.ResourceList, len(strategies))
					enabledStrategies = strategies
					for family, laStrategy := range strategies {
						active[family] = make(map[string]apiv1.ResourceList, len(step.reconcileWorkloadIDs))
						for _, id := range step.reconcileWorkloadIDs {
							ctrl.Multiplier(family, id, laStrategy)
							active[family][id] = apiv1.ResourceList{}
						}
					}
				}
				ctrl.Reconcile(t.Context(), active, active, enabledStrategies)

				got, err := store.load(t.Context())
				if err != nil || got == nil {
					t.Fatalf("step %d: DecayController.Reconcile() [%s]: store.load() = (%+v, %v), want non-nil state", i, tc.desc, got, err)
				}
				if diff := cmp.Diff(step.wantWorkloads, got.Workloads[ekFamily]); diff != "" {
					t.Errorf("step %d: DecayController.Reconcile() [%s] workloads diff (-want +got):\n%s", i, tc.desc, diff)
				}
				if !got.LastHeartbeatTime.Equal(step.wantWriteTime) {
					t.Errorf("step %d: DecayController.Reconcile() [%s] LastHeartbeatTime = %v, want %v", i, tc.desc, got.LastHeartbeatTime, step.wantWriteTime)
				}
			}
		})
	}
}

func TestDecayControllerPersistLimitedRequests(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	laStrategy := strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled:                  true,
			HeartbeatIntervalMinutes: 15,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 1, Multiplier: 0.5},
			},
		},
	}
	enabledStrategies := map[string]strategy.LookaheadPodStrategy{ekFamily: laStrategy}
	toRequests := func(ids []string) map[string]map[string]apiv1.ResourceList {
		byWorkload := make(map[string]apiv1.ResourceList, len(ids))
		for _, id := range ids {
			byWorkload[id] = apiv1.ResourceList{}
		}
		return map[string]map[string]apiv1.ResourceList{ekFamily: byWorkload}
	}

	for _, tc := range []struct {
		desc                string
		reconcileActiveIDs  []string
		reconcileLimitedIDs []string
		wantPersisted       map[string]PersistedEntry
		wantMultipliersAt1h map[string]float64
	}{
		{
			desc:                "workload dropped from limitedRequests is removed from ConfigMap while kept in memory",
			reconcileActiveIDs:  []string{"", testWorkloadID},
			reconcileLimitedIDs: []string{""},
			wantPersisted: map[string]PersistedEntry{
				"": {FirstSeen: t0},
			},
			wantMultipliersAt1h: map[string]float64{
				"":             0.5,
				testWorkloadID: 0.5,
			},
		},
		{
			desc:                "workload in both activeRequests and limitedRequests stays persisted and in memory",
			reconcileActiveIDs:  []string{"", testWorkloadID},
			reconcileLimitedIDs: []string{"", testWorkloadID},
			wantPersisted: map[string]PersistedEntry{
				"":             {FirstSeen: t0},
				testWorkloadID: {FirstSeen: t0},
			},
			wantMultipliersAt1h: map[string]float64{
				"":             0.5,
				testWorkloadID: 0.5,
			},
		},
		{
			desc:                "workload removed from activeRequests is pruned from both ConfigMap and memory",
			reconcileActiveIDs:  []string{""},
			reconcileLimitedIDs: []string{""},
			wantPersisted: map[string]PersistedEntry{
				"": {FirstSeen: t0},
			},
			wantMultipliersAt1h: map[string]float64{
				"":             0.5,
				testWorkloadID: 1.0,
			},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			fakeClock := fakeclock.NewFakeClock(t0)
			store := NewConfigMapStore(fake.NewSimpleClientset(), metav1.NamespaceSystem, DefaultStateConfigMapName)
			ctrl := NewDecayController(&Tracker{}, nil, nil, store, fakeClock)

			initial := toRequests([]string{"", testWorkloadID})
			ctrl.Multiplier(ekFamily, "", laStrategy)
			ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy)
			ctrl.Reconcile(t.Context(), initial, initial, enabledStrategies)

			fakeClock.SetTime(t0.Add(time.Minute))
			ctrl.Reconcile(t.Context(), toRequests(tc.reconcileActiveIDs), toRequests(tc.reconcileLimitedIDs), enabledStrategies)

			got, err := store.load(t.Context())
			if err != nil || got == nil {
				t.Fatalf("store.load() [%s] = (%+v, %v), want non-nil state", tc.desc, got, err)
			}
			if diff := cmp.Diff(tc.wantPersisted, got.Workloads[ekFamily]); diff != "" {
				t.Errorf("DecayController.Reconcile() [%s] persisted workloads diff (-want +got):\n%s", tc.desc, diff)
			}

			fakeClock.SetTime(t0.Add(time.Hour))
			gotMultipliers := map[string]float64{
				"":             ctrl.Multiplier(ekFamily, "", laStrategy),
				testWorkloadID: ctrl.Multiplier(ekFamily, testWorkloadID, laStrategy),
			}
			if diff := cmp.Diff(tc.wantMultipliersAt1h, gotMultipliers); diff != "" {
				t.Errorf("ctrl.Multiplier() [%s] at t0+1h diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

func TestDecayControllerPersistEdgeCases(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	v3Strategy := strategy.LookaheadPodStrategy{
		Status: strategy.Enabled,
		ActivityAwareConfig: &strategy.ActivityAwareConfig{
			Enabled:                  true,
			HeartbeatIntervalMinutes: 60,
			DecayStages: []strategy.DecayStage{
				{InactivityHours: 24, Multiplier: 0.67},
			},
		},
	}
	activeRequests := map[string]map[string]apiv1.ResourceList{ekFamily: {"": {}}}

	for _, tc := range []struct {
		desc               string
		laStrategy         strategy.LookaheadPodStrategy
		failAtCalls        sets.Set[int]
		loopOffsets        []time.Duration
		wantWriteCalls     int
		wantLastHeartbeats []time.Time
		wantSyncErrors     map[string]int
	}{
		{
			desc:        "V2 strategy makes zero ConfigMap writes",
			laStrategy:  strategy.LookaheadPodStrategy{Status: strategy.Enabled},
			loopOffsets: []time.Duration{0, 10 * time.Second},
		},
		{
			desc:               "transient write error backs off then succeeds after initial backoff",
			laStrategy:         v3Strategy,
			failAtCalls:        sets.New(1),
			loopOffsets:        []time.Duration{0, 30 * time.Second, time.Minute},
			wantWriteCalls:     2,
			wantLastHeartbeats: []time.Time{t0.Add(time.Minute)},
			wantSyncErrors:     map[string]int{stateSyncOpWrite: 1},
		},
		{
			desc:        "persistent write error backs off exponentially",
			laStrategy:  v3Strategy,
			failAtCalls: sets.New(1, 2, 3),
			// t=0 fails (backoff 1m); t=30s skipped; t=1m fails (backoff 2m); t=2m skipped; t=3m fails (backoff 4m).
			loopOffsets:    []time.Duration{0, 30 * time.Second, time.Minute, 2 * time.Minute, 3 * time.Minute},
			wantWriteCalls: 3,
			wantSyncErrors: map[string]int{stateSyncOpWrite: 3},
		},
		{
			desc:        "persistent write error caps backoff at maxWriteBackoff",
			laStrategy:  v3Strategy,
			failAtCalls: sets.New(1, 2, 3, 4, 5, 6),
			// Backoff doubles 1m -> 2m -> 4m -> 8m -> 16m -> 30m (capped, not 32m); t=60m skipped, t=61m succeeds.
			loopOffsets: []time.Duration{
				0,
				time.Minute,
				3 * time.Minute,
				7 * time.Minute,
				15 * time.Minute,
				31 * time.Minute,
				60 * time.Minute, // skipped, as backoff is still active.
				61 * time.Minute, // retry succeeds after 30, not 32 min.
			},
			wantWriteCalls:     7,
			wantLastHeartbeats: []time.Time{t0.Add(61 * time.Minute)},
			wantSyncErrors:     map[string]int{stateSyncOpWrite: 6},
		},
		{
			desc:        "backoff resets to initial interval after successful write",
			laStrategy:  v3Strategy,
			failAtCalls: sets.New(1, 2, 4),
			// t=0 fails (1m); t=1m fails (2m); t=3m succeeds (resets backoff); t=63m heartbeat fails (restarts at 1m); t=63m30s skipped; t=64m succeeds.
			loopOffsets: []time.Duration{
				0,
				time.Minute,
				3 * time.Minute,
				63 * time.Minute,
				63*time.Minute + 30*time.Second,
				64 * time.Minute,
			},
			wantWriteCalls: 5,
			wantLastHeartbeats: []time.Time{
				t0.Add(3 * time.Minute),
				t0.Add(3 * time.Minute),
				t0.Add(3 * time.Minute),
				t0.Add(64 * time.Minute),
			},
			wantSyncErrors: map[string]int{stateSyncOpWrite: 3},
		},
		{
			desc:        "backoff does not expire after idle period without successful write",
			laStrategy:  v3Strategy,
			failAtCalls: sets.New(1, 2, 3),
			// t=0 fails (1m); t=1m fails (2m); after >60m without success, t=62m fails and doubles to 4m (not reset to 1m), so t=64m is skipped and t=66m succeeds.
			loopOffsets: []time.Duration{
				0,
				time.Minute,
				62 * time.Minute,
				64 * time.Minute,
				66 * time.Minute,
			},
			wantWriteCalls:     4,
			wantLastHeartbeats: []time.Time{t0.Add(66 * time.Minute)},
			wantSyncErrors:     map[string]int{stateSyncOpWrite: 3},
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			writeCalls := 0
			onWrite := func(k8stesting.Action) (bool, runtime.Object, error) {
				writeCalls++
				if tc.failAtCalls.Has(writeCalls) {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, DefaultStateConfigMapName, nil)
				}
				return false, nil, nil
			}
			client.PrependReactor("create", "configmaps", onWrite)
			client.PrependReactor("update", "configmaps", onWrite)
			fakeClock := fakeclock.NewFakeClock(t0)
			store := NewConfigMapStore(client, metav1.NamespaceSystem, DefaultStateConfigMapName)
			metricsMock := &fakeDecayMetrics{}
			ctrl := NewDecayController(&Tracker{}, nil, metricsMock, store, fakeClock)

			var gotLastHeartbeats []time.Time
			for _, offset := range tc.loopOffsets {
				fakeClock.SetTime(t0.Add(offset))
				ctrl.Multiplier(ekFamily, "", tc.laStrategy)
				ctrl.Reconcile(t.Context(), activeRequests, activeRequests, map[string]strategy.LookaheadPodStrategy{ekFamily: tc.laStrategy})
				got, err := store.load(t.Context())
				if err != nil {
					t.Fatalf("store.load() [%s] at +%v failed: %v", tc.desc, offset, err)
				}
				if got != nil {
					gotLastHeartbeats = append(gotLastHeartbeats, got.LastHeartbeatTime)
				}
			}

			if writeCalls != tc.wantWriteCalls {
				t.Errorf("DecayController.Reconcile() [%s] write calls = %d, want %d", tc.desc, writeCalls, tc.wantWriteCalls)
			}
			if diff := cmp.Diff(tc.wantLastHeartbeats, gotLastHeartbeats, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("store.load() [%s] LastHeartbeatTimes diff (-want +got):\n%s", tc.desc, diff)
			}
			if diff := cmp.Diff(tc.wantSyncErrors, metricsMock.syncErrors, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DecayController.Reconcile() [%s] syncErrors diff (-want +got):\n%s", tc.desc, diff)
			}
		})
	}
}

type fakeClusterInfo struct {
	createTime time.Time
}

func (f fakeClusterInfo) GetClusterCreateTime() time.Time {
	return f.createTime
}

type transitionMetricKey struct {
	machineFamily string
	fromStage     int
	toStage       int
	trigger       string
}

type fakeDecayMetrics struct {
	stages      map[decayStageKey]int
	transitions map[transitionMetricKey]int
	syncErrors  map[string]int
}

func (f *fakeDecayMetrics) UpdateLookaheadWorkloadSeparationsPerDecayStage(machineFamily string, stage, count int) {
	if f.stages == nil {
		f.stages = make(map[decayStageKey]int)
	}
	f.stages[decayStageKey{machineFamily: machineFamily, stage: stage}] = count
}

func (f *fakeDecayMetrics) RegisterLookaheadDecayStageTransition(machineFamily string, fromStage, toStage int, trigger string) {
	if f.transitions == nil {
		f.transitions = make(map[transitionMetricKey]int)
	}
	f.transitions[transitionMetricKey{
		machineFamily: machineFamily,
		fromStage:     fromStage,
		toStage:       toStage,
		trigger:       trigger,
	}]++
}

func (f *fakeDecayMetrics) RegisterLookaheadStateSyncError(operation string) {
	if f.syncErrors == nil {
		f.syncErrors = make(map[string]int)
	}
	f.syncErrors[operation]++
}
