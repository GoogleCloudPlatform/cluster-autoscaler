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

package flexadvisor

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"google.golang.org/api/container/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestFlexAdvisorSpotUptime_PriorityFallback verifies end-to-end scale-up and
// ComputeClass status reporting when priorityDefaults sets
// minEstimatedSpotUptimeMinutes: 60 across Spot and On-Demand priorities
// (c3 Spot -> n2 Spot -> e2 On-Demand).
//
// FakeFlexAdvisorClient evaluates CapacityGuidance rules in order (first match
// wins) and defaults unmatched configs to fake.DefaultZonalCapacity (1000):
//   - An exhausted Spot shape sets capacity 0 only for its filtered uptime so
//     any other uptime falls through to DefaultZonalCapacity.
//   - Each target shape lists an allow rule (defaulting to
//     DefaultZonalCapacity) only for its expected MinEstimatedSpotUptime,
//     followed by a 0-capacity catch-all, proving CA propagated the exact
//     uptime filter without inspecting internal RPCs.
func TestFlexAdvisorSpotUptime_PriorityFallback(t *testing.T) {
	const cccName = "spot-uptime-fallback-ccc"
	const podName = "spot-uptime-pod"

	suspendedCondition := ccc.NewConditionBuilder("ProvisioningSuspended").
		WithReason("CapacityConstrained").
		WithMessage("No matching configuration is available (0/1 available) due to active capacity cooldowns across requested zones.").
		Build()

	for _, tc := range []struct {
		name                         string
		guidances                    []fake.CapacityGuidance
		wantNAPPool                  napPoolSummary
		wantProvisioningPriorityIdx  int
		wantSuspendedPriorityIndices []int
	}{
		{
			name: "c3_spot_available_at_60m",
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60),
				fake.NewGuidance("c3-standard-4").WithCapacity(0),
			},
			wantNAPPool:                 napPoolSummary{MachineType: "c3-standard-4", Spot: true},
			wantProvisioningPriorityIdx: 0,
		},
		{
			name: "falls_back_from_c3_spot_to_n2_spot_at_60m",
			guidances: []fake.CapacityGuidance{
				// c3-standard-4 has 0 capacity at 60m; other uptimes
				// default to fake.DefaultZonalCapacity.
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60).
					WithCapacity(0),
				fake.NewGuidance("n2-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60),
				fake.NewGuidance("n2-standard-4").WithCapacity(0),
			},
			wantNAPPool:                  napPoolSummary{MachineType: "n2-standard-4", Spot: true},
			wantProvisioningPriorityIdx:  1,
			wantSuspendedPriorityIndices: []int{0},
		},
		{
			name: "falls_back_from_spot_priorities_to_on_demand",
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60).
					WithCapacity(0),
				fake.NewGuidance("n2-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60).
					WithCapacity(0),
				// On-Demand priority queries without a Spot uptime filter.
				fake.NewGuidance("e2-standard-4").
					WithProvisioningMode(instanceavailability.Standard).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("e2-standard-4").WithCapacity(0),
			},
			wantNAPPool:                  napPoolSummary{MachineType: "e2-standard-4", Spot: false},
			wantProvisioningPriorityIdx:  2,
			wantSuspendedPriorityIndices: []int{0, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cccObj := ccc.NewComputeClassBuilder(cccName).
				WithNodePoolAutoCreation(true).
				WithPriorityDefaults(&v1.PriorityDefaults{
					MinEstimatedSpotUptimeMinutes: ptr.To(60),
				}).
				WithPriorities(
					v1.Priority{
						MachineType: ptr.To("c3-standard-4"),
						Spot:        ptr.To(true),
					},
					v1.Priority{
						MachineType: ptr.To("n2-standard-4"),
						Spot:        ptr.To(true),
					},
					v1.Priority{
						MachineType: ptr.To("e2-standard-4"),
						Spot:        ptr.To(false),
					},
				).
				Build()

			testConfig := integration.NewTestConfig().
				WithCccCrds(cccObj).
				WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithAutoprovisioningLocations(ZoneB),
				).
				WithOverrides(
					integration.WithAutoProvisioningEnabled(),
					integration.WithFlexAdvisorEnabled(),
					integration.WithEnhancedCrdStatusReportingEnabled(),
				)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(tc.guidances...)

				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, cccName)

				testPod := test.BuildTestPod(podName, 3000, 12000, test.MarkUnschedulable(), pod.WithCCC(cccName), withSpotToleration())
				infra.Fakes.K8s.AddPod(testPod)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				napPools := infra.Fakes.GkeService.GetAutoprovisionedNodePools()
				if diff := cmp.Diff([]napPoolSummary{tc.wantNAPPool}, summarize(napPools)); diff != "" {
					t.Errorf("GetAutoprovisionedNodePools() diff (-want +got):\n%s", diff)
				}

				updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods(testPod.Namespace).Get(ctx, testPod.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Pods().Get(%q) failed: %v", testPod.Name, err)
				}
				if len(napPools) == 1 && !strings.Contains(updatedPod.Spec.NodeName, napPools[0].Name) {
					t.Errorf("Pods().Get(%q).Spec.NodeName = %q, want substring %q", testPod.Name, updatedPod.Spec.NodeName, napPools[0].Name)
				}

				// Advance virtual time so the async status aggregator flushes updates.
				time.Sleep(ccc.ConditionsFlushInterval)
				gotCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, cccName, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("ComputeClasses().Get(%q) failed: %v", cccName, err)
				}

				wantSuspended := []metav1.Condition{suspendedCondition}
				for _, suspendedIdx := range tc.wantSuspendedPriorityIndices {
					gotSuspended := capacityConditionsOfPriority(gotCCC, suspendedIdx)
					if diff := cmp.Diff(wantSuspended, gotSuspended); diff != "" {
						t.Errorf("capacityConditionsOfPriority(%q, %d) diff (-want +got):\n%s", cccName, suspendedIdx, diff)
					}
				}
				if gotActiveCap := capacityConditionsOfPriority(gotCCC, tc.wantProvisioningPriorityIdx); len(gotActiveCap) != 0 {
					t.Errorf("capacityConditionsOfPriority(%q, %d) = %v, want empty", cccName, tc.wantProvisioningPriorityIdx, gotActiveCap)
				}
				ccc.AssertPriorityCondition(t, gotCCC, tc.wantProvisioningPriorityIdx, "NodeProvisioningInProgress", "PodPending")
			})
		})
	}
}

// TestFlexAdvisorSpotUptime_UpdateComputeClass verifies that updating
// priorityDefaults.minEstimatedSpotUptimeMinutes on an existing ComputeClass
// refreshes the Flex Advisor cache and recovers priority 0 from
// ProvisioningSuspended once matching Spot capacity exists.
func TestFlexAdvisorSpotUptime_UpdateComputeClass(t *testing.T) {
	const cccName = "spot-uptime-update-ccc"
	const podName = "spot-uptime-update-pod"

	suspendedCondition := ccc.NewConditionBuilder("ProvisioningSuspended").
		WithReason("CapacityConstrained").
		WithMessage("No matching configuration is available (0/1 available) due to active capacity cooldowns across requested zones.").
		Build()

	cccObj := ccc.NewComputeClassBuilder(cccName).
		WithNodePoolAutoCreation(true).
		WithPriorityDefaults(&v1.PriorityDefaults{
			MinEstimatedSpotUptimeMinutes: ptr.To(60),
		}).
		WithPriorities(v1.Priority{
			MachineType: ptr.To("c3-standard-4"),
			Spot:        ptr.To(true),
		}).
		Build()

	testConfig := integration.NewTestConfig().
		WithCccCrds(cccObj).
		WithClusterOverrides(
			integration.WithClusterAutoProvisioningEnabled(),
			integration.WithAutoprovisioningLocations(ZoneB),
		).
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithFlexAdvisorEnabled(),
			integration.WithEnhancedCrdStatusReportingEnabled(),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		// Only 10m Spot queries receive fake.DefaultZonalCapacity; 60m and
		// any other uptime get 0 capacity.
		infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(
			fake.NewGuidance("c3-standard-4").
				WithProvisioningMode(instanceavailability.Spot).
				WithMinEstimatedSpotUptime(10),
			fake.NewGuidance("c3-standard-4").WithCapacity(0),
		)

		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, cccName)

		testPod := test.BuildTestPod(podName, 3000, 12000, test.MarkUnschedulable(), pod.WithCCC(cccName), withSpotToleration())
		infra.Fakes.K8s.AddPod(testPod)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		if gotPools := summarize(infra.Fakes.GkeService.GetAutoprovisionedNodePools()); len(gotPools) != 0 {
			t.Fatalf("GetAutoprovisionedNodePools() before update = %v, want empty", gotPools)
		}

		// Advance virtual time so the async status aggregator flushes updates.
		time.Sleep(ccc.ConditionsFlushInterval)
		gotCCC, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, cccName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("ComputeClasses().Get(%q) failed: %v", cccName, err)
		}
		if diff := cmp.Diff([]metav1.Condition{suspendedCondition}, capacityConditionsOfPriority(gotCCC, 0)); diff != "" {
			t.Fatalf("capacityConditionsOfPriority(%q, 0) before update diff (-want +got):\n%s", cccName, diff)
		}

		updatedCCC := gotCCC.DeepCopy()
		updatedCCC.Spec.PriorityDefaults.MinEstimatedSpotUptimeMinutes = ptr.To(10)
		integration.UpdateComputeClass(ctx, t, infra, updatedCCC)

		// Advance past the 20s slow Flex Advisor refresh interval so the
		// background worker fetches guidance for the updated 10m filter.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 21*time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		wantNAPPools := []napPoolSummary{{MachineType: "c3-standard-4", Spot: true}}
		napPools := infra.Fakes.GkeService.GetAutoprovisionedNodePools()
		if diff := cmp.Diff(wantNAPPools, summarize(napPools)); diff != "" {
			t.Errorf("GetAutoprovisionedNodePools() after update diff (-want +got):\n%s", diff)
		}

		updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods(testPod.Namespace).Get(ctx, testPod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Pods().Get(%q) failed: %v", testPod.Name, err)
		}
		if len(napPools) == 1 && !strings.Contains(updatedPod.Spec.NodeName, napPools[0].Name) {
			t.Errorf("Pods().Get(%q).Spec.NodeName = %q, want substring %q", testPod.Name, updatedPod.Spec.NodeName, napPools[0].Name)
		}

		// Advance virtual time so the async status aggregator flushes updates.
		time.Sleep(ccc.ConditionsFlushInterval)
		gotCCC, err = infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, cccName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("ComputeClasses().Get(%q) after update failed: %v", cccName, err)
		}
		if gotCap := capacityConditionsOfPriority(gotCCC, 0); len(gotCap) != 0 {
			t.Errorf("capacityConditionsOfPriority(%q, 0) after update = %v, want empty", cccName, gotCap)
		}
		ccc.AssertPriorityCondition(t, gotCCC, 0, "NodeProvisioningInProgress", "PodPending")
	})
}

// TestFlexAdvisorSpotUptime_NodePools verifies that nodepools priorities apply
// priorityDefaults.minEstimatedSpotUptimeMinutes and the default Spot uptime
// experiment to Spot node pools, leave On-Demand node pools unfiltered, and
// share the ComputeClass Spot uptime when merged with a same-shape Spot
// machine priority.
func TestFlexAdvisorSpotUptime_NodePools(t *testing.T) {
	const cccName = "spot-uptime-nodepools-ccc"
	const spotPoolName = "spot-c3-pool"
	const onDemandPoolName = "ondemand-n2-pool"
	const podName = "nodepools-spot-uptime-pod"

	defaultPriorities := []v1.Priority{
		{Nodepools: []string{spotPoolName}},
		{Nodepools: []string{onDemandPoolName}},
	}

	for _, tc := range []struct {
		name              string
		explicitMinutes   *int
		stringFlags       map[string]string
		priorities        []v1.Priority
		guidances         []fake.CapacityGuidance
		wantNAPPools      []napPoolSummary
		wantNodeSubstring string
	}{
		{
			name:            "spot_nodepool_applies_explicit_60m",
			explicitMinutes: ptr.To(60),
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60),
				fake.NewGuidance("c3-standard-4").WithCapacity(0),
			},
			wantNodeSubstring: spotPoolName,
		},
		{
			name:            "spot_nodepool_exhausted_at_60m_falls_back_to_unfiltered_on_demand_nodepool",
			explicitMinutes: ptr.To(60),
			guidances: []fake.CapacityGuidance{
				// Unmatched Spot uptimes default to fake.DefaultZonalCapacity,
				// so the Spot node pool query must filter at 60m.
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60).
					WithCapacity(0),
				// On-Demand node pool stays unfiltered (0) despite
				// priorityDefaults.minEstimatedSpotUptimeMinutes: 60.
				fake.NewGuidance("n2-standard-4").
					WithProvisioningMode(instanceavailability.Standard).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("n2-standard-4").WithCapacity(0),
			},
			wantNodeSubstring: onDemandPoolName,
		},
		{
			name: "spot_nodepool_applies_default_flag_and_on_demand_nodepool_stays_unset",
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
			},
			guidances: []fake.CapacityGuidance{
				// Spot node pool without explicit ComputeClass uptime uses the
				// 10m default when FlexAdvisorDefaultSpotUptime is enabled;
				// unmatched uptimes default to fake.DefaultZonalCapacity.
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(10).
					WithCapacity(0),
				// On-Demand node pool stays unfiltered (0).
				fake.NewGuidance("n2-standard-4").
					WithProvisioningMode(instanceavailability.Standard).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("n2-standard-4").WithCapacity(0),
			},
			wantNodeSubstring: onDemandPoolName,
		},
		{
			name: "spot_nodepool_with_default_flag_off_scales_unfiltered_spot",
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("c3-standard-4").WithCapacity(0),
			},
			wantNodeSubstring: spotPoolName,
		},
		{
			name:            "spot_nodepool_and_same_shape_spot_priority_share_60m",
			explicitMinutes: ptr.To(60),
			priorities: []v1.Priority{
				{Nodepools: []string{spotPoolName}},
				{
					MachineType: ptr.To("c3-standard-4"),
					Spot:        ptr.To(true),
				},
				{
					MachineType: ptr.To("e2-standard-4"),
					Spot:        ptr.To(false),
				},
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60).
					WithCapacity(0),
				fake.NewGuidance("e2-standard-4").
					WithProvisioningMode(instanceavailability.Standard).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("e2-standard-4").WithCapacity(0),
			},
			wantNAPPools:      []napPoolSummary{{MachineType: "e2-standard-4", Spot: false}},
			wantNodeSubstring: "nap-e2-standard-4",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			priorities := defaultPriorities
			if len(tc.priorities) > 0 {
				priorities = tc.priorities
			}
			cccBuilder := ccc.NewComputeClassBuilder(cccName).
				WithNodePoolAutoCreation(true).
				WithPriorities(priorities...)
			if tc.explicitMinutes != nil {
				cccBuilder.WithPriorityDefaults(&v1.PriorityDefaults{
					MinEstimatedSpotUptimeMinutes: tc.explicitMinutes,
				})
			}
			cccObj := cccBuilder.Build()

			nodePools := []*container.NodePool{
				integration.EmptyNodePool(spotPoolName).
					WithLocations(ZoneB).
					WithMachineType("c3-standard-4").
					WithSpot().
					WithCCCLabel(cccName).
					Build(),
				integration.EmptyNodePool(onDemandPoolName).
					WithLocations(ZoneB).
					WithMachineType("n2-standard-4").
					WithCCCLabel(cccName).
					Build(),
			}

			testConfig := integration.NewTestConfig().
				WithNodePools(nodePools...).
				WithCccCrds(cccObj).
				WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithAutoprovisioningLocations(ZoneB),
				).
				WithOverrides(
					integration.WithAutoProvisioningEnabled(),
					integration.WithFlexAdvisorEnabled(),
				)
			if tc.stringFlags != nil {
				testConfig = testConfig.WithExperimentOverrides(nil, tc.stringFlags)
			}

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(tc.guidances...)

				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, cccName)

				testPod := test.BuildTestPod(podName, 3000, 12000, test.MarkUnschedulable(), pod.WithCCC(cccName), withSpotToleration())
				infra.Fakes.K8s.AddPod(testPod)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods(testPod.Namespace).Get(ctx, testPod.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Pods().Get(%q) failed: %v", testPod.Name, err)
				}

				gotNAPPools := summarize(infra.Fakes.GkeService.GetAutoprovisionedNodePools())
				if diff := cmp.Diff(tc.wantNAPPools, gotNAPPools); diff != "" {
					t.Errorf("GetAutoprovisionedNodePools() diff (-want +got):\n%s", diff)
				}
				if !strings.Contains(updatedPod.Spec.NodeName, tc.wantNodeSubstring) {
					t.Errorf("Pods().Get(%q).Spec.NodeName = %q, want substring %q", testPod.Name, updatedPod.Spec.NodeName, tc.wantNodeSubstring)
				}
			})
		})
	}
}

// TestFlexAdvisorSpotUptime_Experiments verifies the interaction between the
// Spot uptime rollout experiments across Spot priorities:
//   - FlexAdvisorSpotUptime (default on; fleet-wide kill switch via
//     FlexAdvisorSpotUptime::MinCAVersion, per-cluster/project override via
//     FlexAdvisorSpotUptime::Enabled): when disabled by either flag, no Spot
//     uptime filter is sent regardless of
//     priorityDefaults.minEstimatedSpotUptimeMinutes or
//     FlexAdvisorDefaultSpotUptime.
//   - FlexAdvisorDefaultSpotUptime (default off; fleet-wide rollout via
//     FlexAdvisorDefaultSpotUptime::MinCAVersion, per-cluster/project override
//     via FlexAdvisorDefaultSpotUptime::Enabled, duration via
//     FlexAdvisorDefaultSpotUptime::Minutes with fallback 10): when both
//     experiments are enabled, Spot priorities without an explicit ComputeClass
//     value use the configured default Spot uptime in minutes (fallback 10m),
//     while explicit values (e.g. 1m or 60m) take precedence.
func TestFlexAdvisorSpotUptime_Experiments(t *testing.T) {
	const cccName = "spot-flags-ccc"

	// Allow only unfiltered Spot queries (0) on c3-standard-4 (defaulting to
	// fake.DefaultZonalCapacity); any non-zero Spot uptime gets 0 capacity.
	unfilteredSpotOnlyGuidances := []fake.CapacityGuidance{
		fake.NewGuidance("c3-standard-4").
			WithProvisioningMode(instanceavailability.Spot).
			WithMinEstimatedSpotUptime(0),
		fake.NewGuidance("c3-standard-4").WithCapacity(0),
	}

	for _, tc := range []struct {
		name            string
		explicitMinutes *int
		boolFlags       map[string]bool
		stringFlags     map[string]string
		guidances       []fake.CapacityGuidance
		wantNAPPool     napPoolSummary
	}{
		{
			name:        "unset_spot_default_off_scales_unfiltered_spot",
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name: "unset_spot_default_on_falls_back_to_on_demand",
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
			},
			guidances: []fake.CapacityGuidance{
				// Only 10m Spot capacity is exhausted; any other Spot uptime
				// (0, 1m, 60m) falls through to fake.DefaultZonalCapacity.
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(10).
					WithCapacity(0),
				fake.NewGuidance("e2-standard-4").
					WithProvisioningMode(instanceavailability.Standard).
					WithMinEstimatedSpotUptime(0),
				fake.NewGuidance("e2-standard-4").WithCapacity(0),
			},
			wantNAPPool: napPoolSummary{MachineType: "e2-standard-4", Spot: false},
		},
		{
			name: "default_spot_uptime_minutes_flag_60_overrides_10m_fallback",
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
				experiments.FlexAdvisorDefaultSpotUptimeMinutesFlag:      "60",
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(60),
				fake.NewGuidance("c3-standard-4").WithCapacity(0),
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name: "default_spot_uptime_enabled_false_disables_10m_default",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorDefaultSpotUptimeEnabledFlag: false,
			},
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name:            "explicit_1m_overrides_10m_default",
			explicitMinutes: ptr.To(1),
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("c3-standard-4").
					WithProvisioningMode(instanceavailability.Spot).
					WithMinEstimatedSpotUptime(1),
				fake.NewGuidance("c3-standard-4").WithCapacity(0),
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name:            "spot_uptime_min_ca_version_kill_switch_ignores_explicit_60m",
			explicitMinutes: ptr.To(60),
			stringFlags: map[string]string{
				experiments.FlexAdvisorSpotUptimeMinCAVersionFlag: "999.999.999",
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name:            "spot_uptime_enabled_false_ignores_explicit_60m",
			explicitMinutes: ptr.To(60),
			boolFlags: map[string]bool{
				experiments.FlexAdvisorSpotUptimeEnabledFlag: false,
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
		{
			name: "spot_uptime_enabled_false_overrides_10m_default",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorSpotUptimeEnabledFlag: false,
			},
			stringFlags: map[string]string{
				experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
			},
			wantNAPPool: napPoolSummary{MachineType: "c3-standard-4", Spot: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cccBuilder := ccc.NewComputeClassBuilder(cccName).
				WithNodePoolAutoCreation(true).
				WithPriorities(
					v1.Priority{
						MachineType: ptr.To("c3-standard-4"),
						Spot:        ptr.To(true),
					},
					v1.Priority{
						MachineType: ptr.To("e2-standard-4"),
						Spot:        ptr.To(false),
					},
				)
			if tc.explicitMinutes != nil {
				cccBuilder.WithPriorityDefaults(&v1.PriorityDefaults{
					MinEstimatedSpotUptimeMinutes: tc.explicitMinutes,
				})
			}
			cccObj := cccBuilder.Build()

			testConfig := integration.NewTestConfig().
				WithCccCrds(cccObj).
				WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithAutoprovisioningLocations(ZoneB),
				).
				WithOverrides(
					integration.WithAutoProvisioningEnabled(),
					integration.WithFlexAdvisorEnabled(),
				)
			if tc.boolFlags != nil || tc.stringFlags != nil {
				testConfig = testConfig.WithExperimentOverrides(tc.boolFlags, tc.stringFlags)
			}

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				guidances := unfilteredSpotOnlyGuidances
				if len(tc.guidances) > 0 {
					guidances = tc.guidances
				}
				infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(guidances...)

				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, cccName)

				testPod := test.BuildTestPod("flag-test-pod", 3000, 12000, test.MarkUnschedulable(), pod.WithCCC(cccName), withSpotToleration())
				infra.Fakes.K8s.AddPod(testPod)

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				napPools := infra.Fakes.GkeService.GetAutoprovisionedNodePools()
				if diff := cmp.Diff([]napPoolSummary{tc.wantNAPPool}, summarize(napPools)); diff != "" {
					t.Errorf("GetAutoprovisionedNodePools() diff (-want +got):\n%s", diff)
				}

				updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods(testPod.Namespace).Get(ctx, testPod.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Pods().Get(%q) failed: %v", testPod.Name, err)
				}
				if len(napPools) == 1 && !strings.Contains(updatedPod.Spec.NodeName, napPools[0].Name) {
					t.Errorf("Pods().Get(%q).Spec.NodeName = %q, want substring %q", testPod.Name, updatedPod.Spec.NodeName, napPools[0].Name)
				}
			})
		})
	}
}

type napPoolSummary struct {
	MachineType string
	Spot        bool
}

func summarize(pools []*container.NodePool) []napPoolSummary {
	var summaries []napPoolSummary
	for _, pool := range pools {
		summaries = append(summaries, napPoolSummary{
			MachineType: pool.Config.MachineType,
			Spot:        pool.Config.Spot,
		})
	}
	return summaries
}
