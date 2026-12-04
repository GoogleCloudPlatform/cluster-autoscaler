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
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	compute "google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestFleetEfficiency_AllocationStrategyMetrics verifies that the nodes_with_allocation_strategy
// and scaleups_with_allocation_strategy metrics are correctly recorded with appropriate labels
// across various allocation strategy, source, and fallback scenarios in an end-to-end CA loop.
func TestFleetEfficiency_AllocationStrategyMetrics(t *testing.T) {

	testCases := map[string]struct {
		strategy                  *v1.AllocationStrategy
		strategyDefaults          *v1.AllocationStrategyDefaults
		customPriorities          []v1.Priority
		whenUnsatisfiable         string
		podFamily                 *string
		noCccCrd                  bool
		podComputeClass           string
		podWithoutCCC             bool
		autopilotEnabled          bool
		clusterDefaultStrategy    internalopts.ClusterDefaultAllocationStrategy
		isFlexStart               bool
		podCount                  int
		podCpuRequest             int64
		podCustomizer             func(*apiv1.Pod)
		nodePools                 []*gke_api_beta.NodePool
		guidances                 []fake.CapacityGuidance
		reservations              []*compute.Reservation
		expectedRequestedStrategy string
		expectedFallbackReason    metrics.AllocationStrategyFallbackReason
		expectedMachineType       string
		expectedSource            metrics.AllocationStrategySource
		expectedCount             float64
	}{
		"No fallback: Fleet Efficiency": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-8",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"No fallback: Fleet Efficiency - Multi Node Scale Up": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.9),
				fake.NewGuidance("e2-standard-8").WithScore(0.2),
			},
			podCount:                  2,
			podCpuRequest:             3000,
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             2,
		},
		"No fallback: Lowest Cost strategy": {
			strategy: new(v1.AllocationStrategyLowestCost),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "lowest-cost",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"No fallback: Default Cluster Strategy (Fleet Efficiency)": {
			clusterDefaultStrategy: internalopts.ClusterDefaultAllocationStrategyFleetEfficiency,
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-8",
			expectedSource:            metrics.AllocationStrategySourceCluster,
			expectedCount:             1,
		},
		"No fallback: Default Cluster Strategy (Lowest Cost)": {
			clusterDefaultStrategy: internalopts.ClusterDefaultAllocationStrategyLowestCost,
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "lowest-cost",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCluster,
			expectedCount:             1,
		},
		"No fallback: Custom Compute Class with PodFamily": {
			podFamily: new("general-purpose"),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-8",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"No fallback: Custom Compute Class with PodFamily and omitted sibling in same priorityScore": {
			customPriorities: []v1.Priority{
				{
					PodFamily:     new("general-purpose"),
					PriorityScore: new(100),
				},
				{
					Nodepools:     []string{"pool-low-preference"},
					PriorityScore: new(100),
				},
			},
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "lowest-cost",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCluster,
			expectedCount:             1,
		},
		"No fallback: Custom Compute Class ScaleUpAnyway with AllocationStrategyDefaults": {
			whenUnsatisfiable: "ScaleUpAnyway",
			strategyDefaults: &v1.AllocationStrategyDefaults{
				OnDemand: new(v1.AllocationStrategyFleetEfficiency),
			},
			customPriorities: []v1.Priority{
				{
					MachineFamily: new("e2"),
					NodeLabels:    map[string]string{"unmatched-label": "true"},
					PriorityScore: new(100),
				},
			},
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-8",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: Custom Compute Class ScaleUpAnyway with AllocationStrategyDefaults and missing score": {
			whenUnsatisfiable: "ScaleUpAnyway",
			strategyDefaults: &v1.AllocationStrategyDefaults{
				OnDemand: new(v1.AllocationStrategyFleetEfficiency),
			},
			customPriorities: []v1.Priority{
				{
					MachineFamily: new("n2"),
					PriorityScore: new(100),
				},
			},
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("n2-standard-4").WithScore(0.2),
				fake.NewGuidance("n2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    metrics.AllocationStrategyFallbackMissingScore,
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"No fallback: Predefined Compute Class (Balanced on Autopilot)": {
			noCccCrd:         true,
			podComputeClass:  "Balanced",
			autopilotEnabled: true,
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("n2-standard-4").WithScore(0.2),
				fake.NewGuidance("n2d-standard-4").WithScore(0.2),
				fake.NewGuidance("n2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "n2-standard-8",
			expectedSource:            metrics.AllocationStrategySourcePredefinedComputeClass,
			expectedCount:             1,
		},
		"No fallback: Autopilot Workload (Default x86 on Autopilot)": {
			noCccCrd:         true,
			podWithoutCCC:    true,
			autopilotEnabled: true,
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "",
			expectedMachineType:       "e2-standard-8",
			expectedSource:            metrics.AllocationStrategySourceAutopilotWorkload,
			expectedCount:             1,
		},
		"Fallback: Missing Score": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithOmit(true),
				fake.NewGuidance("e2-standard-8").WithOmit(true),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "missing_score",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: Tie Break": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.5),
				fake.NewGuidance("e2-standard-8").WithScore(0.5),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "tie_break",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: Reservation Present": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			reservations: []*compute.Reservation{
				reservations.NewAnyV1("", ZoneB, reservations.WithMachine("e2-standard-4"), reservations.WithAvailableCount(1)),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "reservation_present",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: FA Error": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(2.0),
				fake.NewGuidance("e2-standard-8").WithScore(2.0),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "error",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: FA Not Supported": {
			strategy:    new(v1.AllocationStrategyFleetEfficiency),
			isFlexStart: true,
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithOptions(integration.WithFlexStartNodePool).WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithOptions(integration.WithFlexStartNodePool).WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "flex_advisor_not_supported",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
		"Fallback: Unsupported (Zonal Pod)": {
			strategy: new(v1.AllocationStrategyFleetEfficiency),
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithScore(0.2),
				fake.NewGuidance("e2-standard-8").WithScore(0.9),
			},
			podCustomizer: func(p *apiv1.Pod) {
				pod.WithNodeSelectorEntry("topology.kubernetes.io/zone", "us-central1-b")(p)
			},
			expectedRequestedStrategy: "fleet-efficiency",
			expectedFallbackReason:    "unsupported",
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedCount:             1,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			metrics.ResetAllForTest()

			nodepoolNames := make([]string, 0, len(tc.nodePools))
			for _, np := range tc.nodePools {
				nodepoolNames = append(nodepoolNames, np.Name)
			}

			priorities := tc.customPriorities
			if len(priorities) == 0 {
				priority := v1.Priority{
					Nodepools:          nodepoolNames,
					PriorityScore:      new(100),
					AllocationStrategy: tc.strategy,
				}
				if tc.podFamily != nil {
					priority.Nodepools = nil
					priority.PodFamily = tc.podFamily
				}
				priorities = []v1.Priority{priority}
			}

			cccBuilder := ccc.NewComputeClassBuilder("test-ccc").
				WithPriorities(priorities...)
			if tc.whenUnsatisfiable != "" {
				cccBuilder = cccBuilder.WithWhenUnsatisfiable(tc.whenUnsatisfiable)
			}
			if tc.strategyDefaults != nil {
				cccBuilder = cccBuilder.WithAllocationStrategyDefaults(tc.strategyDefaults)
			} else if tc.strategy != nil {
				cccBuilder = cccBuilder.WithAllocationStrategyDefaults(&v1.AllocationStrategyDefaults{
					OnDemand:  tc.strategy,
					FlexStart: tc.strategy,
					Spot:      tc.strategy,
				})
			}
			cccCrd := cccBuilder.Build()

			overrides := []integration.Option[*internalopts.AutoscalingOptions]{
				integration.WithMaxMemoryTotal(140 * 1024 * 1024 * 1024),
				integration.WithFlexAdvisorEnabled(),
			}
			if tc.autopilotEnabled {
				overrides = append(overrides,
					integration.WithAutoProvisioningEnabled(),
					func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
						o.AutopilotEnabled = true
						o.NapDefaultMachineTypeFamily = "e2"
						o.EkAutoprovisioning = "EK_AUTOPROVISIONING_DISABLED"
						return o
					},
				)
			}
			if tc.clusterDefaultStrategy != "" {
				overrides = append(overrides, func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
					o.ClusterDefaultAllocationStrategy = tc.clusterDefaultStrategy
					return o
				})
			}

			// Explicitly set experiment overrides: FlexStartNonQueued enabled, FlexAdvisorTPU disabled
			boolFlags := map[string]bool{
				experiments.FlexAdvisorTPUEnabledFlag:            false,
				experiments.PayPerPodFleetEfficiencyEnabledFlag:  true,
				experiments.DefaultAllocationStrategyEnabledFlag: true,
			}
			stringFlags := map[string]string{
				experiments.FlexStartNonQueuedEnabledFlag:             "0.0.0",
				experiments.PayPerPodFleetEfficiencyMinCAVersionFlag:  "0.0.0",
				experiments.DefaultAllocationStrategyMinCAVersionFlag: "0.0.0",
			}

			testConfig := integration.NewTestConfig().
				WithNodePools(tc.nodePools...).
				WithReservationsForDefaultProject(tc.reservations).
				WithOverrides(overrides...).
				WithExperimentOverrides(boolFlags, stringFlags)
			if tc.autopilotEnabled || tc.podFamily != nil || len(tc.customPriorities) > 0 {
				testConfig = testConfig.WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithAutoprovisioningLocations(ZoneB),
				)
			}
			if !tc.noCccCrd {
				testConfig = testConfig.WithCccCrds(cccCrd)
			}

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				infra := integration.SetupInfrastructure(ctx, t)

				if len(tc.guidances) > 0 {
					infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(tc.guidances...)
				}

				autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
				assert.NoError(t, err)
				defer integration_synctest.TearDown(cancel)

				if tc.podWithoutCCC {
					PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, "")
				} else if tc.podComputeClass != "" {
					PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, tc.podComputeClass)
				} else {
					PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, "test-ccc")
				}
				metrics.ResetAllForTest()

				podCount := tc.podCount
				if podCount == 0 {
					podCount = 1
				}
				cpuReq := int64(3000)
				if tc.podCpuRequest > 0 {
					cpuReq = tc.podCpuRequest
				}

				for i := 0; i < podCount; i++ {
					podName := fmt.Sprintf("fe-metric-pod-%d", i)
					var testPod *apiv1.Pod
					if tc.podWithoutCCC {
						testPod = tu.BuildTestPod(podName, cpuReq, 12000, tu.MarkUnschedulable())
					} else if tc.podComputeClass != "" {
						testPod = tu.BuildTestPod(podName, cpuReq, 12000, pod.WithCCC(tc.podComputeClass), tu.MarkUnschedulable())
					} else {
						testPod = tu.BuildTestPod(podName, cpuReq, 12000, pod.WithCCC("test-ccc"), tu.MarkUnschedulable())
					}
					if tc.isFlexStart {
						pod.WithFlexStart()(testPod)
					}
					if tc.podCustomizer != nil {
						tc.podCustomizer(testPod)
					}
					infra.Fakes.K8s.AddPod(testPod)
				}

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				for i := 0; i < podCount; i++ {
					podName := fmt.Sprintf("fe-metric-pod-%d", i)
					updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, podName, metav1.GetOptions{})
					assert.NoError(t, err)
					assert.NotEmpty(t, updatedPod.Spec.NodeName, "Expected pod %s to be scheduled on a node", podName)
				}

				count, err := metrics.GetNodesWithAllocationStrategyCountForTest(tc.expectedRequestedStrategy, tc.expectedFallbackReason, tc.expectedMachineType)
				assert.NoError(t, err)
				assert.Equal(t, tc.expectedCount, count, "Expected nodes_with_allocation_strategy count to match for strategy=%s, reason=%s, machineType=%s", tc.expectedRequestedStrategy, tc.expectedFallbackReason, tc.expectedMachineType)

				scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest(tc.expectedRequestedStrategy, tc.expectedFallbackReason, tc.expectedSource)
				assert.NoError(t, err)
				assert.Equal(t, float64(1), scaleupCount, "Expected scaleups_with_allocation_strategy count to match for strategy=%s, reason=%s, source=%s", tc.expectedRequestedStrategy, tc.expectedFallbackReason, tc.expectedSource)
			})
		})
	}
}

// TestFleetEfficiency_AllocationStrategyMetrics_ExperimentDisabled verifies that no nodes_with_allocation_strategy
// or scaleups_with_allocation_strategy metric is recorded when the fleet efficiency filter is disabled via experiment flag.
func TestFleetEfficiency_AllocationStrategyMetrics_ExperimentDisabled(t *testing.T) {
	metrics.ResetAllForTest()

	cccCrd := ccc.NewComputeClassBuilder("test-ccc").
		WithAllocationStrategyDefaults(&v1.AllocationStrategyDefaults{
			OnDemand:  new(v1.AllocationStrategyFleetEfficiency),
			FlexStart: new(v1.AllocationStrategyFleetEfficiency),
			Spot:      new(v1.AllocationStrategyFleetEfficiency),
		}).
		WithPriorities(
			v1.Priority{
				Nodepools:          []string{"pool-low-preference", "pool-high-preference"},
				PriorityScore:      new(100),
				AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
			},
		).
		Build()

	nodePools := []*gke_api_beta.NodePool{
		integration.EmptyNodePool("pool-low-preference").WithMachineType("e2-standard-4").WithCCCLabel("test-ccc").Build(),
		integration.EmptyNodePool("pool-high-preference").WithMachineType("e2-standard-8").WithCCCLabel("test-ccc").Build(),
	}

	overrides := []integration.Option[*internalopts.AutoscalingOptions]{
		integration.WithMaxMemoryTotal(140 * 1024 * 1024 * 1024),
		integration.WithFlexAdvisorEnabled(),
	}

	// Explicitly disable FleetEfficiencyStrategy::Enabled flag
	boolFlags := map[string]bool{
		experiments.FleetEfficiencyStrategyEnabledFlag: false,
	}
	stringFlags := map[string]string{}

	testConfig := integration.NewTestConfig().
		WithNodePools(nodePools...).
		WithCccCrds(cccCrd).
		WithOverrides(overrides...).
		WithExperimentOverrides(boolFlags, stringFlags)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)

		guidances := []fake.CapacityGuidance{
			fake.NewGuidance("e2-standard-4").WithScore(0.2),
			fake.NewGuidance("e2-standard-8").WithScore(0.9),
		}
		infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(guidances...)

		autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
		assert.NoError(t, err)
		defer integration_synctest.TearDown(cancel)

		testPod := tu.BuildTestPod("fe-metric-pod-disabled", 3000, 12000, pod.WithCCC("test-ccc"), tu.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(testPod)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, "fe-metric-pod-disabled", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.NotEmpty(t, updatedPod.Spec.NodeName, "Expected pod to be scheduled on a node")

		reasons := []metrics.AllocationStrategyFallbackReason{
			"",
			"missing_score",
			"tie_break",
			"reservation_present",
			"error",
			"flex_advisor_not_supported",
			"unsupported",
		}
		sources := []metrics.AllocationStrategySource{
			metrics.AllocationStrategySourceCluster,
			metrics.AllocationStrategySourceCustomComputeClass,
			metrics.AllocationStrategySourcePredefinedComputeClass,
			metrics.AllocationStrategySourceAutopilotWorkload,
		}
		for _, reason := range reasons {
			count, err := metrics.GetNodesWithAllocationStrategyCountForTest("fleet-efficiency", reason, "e2-standard-4")
			assert.NoError(t, err)
			assert.Equal(t, float64(0), count, "Metric should not be recorded when FleetEfficiencyStrategy experiment is disabled (reason=%s)", reason)
			count8, err := metrics.GetNodesWithAllocationStrategyCountForTest("fleet-efficiency", reason, "e2-standard-8")
			assert.NoError(t, err)
			assert.Equal(t, float64(0), count8, "Metric should not be recorded when FleetEfficiencyStrategy experiment is disabled (reason=%s)", reason)
			for _, source := range sources {
				scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest("fleet-efficiency", reason, source)
				assert.NoError(t, err)
				assert.Equal(t, float64(0), scaleupCount, "scaleups_with_allocation_strategy should not be recorded when FleetEfficiencyStrategy experiment is disabled (reason=%s, source=%s)", reason, source)
			}
		}
	})
}

func totalScoreGapSamples(getter func(metrics.FleetEfficiencyNodeGroupType, metrics.FleetEfficiencyProvisioningMode) (uint64, float64, error)) (uint64, error) {
	var total uint64
	nodeGroupTypes := []metrics.FleetEfficiencyNodeGroupType{
		metrics.FleetEfficiencyNodeGroupTypeExisting,
		metrics.FleetEfficiencyNodeGroupTypeNew,
	}
	provisioningModes := []metrics.FleetEfficiencyProvisioningMode{
		metrics.FleetEfficiencyProvisioningModeOnDemand,
		metrics.FleetEfficiencyProvisioningModeSpot,
		metrics.FleetEfficiencyProvisioningModeFlexStart,
		metrics.FleetEfficiencyProvisioningModeUnknown,
	}
	for _, ngType := range nodeGroupTypes {
		for _, mode := range provisioningModes {
			count, _, err := getter(ngType, mode)
			if err != nil {
				return 0, err
			}
			total += count
		}
	}
	return total, nil
}

// TestFleetEfficiency_ScoreGapMetrics verifies that fleet_efficiency_existing_node_group_score_gaps
// and fleet_efficiency_selected_score_gaps record raw GCE score gaps end-to-end across direct selection,
// ExistingNodeGroupScoreBonus, ScoreTolerance tie-break fallback, and existing-only scale-ups.
func TestFleetEfficiency_ScoreGapMetrics(t *testing.T) {
	type wantGap struct {
		ngType metrics.FleetEfficiencyNodeGroupType
		value  float64
	}

	tests := []struct {
		name              string
		nodePools         []*gke_api_beta.NodePool
		priorities        []v1.Priority
		autoCreation      bool
		guidances         []fake.CapacityGuidance
		stringFlags       map[string]string
		wantNodeSubstring string
		wantExistingGap   *wantGap
		wantSelectedGap   wantGap
	}{
		{
			name: "mixed existing and NAP where NAP wins records existing gap and zero selected gap",
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-existing").WithMachineType("n2-standard-4").WithLocations(ZoneA, ZoneB, ZoneC).WithCCCLabel("test-ccc").Build(),
			},
			priorities: []v1.Priority{
				{
					Nodepools:          []string{"pool-existing"},
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
				{
					MachineType:        new("n2-standard-8"),
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
			},
			autoCreation: true,
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("n2-standard-4").WithZone(ZoneA).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneB).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneC).WithScore(0.76),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneA).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneB).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneC).WithScore(0.80),
			},
			wantNodeSubstring: "n2-standard-8",
			wantExistingGap:   &wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeNew, value: 0.04},
			wantSelectedGap:   wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeNew, value: 0},
		},
		{
			name: "existing node group bonus selects existing while histograms record raw GCE score gaps",
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-existing").WithMachineType("n2-standard-4").WithLocations(ZoneA, ZoneB, ZoneC).WithCCCLabel("test-ccc").Build(),
			},
			priorities: []v1.Priority{
				{
					Nodepools:          []string{"pool-existing"},
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
				{
					MachineType:        new("n2-standard-8"),
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
			},
			autoCreation: true,
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("n2-standard-4").WithZone(ZoneA).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneB).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneC).WithScore(0.76),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneA).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneB).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneC).WithScore(0.80),
			},
			stringFlags: map[string]string{
				experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "0.05",
			},
			wantNodeSubstring: "pool-existing",
			wantExistingGap:   &wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, value: 0.04},
			wantSelectedGap:   wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, value: 0.04},
		},
		{
			name: "score tolerance tie-break via lowest-cost fallback picks existing and records both gaps",
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-existing").WithMachineType("n2-standard-4").WithLocations(ZoneA, ZoneB, ZoneC).WithCCCLabel("test-ccc").Build(),
			},
			priorities: []v1.Priority{
				{
					Nodepools:          []string{"pool-existing"},
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
				{
					MachineType:        new("n2-standard-8"),
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
			},
			autoCreation: true,
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("n2-standard-4").WithZone(ZoneA).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneB).WithScore(0.76),
				fake.NewGuidance("n2-standard-4").WithZone(ZoneC).WithScore(0.76),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneA).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneB).WithScore(0.80),
				fake.NewGuidance("n2-standard-8").WithZone(ZoneC).WithScore(0.80),
			},
			stringFlags: map[string]string{
				experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.05",
			},
			wantNodeSubstring: "pool-existing",
			wantExistingGap:   &wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, value: 0.04},
			wantSelectedGap:   wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, value: 0.04},
		},
		{
			name: "all-existing pools observe selected gap only",
			nodePools: []*gke_api_beta.NodePool{
				integration.EmptyNodePool("pool-low").WithMachineType("e2-standard-4").WithLocations(ZoneA, ZoneB, ZoneC).WithCCCLabel("test-ccc").Build(),
				integration.EmptyNodePool("pool-high").WithMachineType("e2-standard-8").WithLocations(ZoneA, ZoneB, ZoneC).WithCCCLabel("test-ccc").Build(),
			},
			priorities: []v1.Priority{
				{
					Nodepools:          []string{"pool-low", "pool-high"},
					PriorityScore:      new(100),
					AllocationStrategy: new(v1.AllocationStrategyFleetEfficiency),
				},
			},
			guidances: []fake.CapacityGuidance{
				fake.NewGuidance("e2-standard-4").WithZone(ZoneA).WithScore(0.20),
				fake.NewGuidance("e2-standard-4").WithZone(ZoneB).WithScore(0.20),
				fake.NewGuidance("e2-standard-4").WithZone(ZoneC).WithScore(0.20),
				fake.NewGuidance("e2-standard-8").WithZone(ZoneA).WithScore(0.90),
				fake.NewGuidance("e2-standard-8").WithZone(ZoneB).WithScore(0.90),
				fake.NewGuidance("e2-standard-8").WithZone(ZoneC).WithScore(0.90),
			},
			wantNodeSubstring: "pool-high",
			wantSelectedGap:   wantGap{ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, value: 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cccCrd := ccc.NewComputeClassBuilder("test-ccc").
				WithNodePoolAutoCreation(tc.autoCreation).
				WithPriorities(tc.priorities...).
				Build()

			overrides := []integration.Option[*internalopts.AutoscalingOptions]{
				integration.WithMaxMemoryTotal(140 * 1024 * 1024 * 1024),
				integration.WithFlexAdvisorEnabled(),
				integration.WithBalanceSimilarNodeGroups(),
			}
			if tc.autoCreation {
				overrides = append(overrides, integration.WithAutoProvisioningEnabled())
			}

			testConfig := integration.NewTestConfig().
				WithNodePools(tc.nodePools...).
				WithCccCrds(cccCrd).
				WithExperimentOverrides(nil, tc.stringFlags).
				WithClusterOverrides(
					integration.WithClusterAutoProvisioningEnabled(),
					integration.WithAutoprovisioningLocations(ZoneA, ZoneB, ZoneC),
				).
				WithOverrides(overrides...)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				infra.Fakes.FlexAdvisorClient.AddCapacityGuidances(tc.guidances...)

				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				PrimeFlexAdvisorCache(ctx, t, autoscaler, infra, "test-ccc")
				metrics.ResetAllForTest()

				infra.Fakes.K8s.AddPod(tu.BuildTestPod("fe-score-gap-pod", 3000, 12000, pod.WithCCC("test-ccc"), tu.MarkUnschedulable()))

				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				infra.Fakes.RunScheduler(ctx, t)

				updatedPod, err := infra.Fakes.KubeClient.CoreV1().Pods("default").Get(ctx, "fe-score-gap-pod", metav1.GetOptions{})
				assert.NoError(t, err)
				assert.Contains(t, updatedPod.Spec.NodeName, tc.wantNodeSubstring)

				existingSamples, err := totalScoreGapSamples(metrics.GetFleetEfficiencyExistingNodeGroupScoreGapForTest)
				assert.NoError(t, err)
				if tc.wantExistingGap != nil {
					assert.Equal(t, uint64(1), existingSamples)
					count, sum, err := metrics.GetFleetEfficiencyExistingNodeGroupScoreGapForTest(tc.wantExistingGap.ngType, metrics.FleetEfficiencyProvisioningModeOnDemand)
					assert.NoError(t, err)
					assert.Equal(t, uint64(1), count)
					assert.InDelta(t, tc.wantExistingGap.value, sum, 1e-9)
				} else {
					assert.Equal(t, uint64(0), existingSamples)
				}

				selectedSamples, err := totalScoreGapSamples(metrics.GetFleetEfficiencySelectedScoreGapForTest)
				assert.NoError(t, err)
				assert.Equal(t, uint64(1), selectedSamples)
				count, sum, err := metrics.GetFleetEfficiencySelectedScoreGapForTest(tc.wantSelectedGap.ngType, metrics.FleetEfficiencyProvisioningModeOnDemand)
				assert.NoError(t, err)
				assert.Equal(t, uint64(1), count)
				assert.InDelta(t, tc.wantSelectedGap.value, sum, 1e-9)
			})
		})
	}
}
