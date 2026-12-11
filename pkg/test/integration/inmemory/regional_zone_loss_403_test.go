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

package inmemory

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	"google.golang.org/api/googleapi"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	regionalForbiddenZone = "us-central1-a"
	regionalHealthyZoneB  = "us-central1-b"
	regionalHealthyZoneC  = "us-central1-c"

	scaleUpLoopInterval = 10 * time.Second
	scaleDownDelay      = 30 * time.Second
	scaleDownStep       = 2 * scaleDownDelay
	// Exceeds the 4h defaultMachinesRefreshIntervalMinutes in machinesCacheRefresher.
	authoritativeMachinesCacheRefresh = 4*time.Hour + time.Minute
	// Exceeds the 2m and 4m async retry windows (4x and 8x fake GCE's 30s timeout)
	// before a 4th machines-cache failure would turn synchronous and fail Refresh().
	machinesCacheRetryWindow = 4*time.Minute + time.Second
	// Exceeds the 15m blocklist refresh, 15m disk-type backoff, and 30m max
	// machines-cache forbidden-zone backoff so recovery re-admits zone A everywhere.
	forbiddenZoneRecoveryWindow = 31 * time.Minute
)

var regionalThreeZones = []string{regionalForbiddenZone, regionalHealthyZoneB, regionalHealthyZoneC}

// TestRegionalZoneLoss403TrafficIsolationAndRecovery verifies that losing access to one zone
// in a 3-zone regional cluster with HTTP 403 LOCATION_POLICY_VIOLATED stops GCE calls to that
// zone across subsequent loops and cluster refreshes while healthy zones keep normal traffic,
// and that traffic and balanced 3-zone scaling resume after access is restored.
func TestRegionalZoneLoss403TrafficIsolationAndRecovery(t *testing.T) {
	testConfig := integration.NewTestConfig().
		WithClusterOverrides(integration.WithClusterZones(regionalThreeZones...)).
		WithOverrides(integration.WithBalanceSimilarNodeGroups()).
		WithNodePools(
			integration.DefaultNodePool(
				integration.WithNodePoolName("regional-pool"),
				integration.WithNodePoolMachineType("n1-standard-4"),
				integration.WithNodePoolSize(1),
				integration.WithNodePoolLocations(regionalThreeZones...),
			),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		require.Len(t, infra.Fakes.K8s.Nodes().Items, 3)

		// Lose access to zone A with HTTP 403 LOCATION_POLICY_VIOLATED.
		infra.Fakes.GceService.SetZoneError(regionalForbiddenZone, locationPolicyViolated403Error(regionalForbiddenZone))
		runZoneBlockingLoops(ctx, t, autoscaler)

		// Across subsequent loops and cluster refreshes within the 15m blocklist window,
		// zero GCE calls should go to the forbidden zone while healthy zones keep normal traffic.
		for i := 0; i < 3; i++ {
			infra.Fakes.GceService.ResetCallCounts()
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
			assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "loop %d should send zero GCE calls to forbidden zone", i)
			assert.Greater(t, infra.Fakes.GceService.TotalCallsForZone(regionalHealthyZoneB), 0)
			assert.Greater(t, infra.Fakes.GceService.TotalCallsForZone(regionalHealthyZoneC), 0)
		}

		// Recovery: clear 403 and advance past the 15m blocklist refresh window.
		infra.Fakes.GceService.ClearZoneError(regionalForbiddenZone)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZoneFullRefresh)

		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
		assert.Greater(t, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), 0, "GCE traffic should resume to recovered zone")

		// Verify balanced scaling resumes across all 3 zones including the recovered zone.
		fillAllNodes(infra, 3500)
		for i := 0; i < 6; i++ {
			infra.Fakes.K8s.AddPod(tu.BuildTestPod(fmt.Sprintf("pending-%d", i), 3000, 0, tu.MarkUnschedulable()))
		}
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
		for _, zone := range regionalThreeZones {
			assert.Equal(t, 3, nodesInZone(infra, zone), "zone %s should reach 3 nodes after balanced 3-zone scale-up", zone)
		}
	})
}

// TestRegionalZoneLoss403ScalingBalancedWithTotalLimits verifies that a BALANCED regional
// pool with TotalMinNodeCount/TotalMaxNodeCount continues scaling up pending pods evenly
// across the two healthy zones and scaling down unneeded nodes without loop errors or GCE
// calls to the forbidden zone.
func TestRegionalZoneLoss403ScalingBalancedWithTotalLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra, autoscaler, podNames := setupRegionalPoolWithForbiddenZone(
			ctx, t,
			func(c *integration.TestConfig) {
				c.WithOverrides(integration.WithBalanceSimilarNodeGroups())
			},
			integration.WithNodePoolLocationPolicy(string(gke.LocationPolicyBalanced)),
			integration.WithNodePoolTotalLimits(1, 30),
		)

		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, scaleUpLoopInterval)

		assert.Equal(t, 3, nodesInZone(infra, regionalHealthyZoneB), "BALANCED scale-up should balance healthy zone B")
		assert.Equal(t, 3, nodesInZone(infra, regionalHealthyZoneC), "BALANCED scale-up should balance healthy zone C")
		assert.Equal(t, 1, nodesInZone(infra, regionalForbiddenZone), "forbidden zone must not be scaled")
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "forbidden zone must receive zero GCE calls during scale-up")

		// Remove all pods and verify scale-down works cleanly on healthy zones
		// without sending any GCE calls to the forbidden zone. With MaxScaleDownParallelism(1),
		// 1 loop marks nodes unneeded and 5 subsequent loops delete the 5 unneeded healthy nodes.
		for _, name := range podNames {
			infra.Fakes.K8s.DeletePod("default", name)
		}
		infra.Fakes.GceService.ResetCallCounts()
		for i := 0; i < 6; i++ {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, scaleDownStep)
		}

		healthyNodesAfterScaleDown := nodesInZone(infra, regionalHealthyZoneB) + nodesInZone(infra, regionalHealthyZoneC)
		assert.Equal(t, 1, healthyNodesAfterScaleDown, "healthy zones should scale down unneeded nodes to TotalMinNodeCount")
		assert.Equal(t, 1, nodesInZone(infra, regionalForbiddenZone), "forbidden zone node count should remain untouched")
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "forbidden zone must receive zero GCE calls during scale-down")
	})
}

// TestRegionalZoneLoss403ScalingAnyLocationPolicy verifies that an ANY location policy
// regional pool continues scaling up pending pods and scaling down unneeded nodes on the
// two healthy zones without loop errors or GCE calls to the forbidden zone.
func TestRegionalZoneLoss403ScalingAnyLocationPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra, autoscaler, podNames := setupRegionalPoolWithForbiddenZone(
			ctx, t, nil,
			integration.WithNodePoolLocationPolicy(string(gke.LocationPolicyAny)),
		)

		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, scaleUpLoopInterval)

		healthyNodesAfterScaleUp := nodesInZone(infra, regionalHealthyZoneB) + nodesInZone(infra, regionalHealthyZoneC)
		assert.Equal(t, 6, healthyNodesAfterScaleUp, "healthy zones should scale up to accommodate all 4 pending pods")
		assert.Equal(t, 1, nodesInZone(infra, regionalForbiddenZone), "forbidden zone must not be scaled")
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "forbidden zone must receive zero GCE calls during scale-up")

		// Remove all pods and verify scale-down works cleanly on healthy zones
		// without sending any GCE calls to the forbidden zone. With MaxScaleDownParallelism(1),
		// 1 loop marks nodes unneeded and 4 subsequent loops delete the 4 unneeded healthy nodes.
		for _, name := range podNames {
			infra.Fakes.K8s.DeletePod("default", name)
		}
		infra.Fakes.GceService.ResetCallCounts()
		for i := 0; i < 5; i++ {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, scaleDownStep)
		}

		assert.Equal(t, 1, nodesInZone(infra, regionalHealthyZoneB), "healthy zone B should scale down to per-zone MinNodeCount")
		assert.Equal(t, 1, nodesInZone(infra, regionalHealthyZoneC), "healthy zone C should scale down to per-zone MinNodeCount")
		assert.Equal(t, 1, nodesInZone(infra, regionalForbiddenZone), "forbidden zone node count should remain untouched")
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "forbidden zone must receive zero GCE calls during scale-down")
	})
}

// TestRegionalZoneLoss403NapMachinesCacheAndDiskTypes verifies that with NAP,
// AuthoritativeMachinesCacheEnabled, and EnableUserAnyZoneSelection enabled, a single-zone
// 403 preserves NAP pools in the forbidden zone while cleaning up healthy unneeded pools,
// allows NAP to provision regional pools with requested boot disk types across healthy zones
// with diskTypes.list backoff, survives periodic 4h machines-cache refreshes without failing
// Refresh(), and cleans up the forbidden NAP pool once access is restored.
func TestRegionalZoneLoss403NapMachinesCacheAndDiskTypes(t *testing.T) {
	const (
		forbiddenNapPool = "nap-empty-forbidden"
		healthyNapPool   = "nap-empty-healthy"
	)

	// Span all 3 zones at size 0 so the blocked MIG in zone A must protect the
	// healthy size-0 sibling MIGs in zones B and C from NAP scale-down cleanup.
	emptyForbiddenNapPool := integration.DefaultNodePool(
		integration.WithNodePoolName(forbiddenNapPool),
		integration.WithNodePoolMachineType("n1-standard-4"),
		integration.WithNodePoolSize(0),
		integration.WithNodePoolLocations(regionalThreeZones...),
		integration.WithNodePoolAutoprovisioned(true),
	)

	emptyHealthyNapPool := integration.DefaultNodePool(
		integration.WithNodePoolName(healthyNapPool),
		integration.WithNodePoolMachineType("n1-standard-4"),
		integration.WithNodePoolSize(0),
		integration.WithNodePoolLocations(regionalHealthyZoneB),
		integration.WithNodePoolAutoprovisioned(true),
	)

	testConfig := integration.NewTestConfig().
		WithClusterOverrides(
			integration.WithClusterZones(regionalThreeZones...),
			integration.WithClusterAutoProvisioningEnabled(),
			integration.WithAutoprovisioningLocations(regionalThreeZones...),
		).
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithUserAnyZoneSelection(true),
			integration.WithBootDiskSelectorEnabled(),
		).
		WithExperiments(experiments.AuthoritativeMachinesCacheEnabledFlag).
		WithNodePools(
			integration.DefaultNodePool(
				integration.WithNodePoolName("default-pool"),
				integration.WithNodePoolMachineType("n1-standard-4"),
				integration.WithNodePoolSize(1),
				integration.WithNodePoolLocations(regionalHealthyZoneB, regionalHealthyZoneC),
			),
			emptyForbiddenNapPool,
			emptyHealthyNapPool,
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		// After MustSetupAutoscaler completes its initial synchronous machines-cache
		// refresh with all 3 zones healthy, inject 403 LOCATION_POLICY_VIOLATED on zone A
		// and block its MIG.
		infra.Fakes.GceService.SetZoneError(regionalForbiddenZone, locationPolicyViolated403Error(regionalForbiddenZone))
		runZoneBlockingLoops(ctx, t, autoscaler)

		// Healthy empty NAP pool should be cleaned up while forbidden NAP pool is preserved.
		assert.Contains(t, autoprovisionedNodePoolNames(infra), forbiddenNapPool, "NAP must preserve pool in forbidden zone")
		assert.NotContains(t, autoprovisionedNodePoolNames(infra), healthyNapPool, "healthy unneeded NAP pool should still be cleaned up")

		// Subsequent scale-down / cluster-refresh loops must not poll the forbidden zone.
		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "NAP cleanup and refresh must not poll forbidden zone")

		// Request a pod with pd-ssd boot disk type that cannot fit on default-pool,
		// triggering NAP regional pool creation and disk-type validation (arming 15m backoff on zone A).
		fillAllNodes(infra, 3500)
		provisionBootDiskNapPool(ctx, t, infra, autoscaler, "nap-disk-pod-ssd", "pd-ssd", unreachableZonePartialRefresh, []string{regionalHealthyZoneB, regionalHealthyZoneC})

		// Request a second pod with a different boot disk type (pd-balanced) within the 15m
		// backoff window to verify CachingAvailableDiskTypesProvider serves the cached 403
		// for zone A with zero GCE calls while creating a new regional NAP pool on healthy zones.
		// Advance only 10s (proving disk-type backoff is armed, not the full 15m window):
		// cachedMachineConfigValidator also calls FetchMachineTypes on zone A during ssdPod
		// and only backs off 37.5s-52.5s under fake GCE's 30s httpTimeout, so a longer step
		// here would hit the validator rather than CachingAvailableDiskTypesProvider.
		infra.Fakes.GceService.ResetCallCounts()
		provisionBootDiskNapPool(ctx, t, infra, autoscaler, "nap-disk-pod-balanced", "pd-balanced", scaleUpLoopInterval, []string{regionalHealthyZoneB, regionalHealthyZoneC})
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "diskTypes.list backoff must keep GCE calls to forbidden zone at zero")

		// Advance past the 4h authoritative machines cache refresh interval, re-block the MIG
		// (crossing the 2m async retry window), then cross the 4m retry window and another
		// cluster refresh: if periodic machines-cache refresh had failed, Refresh() would turn
		// synchronous and fail here.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, authoritativeMachinesCacheRefresh)
		runZoneBlockingLoops(ctx, t, autoscaler)
		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, machinesCacheRetryWindow)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
		assert.Equal(t, 0, infra.Fakes.GceService.TotalCallsForZone(regionalForbiddenZone), "periodic machines-cache refresh must keep zone A in backoff with zero GCE calls")
		assert.Equal(t, 0, infra.Fakes.GceService.FetchMachineTypesCalls(regionalHealthyZoneB), "hasUnfetchedZones must skip forbidden zone A instead of re-fetching healthy zone B")
		assert.Equal(t, 0, infra.Fakes.GceService.FetchMachineTypesCalls(regionalHealthyZoneC), "hasUnfetchedZones must skip forbidden zone A instead of re-fetching healthy zone C")
		assert.Contains(t, autoprovisionedNodePoolNames(infra), forbiddenNapPool, "forbidden NAP pool should still be preserved while zone is forbidden")

		// Recovery: clear 403 and advance past blocklist refresh and forbidden-zone backoff
		// windows; verify machinesCacheRefresher re-fetches zone A and restores it to
		// fetchedZones without spinning, and that the empty forbidden NAP pool is cleaned up.
		infra.Fakes.GceService.ClearZoneError(regionalForbiddenZone)
		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, forbiddenZoneRecoveryWindow)
		assert.Greater(t, infra.Fakes.GceService.FetchMachineTypesCalls(regionalForbiddenZone), 0, "backoff expiry should re-fetch machine types for recovered zone A")

		infra.Fakes.GceService.ResetCallCounts()
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, unreachableZonePartialRefresh)
		assert.Equal(t, 0, infra.Fakes.GceService.FetchMachineTypesCalls(regionalForbiddenZone), "recovered zone A should be restored to fetchedZones without spinning")
		assert.NotContains(t, autoprovisionedNodePoolNames(infra), forbiddenNapPool, "NAP should clean up empty pool once zone recovers")

		// Provision a new boot-disk NAP pool (pd-standard) after recovery and verify its
		// Locations include all 3 zones (proving CachingAvailableDiskTypesProvider recovered).
		provisionBootDiskNapPool(ctx, t, infra, autoscaler, "nap-disk-pod-standard", "pd-standard", unreachableZonePartialRefresh, regionalThreeZones)
	})
}

func locationPolicyViolated403Error(zone string) error {
	msg := fmt.Sprintf("Constraint constraints/gcp.resourceLocations violated for zone %s", zone)
	return &googleapi.Error{
		Code:    http.StatusForbidden,
		Message: msg,
		Errors:  []googleapi.ErrorItem{{Reason: "forbidden", Message: msg}},
		Details: []any{
			map[string]any{
				"@type":  "type.googleapis.com/google.rpc.ErrorInfo",
				"reason": "LOCATION_POLICY_VIOLATED",
				"domain": "compute.googleapis.com",
			},
		},
	}
}

func fillAllNodes(infra *integration.TestInfrastructure, cpuMillis int64) []string {
	var names []string
	for i, node := range infra.Fakes.K8s.Nodes().Items {
		name := fmt.Sprintf("filler-pod-%d", i)
		infra.Fakes.K8s.AddPod(tu.BuildTestPod(name, cpuMillis, 0, tu.WithNodeName(node.Name)))
		names = append(names, name)
	}
	return names
}

func setupRegionalPoolWithForbiddenZone(ctx context.Context, t *testing.T, configure func(*integration.TestConfig), extraPoolOpts ...integration.Option[*gke_api_beta.NodePool]) (*integration.TestInfrastructure, *core.StaticAutoscaler, []string) {
	t.Helper()

	npOpts := append([]integration.Option[*gke_api_beta.NodePool]{
		integration.WithNodePoolName("regional-pool"),
		integration.WithNodePoolMachineType("n1-standard-4"),
		integration.WithNodePoolSize(1),
		integration.WithNodePoolLocations(regionalThreeZones...),
	}, extraPoolOpts...)

	testConfig := integration.NewTestConfig().
		WithClusterOverrides(integration.WithClusterZones(regionalThreeZones...)).
		WithOverrides(
			integration.WithMaxScaleDownParallelism(1),
			integration.WithScaleDownDelayAfterAdd(scaleDownDelay),
			integration.WithScaleDownUnneededTime(scaleDownDelay),
		).
		WithNodePools(integration.DefaultNodePool(npOpts...))
	if configure != nil {
		configure(testConfig)
	}

	infra := integration.SetupInfrastructure(ctx, t)
	autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

	integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
	require.Equal(t, 1, nodesInZone(infra, regionalForbiddenZone))
	require.Equal(t, 1, nodesInZone(infra, regionalHealthyZoneB))
	require.Equal(t, 1, nodesInZone(infra, regionalHealthyZoneC))

	// Fill all nodes before blocking zone A so healthy nodes are not scaled down
	// during the blocking loops.
	podNames := fillAllNodes(infra, 3500)

	// Lose access to zone A and block it.
	infra.Fakes.GceService.SetZoneError(regionalForbiddenZone, locationPolicyViolated403Error(regionalForbiddenZone))
	runZoneBlockingLoops(ctx, t, autoscaler)

	// Add pending pods to trigger scale-up on healthy zones.
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("scaleup-pod-%d", i)
		infra.Fakes.K8s.AddPod(tu.BuildTestPod(name, 3000, 0, tu.MarkUnschedulable()))
		podNames = append(podNames, name)
	}

	return infra, autoscaler, podNames
}

func provisionBootDiskNapPool(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, autoscaler *core.StaticAutoscaler, podName, diskType string, step time.Duration, expectedLocations []string) {
	t.Helper()

	existingPools := sets.New(autoprovisionedNodePoolNames(infra)...)
	infra.Fakes.K8s.AddPod(tu.BuildTestPod(podName, 6000, 0,
		tu.MarkUnschedulable(),
		pod.WithNodeSelectorEntry(gkelabels.BootDiskTypeLabelKey, diskType),
	))

	integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, step)

	var newPools []*gke_api_beta.NodePool
	for _, np := range infra.Fakes.GkeService.GetAutoprovisionedNodePools() {
		if !existingPools.Has(np.Name) {
			newPools = append(newPools, np)
		}
	}
	require.Len(t, newPools, 1, "expected exactly one newly created %s NAP pool", diskType)
	require.NotNil(t, newPools[0].Config)
	assert.Equal(t, diskType, newPools[0].Config.DiskType)
	assert.ElementsMatch(t, expectedLocations, newPools[0].Locations)

	infra.Fakes.RunScheduler(ctx, t)
	require.Empty(t, listUnscheduledPods(ctx, t, infra), "%s should schedule onto the newly provisioned %s node", podName, diskType)
}
