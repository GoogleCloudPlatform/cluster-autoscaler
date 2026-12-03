/*
Copyright 2026 Google LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ccc_test

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func nodesPerZone(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) map[string]int {
	t.Helper()
	nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	got := make(map[string]int)
	for _, n := range nodes.Items {
		got[n.Labels[apiv1.LabelTopologyZone]]++
	}
	return got
}

// TestCCCStatusMultiZoneScaleUp verifies that a scale-up spread across zones is
// reported as in progress until the nodes in all zones register, while the nodes
// of zones that finished are already counted as provisioned (b/592530648).
func TestCCCStatusMultiZoneScaleUp(t *testing.T) {
	zones := []string{"us-central1-a", "us-central1-b", "us-central1-c"}
	cc := ccc.NewComputeClassBuilder("my-ccc").WithNodePoolsRules("ccc-pool").Build()
	nodePool := integration.EmptyNodePool("ccc-pool").
		WithMachineType("n1-standard-2").
		WithLocations(zones...).
		WithCCCLabel("my-ccc").
		Build()

	testConfig := integration.NewTestConfig().
		WithNodePools(nodePool).
		WithCccCrds(cc).
		WithOverrides(
			integration.WithBalanceSimilarNodeGroups(),
			integration.WithEnhancedCrdStatusReportingEnabled(),
			integration.WithMaxNodeProvisionTime(15*time.Minute),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
		require.NoError(t, err)
		defer integration_synctest.TearDown(cancel)

		// Nodes in the last zone don't register until resumed.
		infra.Fakes.GceService.PauseNodeRegistration(zones[2])
		for i := range 3 {
			infra.Fakes.K8s.AddPod(tu.BuildTestPod(fmt.Sprintf("pod-%d", i), 1500, 1000, tu.MarkUnschedulable(), pod.WithCCC("my-ccc")))
		}

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		require.Equal(t, map[string]int{zones[0]: 1, zones[1]: 1}, nodesPerZone(ctx, t, infra))
		assert.Equal(t, scaleUpStatus{inProgress: true, provisioned: 2}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"),
			"scale-up must be in progress while nodes in some zones haven't registered")

		require.NoError(t, infra.Fakes.GceService.ResumeNodeRegistration(zones[2]))
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		time.Sleep(ccc.ConditionsFlushInterval)
		assert.Equal(t, map[string]int{zones[0]: 1, zones[1]: 1, zones[2]: 1}, nodesPerZone(ctx, t, infra))
		assert.Equal(t, scaleUpStatus{provisioned: 3}, mustGetScaleUpStatus(ctx, t, infra, "my-ccc"))
	})
}
