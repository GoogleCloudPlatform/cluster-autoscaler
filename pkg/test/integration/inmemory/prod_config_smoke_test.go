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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestProdStandardConfig_Smoke(t *testing.T) {
	testConfig := integration.NewProdStandardTestConfig().
		WithNodePools(
			integration.DefaultNodePool(
				integration.WithNodePoolName("pool-1"),
				integration.WithNodePoolMachineType("e2-standard-4"),
				integration.WithNodePoolSize(1),
				integration.WithNodePoolMin(0),
				integration.WithNodePoolMax(5),
				integration.WithNodePoolLocations("us-central1-a"),
			),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		// Initial sync registers the 1 existing node.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.Len(t, nodes.Items, 1)

		// Trigger scale-up with an unschedulable pod requiring a second node.
		pod1 := test.BuildTestPod("p1", 3000, 1000)
		pod1.Spec.NodeName = nodes.Items[0].Name
		infra.Fakes.K8s.AddPod(pod1)
		pod2 := test.BuildTestPod("p2", 3000, 1000, test.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(pod2)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		nodes, err = infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.Len(t, nodes.Items, 2, "expected scale-up to 2 nodes")

		// Remove pods and advance virtual time past prod ScaleDownUnneededTime (10m) to trigger scale-down.
		require.NoError(t, infra.Fakes.KubeClient.CoreV1().Pods(pod1.Namespace).Delete(ctx, pod1.Name, metav1.DeleteOptions{}))
		require.NoError(t, infra.Fakes.KubeClient.CoreV1().Pods(pod2.Namespace).Delete(ctx, pod2.Name, metav1.DeleteOptions{}))

		// First RunOnce marks nodes as unneeded; second RunOnce after >10m scales down.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 15*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 11*time.Minute)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 15*time.Second)

		nodes, err = infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.Less(t, len(nodes.Items), 2, "expected scale-down below 2 nodes")
	})
}

func TestProdAutopilotConfig_Smoke(t *testing.T) {
	testConfig := integration.NewProdAutopilotTestConfig()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		// Add an unschedulable pod so Autopilot NAP autoprovisions a node pool.
		pod := test.BuildTestPod("ap-pod", 2000, 1024*1024*1024, test.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(pod)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		// Allow async NAP creation and node provisioning to settle.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 5*time.Second)

		nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(nodes.Items), 1, "expected Autopilot NAP to scale up at least 1 node")

		// Remove the pod and advance virtual time past Autopilot ScaleDownUnneededTime (1m).
		require.NoError(t, infra.Fakes.KubeClient.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}))

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Minute)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)

		nodes, err = infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		assert.Empty(t, nodes.Items, "expected Autopilot node to scale down to 0")
	})
}
