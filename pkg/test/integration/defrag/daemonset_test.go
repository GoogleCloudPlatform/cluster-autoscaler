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

package defrag

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins/daemonset"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/kubernetes/pkg/api/v1/pod"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func newDaemonSetConfig() *integration.TestConfig {
	return integration.NewTestConfig().
		WithNodePools(
			integration.DefaultNodePool(
				integration.WithNodePoolName("ng-e2"),
				integration.WithNodePoolMachineType("e2-standard-4"),
				integration.WithNodePoolSize(1),
				integration.WithNodePoolMin(0),
				integration.WithNodePoolMax(5),
				integration.WithNodePoolAutoscalingEnabled(true),
				integration.WithNodePoolLocations("us-central1-a"),
				integration.WithNodePoolLabels(map[string]string{
					labels.MachineFamilyLabel: "e2",
				}),
			),
		).
		WithOverrides(
			func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
				o.AutopilotEnabled = true
				o.ForceDaemonSets = true
				return o
			},
			integration.WithEkvmsEnabled(true),
			integration.WithScaleDownUnneededTime(10*time.Minute),
			integration.WithScaleDownDelayAfterAdd(10*time.Minute),
			integration.WithDefragEnabled(daemonset.PluginName),
			integration.WithDefragScaleDownDelay(0),
		)
}

func listNodes(ctx context.Context, infra *integration.TestInfrastructure) ([]apiv1.Node, error) {
	nodeList, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	return nodeList.Items, nil
}

func setupDaemonSetNodeAndPods(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) (string, *apiv1.Pod) {
	t.Helper()
	nodes, err := listNodes(ctx, infra)
	if err != nil {
		t.Fatalf("listNodes(ctx) failed: %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("initial len(listNodes(ctx)) = %d, want 1", len(nodes))
	}
	nodeName := nodes[0].Name

	// Place a workload pod on the node so CreateBeforeDelete defrag scales up a
	// replacement.
	workload := test.BuildTestPod("workload", 1000, 100)
	test.SetRSPodSpec(workload, "rs")
	workload.Spec.NodeName = nodeName
	if _, err := infra.Fakes.KubeClient.CoreV1().Pods(workload.Namespace).Create(ctx, workload, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Pods(%q).Create(%q) failed: %v", workload.Namespace, workload.Name, err)
	}

	dsPod := test.BuildTestPod("ds-pod", 100, 100,
		test.WithControllerOwnerRef("ds", "DaemonSet", "ds-uid"),
		test.WithNodeNamesAffinity(nodeName),
		test.MarkUnschedulable(),
	)
	createdDSPod, err := infra.Fakes.KubeClient.CoreV1().Pods(dsPod.Namespace).Create(ctx, dsPod, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Pods(%q).Create(%q) failed: %v", dsPod.Namespace, dsPod.Name, err)
	}
	return nodeName, createdDSPod
}

func hasTaint(ctx context.Context, infra *integration.TestInfrastructure, nodeName string) (bool, error) {
	node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	return taints.HasTaint(node, defrag.HardTaint) || taints.HasTaint(node, defrag.SoftTaint), nil
}

func TestDaemonSetPluginNonResizableGracePeriod_TransientHeals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, newDaemonSetConfig(), infra)

		nodeName, dsPod := setupDaemonSetNodeAndPods(ctx, t, infra)

		// First observation starts the 1m grace period without tainting or
		// scaling up.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		tainted, err := hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("at discovery hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if tainted {
			t.Errorf("at discovery hasTaint(%q) = true, want false", nodeName)
		}
		nodes, err := listNodes(ctx, infra)
		if err != nil {
			t.Fatalf("at discovery listNodes(ctx) returned unexpected error: %v", err)
		}
		if len(nodes) != 1 {
			t.Errorf("at discovery len(listNodes(ctx)) = %d, want 1", len(nodes))
		}

		// Still within the 1m grace period (30s elapsed since first observation).
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 30*time.Second)
		tainted, err = hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("mid-grace (30s) hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if tainted {
			t.Errorf("mid-grace (30s) hasTaint(%q) = true, want false", nodeName)
		}
		nodes, err = listNodes(ctx, infra)
		if err != nil {
			t.Fatalf("mid-grace (30s) listNodes(ctx) returned unexpected error: %v", err)
		}
		if len(nodes) != 1 {
			t.Errorf("mid-grace (30s) len(listNodes(ctx)) = %d, want 1", len(nodes))
		}

		// DaemonSet pod heals and schedules onto the node before grace period expiry.
		dsPod.Spec.NodeName = nodeName
		pod.UpdatePodCondition(&dsPod.Status, &apiv1.PodCondition{
			Type:   apiv1.PodScheduled,
			Status: apiv1.ConditionTrue,
		})
		if _, err := infra.Fakes.KubeClient.CoreV1().Pods(dsPod.Namespace).Update(ctx, dsPod, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("Pods(%q).Update(%q) failed: %v", dsPod.Namespace, dsPod.Name, err)
		}

		// Past the original 1m mark (1m15s elapsed), the healed node remains
		// untouched.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 45*time.Second)
		tainted, err = hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("post-heal hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if tainted {
			t.Errorf("post-heal hasTaint(%q) = true, want false", nodeName)
		}
		nodes, err = listNodes(ctx, infra)
		if err != nil {
			t.Fatalf("post-heal listNodes(ctx) returned unexpected error: %v", err)
		}
		if len(nodes) != 1 {
			t.Fatalf("post-heal len(listNodes(ctx)) = %d, want 1", len(nodes))
		}
		if nodes[0].Name != nodeName {
			t.Errorf("post-heal nodes[0].Name = %q, want %q", nodes[0].Name, nodeName)
		}
	})
}

func TestDaemonSetPluginNonResizableGracePeriod_PersistentDefrags(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, newDaemonSetConfig(), infra)

		nodeName, _ := setupDaemonSetNodeAndPods(ctx, t, infra)

		// First observation starts the 1m grace period.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		tainted, err := hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("at discovery hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if tainted {
			t.Errorf("at discovery hasTaint(%q) = true, want false", nodeName)
		}

		// Still within the 1m grace period (45s elapsed since first observation).
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 45*time.Second)
		tainted, err = hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("mid-grace (45s) hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if tainted {
			t.Errorf("mid-grace (45s) hasTaint(%q) = true, want false", nodeName)
		}
		nodes, err := listNodes(ctx, infra)
		if err != nil {
			t.Fatalf("mid-grace (45s) listNodes(ctx) returned unexpected error: %v", err)
		}
		if len(nodes) != 1 {
			t.Errorf("mid-grace (45s) len(listNodes(ctx)) = %d, want 1", len(nodes))
		}

		// Past the 1m grace period (1m5s elapsed): defrag taints the node and
		// provisions a replacement.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 20*time.Second)
		tainted, err = hasTaint(ctx, infra, nodeName)
		if err != nil {
			t.Fatalf("post-grace (1m5s) hasTaint(%q) returned unexpected error: %v", nodeName, err)
		}
		if !tainted {
			t.Errorf("post-grace (1m5s) hasTaint(%q) = false, want true", nodeName)
		}
		nodes, err = listNodes(ctx, infra)
		if err != nil {
			t.Fatalf("post-grace (1m5s) listNodes(ctx) returned unexpected error: %v", err)
		}
		if len(nodes) != 2 {
			t.Errorf("post-grace (1m5s) len(listNodes(ctx)) = %d, want 2", len(nodes))
		}
	})
}
