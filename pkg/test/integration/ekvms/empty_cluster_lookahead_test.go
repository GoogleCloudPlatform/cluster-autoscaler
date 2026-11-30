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

package ekvms

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/utils/ptr"
	kube_test "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	// emptyClusterNewClusterMaxAge is the age until which clusters get the new-cluster lookahead tier.
	emptyClusterNewClusterMaxAge = 3 * time.Hour
	// emptyClusterEkLookaheadPodStrategyFormat gives clusters younger than newClusterMaxAgeHours (%d) one 2 vCPU,
	// 4 GiB lookahead pod and older clusters none.
	emptyClusterEkLookaheadPodStrategyFormat = `{"status":"STATUS_ENABLED","tieredStrategy":{` +
		`"tiers":[{"minTargetNodesCpu":0,"numLookaheadPods":0}],` +
		`"newClusterTier":{"minTargetNodesCpu":0,"numLookaheadPods":1,"lookaheadPodMilliCpu":2000,"lookaheadPodMemKib":4194304},` +
		`"newClusterMaxAgeHours":%d}}`
	emptyClusterScaleToZeroGracePeriod = time.Hour
	emptyClusterScaleDownUnneededTime  = time.Minute
	// emptyClusterLoopInterval is the time between CA loops while the cluster is new.
	emptyClusterLoopInterval = 10 * time.Minute
)

// newEmptyClusterLookaheadBaseConfig returns the shared config for empty new-cluster EK lookahead tests.
func newEmptyClusterLookaheadBaseConfig() *integration.TestConfig {
	return integration.NewTestConfig().
		WithClusterOverrides(
			// The new-cluster lookahead tier depends on the cluster age. DefaultCluster.CreateTime is the wall-clock
			// time of the package initialization, decades after the synctest clock that starts in 2000, so the
			// cluster would never get old. Create the cluster when the autoscaler is set up, inside the bubble.
			func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
				c.CreateTime = time.Now().Format(time.RFC3339)
				return c
			},
		).
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithEkvmsEnabled(true),
			integration.WithClusterScaleToZeroEnabled(emptyClusterScaleToZeroGracePeriod),
			integration.WithScaleDownUnneededTime(emptyClusterScaleDownUnneededTime),
			func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
				o.NapDefaultMachineTypeFamily = "e2"
				o.EkLookaheadPodStrategy = fmt.Sprintf(emptyClusterEkLookaheadPodStrategyFormat, int(emptyClusterNewClusterMaxAge.Hours()))
				// Like the GKE CA manifest. Balloon pods count as DaemonSet pods: without it, an EK node is never
				// underutilized and cluster scale-to-0 can't remove it.
				o.NodeGroupDefaults.IgnoreDaemonSetsUtilization = true
				return o
			},
		)
}

// newEmptyAutopilotClusterTestConfig returns the config of a new single-tenant Autopilot cluster without node pools,
// with EK lookahead and cluster scale-to-0 enabled.
func newEmptyAutopilotClusterTestConfig() *integration.TestConfig {
	return newEmptyClusterLookaheadBaseConfig().
		WithClusterOverrides(integration.WithClusterAutoProvisioningEnabled()).
		WithOverrides(
			func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
				o.AutopilotEnabled = true
				return o
			},
		)
}

// newEmptyStandardAutopilotDefaultCCClusterTestConfig returns the config of a new single-tenant Standard cluster
// without node pools or cluster-wide NAP, configured with a cluster-default Autopilot ComputeClass.
func newEmptyStandardAutopilotDefaultCCClusterTestConfig() *integration.TestConfig {
	defaultAutopilotCC := ccc.NewComputeClassBuilder(gkelabels.DefaultCCCName).
		WithAutopilot(true).
		WithNodePoolAutoCreation(true).
		WithPriorities(cccv1.Priority{
			PodFamily: ptr.To(rules.GeneralPurposePodFamily),
		}).
		Build()
	return newEmptyClusterLookaheadBaseConfig().
		WithDefaultComputeClassEnabled().
		WithCccCrds(defaultAutopilotCC).
		WithOverrides(
			integration.WithCccNodeAutoprovisioningEnabled(),
			func(o *internalopts.AutoscalingOptions) *internalopts.AutoscalingOptions {
				o.AutopilotEnabled = false
				// Standard managed nodes carry a non-empty workload ID, so allow at least one workload separation for lookahead.
				o.EkLookaheadMaxWorkloadSeparations = 1
				return o
			},
		)
}

type emptyClusterMode struct {
	name           string
	config         func() *integration.TestConfig
	podOpts        []func(*apiv1.Pod)
	wantNodeLabels map[string]string
	wantNodeTaints []apiv1.Taint
}

func emptyClusterModes() []emptyClusterMode {
	return []emptyClusterMode{
		{
			name:   "autopilot",
			config: newEmptyAutopilotClusterTestConfig,
		},
		{
			name:   "standard_default_autopilot_cc",
			config: newEmptyStandardAutopilotDefaultCCClusterTestConfig,
			// The integration harness skips admission mutation, so pods set the autopilot-managed-node toleration explicitly.
			podOpts: []func(*apiv1.Pod){
				pod.WithTolerationValue(gkelabels.ManagedNodeLabel, apiv1.TolerationOpEqual, "true", apiv1.TaintEffectNoSchedule),
			},
			wantNodeLabels: map[string]string{
				gkelabels.ComputeClassLabel: gkelabels.DefaultCCCName,
				gkelabels.ManagedNodeLabel:  "true",
			},
			wantNodeTaints: []apiv1.Taint{
				{Key: gkelabels.ManagedNodeLabel, Value: "true", Effect: apiv1.TaintEffectNoSchedule},
			},
		},
	}
}

// TestEkLookaheadOnEmptyNewClusterScaleToZero verifies that lookahead pods bring up an EK node for the first workload
// of a new Autopilot or default-Autopilot-ComputeClass Standard cluster, that cluster scale-to-0 keeps the node while
// the cluster is new, and removes it right after.
func TestEkLookaheadOnEmptyNewClusterScaleToZero(t *testing.T) {
	for _, mode := range emptyClusterModes() {
		t.Run(mode.name, func(t *testing.T) {
			runEmptyNewClusterScaleToZero(t, mode)
		})
	}
}

func runEmptyNewClusterScaleToZero(t *testing.T, mode emptyClusterMode) {
	testConfig := mode.config()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)
		createTime, err := time.Parse(time.RFC3339, integration.GetTestCluster(t, infra, testConfig).CreateTime)
		if err != nil {
			t.Fatalf("Failed to parse the cluster create time: %v", err)
		}
		newClusterWindowEnd := createTime.Add(emptyClusterNewClusterMaxAge)

		// Given: A new cluster without nodes and user pods, so its system pods are pending.
		systemPod := kube_test.BuildTestPod("kube-dns", 100, 100*1024*1024, append([]func(*apiv1.Pod){kube_test.MarkUnschedulable()}, mode.podOpts...)...)
		systemPod.Namespace = "kube-system"
		kube_test.SetRSPodSpec(systemPod, "kube-dns")
		infra.Fakes.K8s.AddPod(systemPod)

		// When: CA runs.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		// Then: NAP creates an EK node for the lookahead pod, and the system pods run on it.
		initialNodes := mustListEkNodeNames(ctx, t, infra)
		if len(initialNodes) != 1 {
			t.Fatalf("EK nodes = %v, want 1", initialNodes)
		}
		ekNode := initialNodes[0]
		node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, ekNode, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Nodes().Get(%q) failed: %v", ekNode, err)
		}
		if err := validateNode(node, mode); err != nil {
			t.Errorf("Created EK node for %s: %v", mode.name, err)
		}
		got, err := infra.Fakes.KubeClient.CoreV1().Pods(systemPod.Namespace).Get(ctx, systemPod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Pods(%q).Get(%q) failed: %v", systemPod.Namespace, systemPod.Name, err)
		}
		if got.Spec.NodeName != ekNode {
			t.Fatalf("Pod %q node = %q, want EK node %q", systemPod.Name, got.Spec.NodeName, ekNode)
		}

		// When: The cluster stays without user pods past the scale-to-0 grace period, until the new-cluster window
		// ends. CA runs often enough to downsize the EK node, so that it becomes a scale-down candidate.
		for time.Now().Add(emptyClusterLoopInterval).Before(newClusterWindowEnd) {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, emptyClusterLoopInterval)

			// Then: The same EK node is kept for the first workload.
			if nodes := mustListEkNodeNames(ctx, t, infra); !slices.Equal(nodes, []string{ekNode}) {
				t.Fatalf("EK nodes %v before the new-cluster window ends = %v, want [%s]", time.Until(newClusterWindowEnd), nodes, ekNode)
			}
		}

		// When: The cluster gets older than newClusterMaxAgeHours without user pods.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Until(newClusterWindowEnd)+10*time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*emptyClusterScaleDownUnneededTime)

		// Then: The cluster scales to 0 without waiting for another scale-to-0 grace period.
		if nodes := mustListEkNodeNames(ctx, t, infra); len(nodes) != 0 {
			t.Errorf("EK nodes after the new-cluster window ends = %v, want none", nodes)
		}
	})
}

// TestEkLookaheadOnEmptyNewClusterFirstWorkload verifies that the first workload on a new Autopilot or
// default-Autopilot-ComputeClass Standard cluster lands on the EK node created for lookahead pods without another
// scale-up.
func TestEkLookaheadOnEmptyNewClusterFirstWorkload(t *testing.T) {
	for _, mode := range emptyClusterModes() {
		t.Run(mode.name, func(t *testing.T) {
			runEmptyNewClusterFirstWorkload(t, mode)
		})
	}
}

func runEmptyNewClusterFirstWorkload(t *testing.T, mode emptyClusterMode) {
	testConfig := mode.config()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		// Given: Lookahead pods brought up an EK node in the new cluster without user pods.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		initialNodes := mustListEkNodeNames(ctx, t, infra)
		if len(initialNodes) != 1 {
			t.Fatalf("EK nodes = %v, want 1", initialNodes)
		}
		ekNode := initialNodes[0]
		node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, ekNode, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Nodes().Get(%q) failed: %v", ekNode, err)
		}
		if err := validateNode(node, mode); err != nil {
			t.Errorf("Created EK node for %s: %v", mode.name, err)
		}

		// When: The first workload is created.
		workloadPod := kube_test.BuildTestPod("first-workload", 1000, 2*1024*1024*1024, append([]func(*apiv1.Pod){kube_test.MarkUnschedulable()}, mode.podOpts...)...)
		workloadPod.Namespace = "default"
		infra.Fakes.K8s.AddPod(workloadPod)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		// Then: The workload runs on the EK node without another scale-up.
		got, err := infra.Fakes.KubeClient.CoreV1().Pods(workloadPod.Namespace).Get(ctx, workloadPod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Pods(%q).Get(%q) failed: %v", workloadPod.Namespace, workloadPod.Name, err)
		}
		if got.Spec.NodeName != ekNode {
			t.Errorf("Pod %q node = %q, want EK node %q", workloadPod.Name, got.Spec.NodeName, ekNode)
		}
		if nodes := mustListEkNodeNames(ctx, t, infra); !slices.Equal(nodes, []string{ekNode}) {
			t.Errorf("EK nodes = %v, want [%s]", nodes, ekNode)
		}
	})
}

// mustListEkNodeNames returns the names of all nodes in the cluster, failing if any node is not EK.
func mustListEkNodeNames(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) []string {
	t.Helper()
	nodes, err := infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("Nodes().List() failed: %v", err)
	}
	names := make([]string, 0, len(nodes.Items))
	for _, node := range nodes.Items {
		if family := node.Labels[gkelabels.MachineFamilyLabel]; family != "ek" {
			t.Fatalf("Unexpected non-EK node %q (machine family %q)", node.Name, family)
		}
		names = append(names, node.Name)
	}
	return names
}

func validateNode(n *apiv1.Node, mode emptyClusterMode) error {
	var errs []error
	for k, want := range mode.wantNodeLabels {
		if got := n.Labels[k]; got != want {
			errs = append(errs, fmt.Errorf("node %q label %q = %q, want %q", n.Name, k, got, want))
		}
	}
	for _, want := range mode.wantNodeTaints {
		if !slices.Contains(n.Spec.Taints, want) {
			errs = append(errs, fmt.Errorf("node %q taints = %+v, want taint %+v", n.Name, n.Spec.Taints, want))
		}
	}
	return errors.Join(errs...)
}
