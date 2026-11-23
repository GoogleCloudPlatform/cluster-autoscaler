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
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	resizablevmsfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizablevms/fake"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/operationtracker"
	ekvmtypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/reactors"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/kubernetes/pkg/util/taints"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	kube_test "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	scaleDownUnneededTime     = 30 * time.Second
	upsizeBufferDownsizeDelay = time.Minute
	ekMaxMillicores           = 8000
)

func TestEkvmsUpsizeBufferScaleDown(t *testing.T) {
	testCases := []struct {
		name                   string
		pools                  []*gke_api_beta.NodePool
		pods                   []placedPodSpec
		wantPoolSizes          map[string]int64
		wantDownsizedEkIndices []int
	}{
		{
			name: "empty upsizeBuffer node above minSize is removed without downsize",
			pools: []*gke_api_beta.NodePool{
				ekNodePoolWithOpts("ek-pool", nodePoolOpts{min: 0, initial: 1, max: 3}),
			},
			wantPoolSizes: map[string]int64{"ek-pool": 0},
		},
		{
			name: "non-empty upsizeBuffer nodes with movable system or user pod downsize in place",
			pools: []*gke_api_beta.NodePool{
				ekNodePoolWithOpts("ek-pool", nodePoolOpts{min: 0, initial: 2, max: 3}),
				stdNodePoolWithOpts("std-pool", nodePoolOpts{min: 1, initial: 1, max: 3}),
			},
			pods: []placedPodSpec{
				{
					name:          "movable-sys-pod",
					namespace:     "kube-system",
					cpuMillicores: 500,
					memoryBytes:   1 << 30,
					targetPool:    "ek-pool",
					targetIndex:   0,
					replicaSet:    "sys-rs",
				},
				{
					name:          "small-user-pod",
					namespace:     "default",
					cpuMillicores: 500,
					memoryBytes:   1 << 30,
					targetPool:    "ek-pool",
					targetIndex:   1,
				},
			},
			wantPoolSizes:          map[string]int64{"ek-pool": 2, "std-pool": 1},
			wantDownsizedEkIndices: []int{0, 1},
		},
		{
			name: "empty upsizeBuffer node at minSize downsizes in place",
			pools: []*gke_api_beta.NodePool{
				ekNodePoolWithOpts("ek-pool", nodePoolOpts{min: 1, initial: 1, max: 3}),
			},
			wantPoolSizes:          map[string]int64{"ek-pool": 1},
			wantDownsizedEkIndices: []int{0},
		},
		{
			name: "empty upsizeBuffer node is removed before std-pool drain simulation",
			pools: []*gke_api_beta.NodePool{
				ekNodePoolWithOpts("ek-pool", nodePoolOpts{min: 0, initial: 1, max: 3}),
				stdNodePoolWithOpts("std-pool", nodePoolOpts{min: 0, initial: 1, max: 3}),
			},
			pods: []placedPodSpec{
				{
					name:          "std-evictable-pod",
					namespace:     "default",
					cpuMillicores: 2000,
					memoryBytes:   2 << 30,
					targetPool:    "std-pool",
					targetIndex:   0,
					replicaSet:    "std-rs",
				},
			},
			wantPoolSizes: map[string]int64{"ek-pool": 0, "std-pool": 1},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integration_synctest.TearDown(cancel)

				infra, autoscaler, ekNodes := setupUpsizeBufferScaleDownTest(ctx, t, tc.pools)
				poolNodes := map[string][]string{
					"ek-pool":  ekNodes,
					"std-pool": stdPoolNodeNames(infra, ekNodes),
				}
				for _, spec := range tc.pods {
					placePod(ctx, t, infra, spec, poolNodes)
				}

				// 1. Initial loop records unneeded and
				// downsizePossibleSince timestamps.
				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)

				// 2. Past scaleDownUnneededTime: empty nodes
				// above minSize are removed without ResizeVm
				// calls; other nodes stay in place.
				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, scaleDownUnneededTime+5*time.Second)
				waitForDownsizes(t, infra.Fakes.ResizableVmClient, 0)
				assert.Equal(t, tc.wantPoolSizes, poolTargetSizes(t, infra, tc.pools), "pool sizes after scaleDownUnneededTime")
				assert.Empty(t, infra.Fakes.ResizableVmClient.ResizeCalls(), "ResizeVm calls before upsizeBufferDownsizeDelay")

				// 3. Past upsizeBufferDownsizeDelay: remaining
				// upsizeBuffer nodes downsize in place; removed
				// empty nodes make zero ResizeVm calls.
				integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, upsizeBufferDownsizeDelay-scaleDownUnneededTime+5*time.Second)
				wantDownsized := selectNodesByIndex(ekNodes, tc.wantDownsizedEkIndices)
				waitForDownsizes(t, infra.Fakes.ResizableVmClient, len(wantDownsized))
				for _, c := range infra.Fakes.ResizableVmClient.ResizeCalls() {
					assert.Less(t, c.DesiredCPUMillicores, int64(ekMaxMillicores), "unexpected non-downsize ResizeVm call for %s", c.Instance.Name)
				}
				assert.Equal(t, wantDownsized, downsizedNodes(infra.Fakes.ResizableVmClient), "downsized EK nodes")
				assert.Equal(t, tc.wantPoolSizes, poolTargetSizes(t, infra, tc.pools), "pool sizes after upsizeBufferDownsizeDelay")
			})
		})
	}
}

type nodePoolOpts struct {
	min, initial, max int
	extraLabels       map[string]string
}

type placedPodSpec struct {
	name          string
	namespace     string
	cpuMillicores int64
	memoryBytes   int64
	targetPool    string
	targetIndex   int
	replicaSet    string
}

func setupUpsizeBufferScaleDownTest(ctx context.Context, t *testing.T, pools []*gke_api_beta.NodePool) (*integration.TestInfrastructure, core.Autoscaler, []string) {
	t.Helper()
	infra := integration.SetupInfrastructure(ctx, t)
	reactors.PrependMockEvictionReactor(infra.Fakes.KubeClient)

	cfg := integration.NewTestConfig().
		WithNodePools(pools...).
		WithOverrides(
			integration.WithEkvmsEnabled(true),
			integration.WithScaleDownUnneededTime(scaleDownUnneededTime),
			integration.WithMaxDrainParallelism(5),
			integration.WithIgnoreDaemonSetsUtilization(true),
		)

	var expectedEkNodes int
	for _, p := range pools {
		if p.Config != nil && p.Config.Labels[gkelabels.MachineFamilyLabel] == "ek" {
			expectedEkNodes += int(p.InitialNodeCount)
		}
	}

	autoscaler := integration.MustSetupAutoscaler(ctx, t, cfg, infra)
	ekNodes := waitForEkNodesReady(ctx, t, infra, autoscaler, expectedEkNodes, infra.Fakes.NodeSizeRecommender.HasSeenNode)
	return infra, autoscaler, ekNodes
}

func ekNodePoolWithOpts(name string, opts nodePoolOpts) *gke_api_beta.NodePool {
	labels := map[string]string{
		apiv1.LabelInstanceTypeStable: "ek-standard-8",
		gkelabels.MachineFamilyLabel:  "ek",
	}
	maps.Copy(labels, opts.extraLabels)
	return integration.DefaultNodePoolBuilder(name).
		WithMachineType("ek-standard-8").
		WithSize(int64(opts.initial)).
		WithMin(int64(opts.min)).
		WithMax(int64(opts.max)).
		WithLocations("us-central1-a").
		WithLabels(labels).
		Build()
}

func stdNodePoolWithOpts(name string, opts nodePoolOpts) *gke_api_beta.NodePool {
	labels := map[string]string{
		apiv1.LabelInstanceTypeStable: "n1-standard-8",
	}
	maps.Copy(labels, opts.extraLabels)
	return integration.DefaultNodePoolBuilder(name).
		WithMachineType("n1-standard-8").
		WithSize(int64(opts.initial)).
		WithMin(int64(opts.min)).
		WithMax(int64(opts.max)).
		WithLocations("us-central1-a").
		WithLabels(labels).
		Build()
}

func waitForEkNodesReady(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, autoscaler core.Autoscaler, expectedCount int, hasSeenNode func(string) bool) []string {
	t.Helper()
	var readyNames []string
	integration_synctest.WaitUntil(t, 5*time.Second, 50*time.Millisecond, func() bool {
		pods, err := infra.Fakes.KubeClient.CoreV1().Pods("kube-system").List(ctx, metav1.ListOptions{})
		if err != nil {
			return false
		}
		balloonNodes := make(map[string]bool)
		for i := range pods.Items {
			if operationtracker.IsBalloonPod(&pods.Items[i]) && pods.Items[i].Spec.NodeName != "" && pods.Items[i].Spec.NodeName != "unmanaged-ek-node" {
				balloonNodes[pods.Items[i].Spec.NodeName] = true
			}
		}
		readyNames = readyNames[:0]
		for nodeName := range balloonNodes {
			node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			if err == nil && !taints.TaintExists(node.Spec.Taints, ekvmtypes.BPResizeTaint) {
				readyNames = append(readyNames, nodeName)
			}
		}
		slices.Sort(readyNames)
		return len(readyNames) == expectedCount
	})
	integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Millisecond)
	for _, name := range readyNames {
		if !hasSeenNode(name) {
			t.Fatalf("ScaleUpNodeProcessor did not register EK node %s with recommender", name)
		}
	}
	return readyNames
}

func stdPoolNodeNames(infra *integration.TestInfrastructure, ekNodeNames []string) []string {
	ekSet := make(map[string]bool, len(ekNodeNames))
	for _, n := range ekNodeNames {
		ekSet[n] = true
	}
	var names []string
	for _, n := range infra.Fakes.K8s.Nodes().Items {
		if !ekSet[n.Name] {
			names = append(names, n.Name)
		}
	}
	slices.Sort(names)
	return names
}

func placePod(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, spec placedPodSpec, poolNodes map[string][]string) {
	t.Helper()
	nodes := poolNodes[spec.targetPool]
	if !assert.Greater(t, len(nodes), spec.targetIndex, "missing target node %d in pool %s", spec.targetIndex, spec.targetPool) {
		t.FailNow()
	}
	opts := []func(*apiv1.Pod){
		kube_test.WithNamespace(spec.namespace),
		kube_test.WithNodeName(nodes[spec.targetIndex]),
		pod.WithAnnotation(drain.PodSafeToEvictKey, "true"),
	}
	if spec.replicaSet != "" {
		rsUID := types.UID(spec.replicaSet + "-uid")
		_, err := infra.Fakes.KubeClient.AppsV1().ReplicaSets(spec.namespace).Create(ctx, &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: spec.replicaSet, Namespace: spec.namespace, UID: rsUID},
			Spec:       appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1))},
		}, metav1.CreateOptions{})
		if !assert.NoError(t, err) {
			t.FailNow()
		}
		opts = append(opts, kube_test.WithControllerOwnerRef(spec.replicaSet, "ReplicaSet", rsUID))
	}
	infra.Fakes.K8s.AddPod(kube_test.BuildTestPod(spec.name, spec.cpuMillicores, spec.memoryBytes, opts...))
}

func poolTargetSizes(t *testing.T, infra *integration.TestInfrastructure, pools []*gke_api_beta.NodePool) map[string]int64 {
	t.Helper()
	sizes := make(map[string]int64, len(pools))
	for _, p := range pools {
		sizes[p.Name] = infra.Fakes.GkeService.MustGetTargetSize(t, p)
	}
	return sizes
}

func selectNodesByIndex(nodes []string, indices []int) []string {
	var selected []string
	for _, idx := range indices {
		selected = append(selected, nodes[idx])
	}
	slices.Sort(selected)
	return selected
}

func waitForDownsizes(t *testing.T, rvClient *resizablevmsfake.Client, wantCount int) {
	t.Helper()
	if wantCount == 0 {
		time.Sleep(2 * time.Second)
		synctest.Wait()
		return
	}
	integration_synctest.WaitUntil(t, 5*time.Second, 100*time.Millisecond, func() bool {
		return len(downsizedNodes(rvClient)) >= wantCount
	})
}

func downsizedNodes(rvClient *resizablevmsfake.Client) []string {
	seen := make(map[string]bool)
	for _, c := range rvClient.ResizeCalls() {
		if c.DesiredCPUMillicores < ekMaxMillicores {
			seen[c.Instance.Name] = true
		}
	}
	if len(seen) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(seen))
}
