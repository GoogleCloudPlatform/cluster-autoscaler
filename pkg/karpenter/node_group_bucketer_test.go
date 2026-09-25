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

package karpenter

import (
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

var (
	gpuTaint  = apiv1.Taint{Key: "nvidia.com/gpu", Value: "present", Effect: apiv1.TaintEffectNoSchedule}
	spotTaint = apiv1.Taint{Key: "cloud.google.com/gke-spot", Value: "true", Effect: apiv1.TaintEffectNoSchedule}
)

func newTestMIG(nodePool, zone string, taints ...apiv1.Taint) *gke.GkeMig {
	return gke.NewTestGkeMigBuilder().
		SetGceRef(gce.GceRef{Project: "test-project", Zone: zone, Name: fmt.Sprintf("gke-%s-%s", nodePool, zone)}).
		SetNodePoolName(nodePool).
		SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-4", Taints: taints}).
		Build()
}

// newTestComputeClassMIG returns a MIG of the ComputeClass with the given name.
func newTestComputeClassMIG(nodePool, zone, computeClass string, taints ...apiv1.Taint) *gke.GkeMig {
	mig := newTestMIG(nodePool, zone, taints...)
	mig.Spec().Labels = map[string]string{gkelabels.ComputeClassLabel: computeClass}
	return mig
}

// newTestComputeClass returns a ComputeClass with the given name. Each of priorities
// lists the node pools whose MIGs satisfy that priority.
func newTestComputeClass(name string, priorities ...[]string) crd.CRD {
	priorityRules := make([]rules.Rule, 0, len(priorities))
	for _, nodePools := range priorities {
		priorityRules = append(priorityRules, rules.NewRule(rules.WithNodePoolsRule(nodePools)))
	}
	return crd.NewTestCrd(crd.WithLabel(gkelabels.ComputeClassLabel), crd.WithName(name), crd.WithRules(priorityRules))
}

// newTestNodeGroupBucketer returns a NodeGroupBucketer for a cluster that has the given
// ComputeClasses.
func newTestNodeGroupBucketer(computeClasses ...crd.CRD) *NodeGroupBucketer {
	computeClassLister := lister.NewMockCrdListerWithLabel(computeClasses, gkelabels.ComputeClassLabel)
	computeClassMatcher := computeclass.NewMatcher(computeClassLister, computeclass.NewMockGKEProvider(nil, machinetypes.E2))
	return NewNodeGroupBucketer(computeClassLister, computeClassMatcher)
}

func buildTestNodeInfos(migs ...*gke.GkeMig) map[string]*framework.NodeInfo {
	nodeInfos := make(map[string]*framework.NodeInfo, len(migs))
	for _, mig := range migs {
		node := test.BuildTestNode(mig.GceRef().Name, 4000, 16*1024*1024*1024)
		node.Spec.Taints = mig.Spec().Taints
		nodeInfos[mig.Id()] = framework.NewTestNodeInfo(node)
	}
	return nodeInfos
}

// migIDs returns the MIG IDs of the offerings of each instance type in each pool.
func migIDs(pools []ProspectiveNodePool) [][][]string {
	result := make([][][]string, 0, len(pools))
	for _, pool := range pools {
		poolIDs := make([][]string, 0, len(pool.prospectiveInstanceTypes))
		for _, instanceType := range pool.prospectiveInstanceTypes {
			var instanceTypeIDs []string
			for _, offering := range instanceType.prospectiveOfferings {
				instanceTypeIDs = append(instanceTypeIDs, offering.nodeGroup.Id())
			}
			poolIDs = append(poolIDs, instanceTypeIDs)
		}
		result = append(result, poolIDs)
	}
	return result
}

// normalizeMIGIDs sorts MIG IDs within instance types, then instance types within pools,
// then pools, so that they can be compared regardless of the (unspecified) order of pools,
// instance types and offerings.
func normalizeMIGIDs(pools [][][]string) [][][]string {
	normalized := make([][][]string, 0, len(pools))
	for _, instanceTypes := range pools {
		normalizedPool := make([][]string, 0, len(instanceTypes))
		for _, ids := range instanceTypes {
			normalizedPool = append(normalizedPool, slices.Sorted(slices.Values(ids)))
		}
		slices.SortFunc(normalizedPool, slices.Compare)
		normalized = append(normalized, normalizedPool)
	}
	slices.SortFunc(normalized, func(a, b [][]string) int { return slices.CompareFunc(a, b, slices.Compare) })
	return normalized
}

func TestBucketNodeGroups(t *testing.T) {
	defaultA := newTestMIG("default-pool", "zone-a")
	defaultB := newTestMIG("default-pool", "zone-b")
	gpuA := newTestMIG("gpu-pool", "zone-a", gpuTaint)
	gpuB := newTestMIG("gpu-pool", "zone-b", gpuTaint)
	computeClass := newTestComputeClass("ccc", []string{"ccc-pool", "ccc-gpu-pool"}, []string{"ccc-fallback-pool"})
	cccA := newTestComputeClassMIG("ccc-pool", "zone-a", "ccc")
	cccB := newTestComputeClassMIG("ccc-pool", "zone-b", "ccc")
	cccFallback := newTestComputeClassMIG("ccc-fallback-pool", "zone-a", "ccc")
	cccGPU := newTestComputeClassMIG("ccc-gpu-pool", "zone-a", "ccc", gpuTaint)

	nilTemplates := buildTestNodeInfos(defaultA)
	nilTemplates[defaultB.Id()] = nil
	nodelessTemplates := buildTestNodeInfos(defaultA)
	nodelessTemplates[defaultB.Id()] = framework.NewNodeInfo(nil, nil)

	testCases := []struct {
		name       string
		nodeGroups []cloudprovider.NodeGroup
		nodeInfos  map[string]*framework.NodeInfo
		want       [][][]string
	}{
		{
			name: "no_node_groups",
		},
		{
			name:       "node_groups_are_grouped_into_pools_by_taints",
			nodeGroups: []cloudprovider.NodeGroup{defaultA, gpuA, defaultB, gpuB},
			nodeInfos:  buildTestNodeInfos(defaultA, gpuA, defaultB, gpuB),
			want: [][][]string{
				{{defaultA.Id()}, {defaultB.Id()}},
				{{gpuA.Id()}, {gpuB.Id()}},
			},
		},
		{
			name:       "node_groups_are_grouped_into_pools_by_compute_class_priority",
			nodeGroups: []cloudprovider.NodeGroup{cccA, cccFallback, cccB},
			nodeInfos:  buildTestNodeInfos(cccA, cccFallback, cccB),
			want: [][][]string{
				{{cccA.Id()}, {cccB.Id()}},
				{{cccFallback.Id()}},
			},
		},
		{
			name:       "node_groups_share_a_pool_only_if_both_taints_and_compute_class_priority_are_equal",
			nodeGroups: []cloudprovider.NodeGroup{defaultA, gpuA, cccA, cccGPU, cccB},
			nodeInfos:  buildTestNodeInfos(defaultA, gpuA, cccA, cccGPU, cccB),
			want: [][][]string{
				{{defaultA.Id()}},
				{{gpuA.Id()}},
				{{cccA.Id()}, {cccB.Id()}},
				{{cccGPU.Id()}},
			},
		},
		{
			name:       "node_group_without_template_is_skipped",
			nodeGroups: []cloudprovider.NodeGroup{defaultA, defaultB},
			nodeInfos:  buildTestNodeInfos(defaultA),
			want: [][][]string{
				{{defaultA.Id()}},
			},
		},
		{
			name:       "node_group_with_nil_template_is_skipped",
			nodeGroups: []cloudprovider.NodeGroup{defaultA, defaultB},
			nodeInfos:  nilTemplates,
			want: [][][]string{
				{{defaultA.Id()}},
			},
		},
		{
			name:       "node_group_with_template_without_node_is_skipped",
			nodeGroups: []cloudprovider.NodeGroup{defaultA, defaultB},
			nodeInfos:  nodelessTemplates,
			want: [][][]string{
				{{defaultA.Id()}},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := newTestNodeGroupBucketer(computeClass).BucketNodeGroups(tc.nodeGroups, tc.nodeInfos)
			if diff := cmp.Diff(normalizeMIGIDs(tc.want), normalizeMIGIDs(migIDs(got))); diff != "" {
				t.Errorf("BucketNodeGroups() returned unexpected pools (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBucketNodeGroupsAttachesTemplatesToOfferings(t *testing.T) {
	defaultA := newTestMIG("default-pool", "zone-a")
	gpuA := newTestMIG("gpu-pool", "zone-a", gpuTaint)
	nodeInfos := buildTestNodeInfos(defaultA, gpuA)

	pools := newTestNodeGroupBucketer().BucketNodeGroups([]cloudprovider.NodeGroup{defaultA, gpuA}, nodeInfos)

	offerings := 0
	for _, pool := range pools {
		for _, instanceType := range pool.prospectiveInstanceTypes {
			for _, offering := range instanceType.prospectiveOfferings {
				offerings++
				if want := nodeInfos[offering.nodeGroup.Id()]; offering.nodeInfo != want {
					t.Errorf("BucketNodeGroups() returned offering for node group %s with template %p, want %p", offering.nodeGroup.Id(), offering.nodeInfo, want)
				}
			}
		}
	}
	if offerings != len(nodeInfos) {
		t.Errorf("BucketNodeGroups() returned %d offerings, want %d", offerings, len(nodeInfos))
	}
}

func TestBucketNodeGroupsSetsPoolPriorities(t *testing.T) {
	computeClass := newTestComputeClass("ccc", []string{"ccc-pool"}, []string{"ccc-fallback-pool"})
	defaultA := newTestMIG("default-pool", "zone-a")
	cccA := newTestComputeClassMIG("ccc-pool", "zone-a", "ccc")
	cccB := newTestComputeClassMIG("ccc-pool", "zone-b", "ccc")
	cccFallback := newTestComputeClassMIG("ccc-fallback-pool", "zone-a", "ccc")
	cccOther := newTestComputeClassMIG("ccc-other-pool", "zone-a", "ccc")

	pools := newTestNodeGroupBucketer(computeClass).BucketNodeGroups([]cloudprovider.NodeGroup{defaultA, cccA, cccFallback, cccB, cccOther}, buildTestNodeInfos(defaultA, cccA, cccFallback, cccB, cccOther))

	// The priority of the pool of each MIG, by MIG ID.
	got := make(map[string]*int)
	for _, pool := range pools {
		for _, instanceType := range pool.prospectiveInstanceTypes {
			for _, offering := range instanceType.prospectiveOfferings {
				got[offering.nodeGroup.Id()] = pool.priority
			}
		}
	}
	want := map[string]*int{
		defaultA.Id():    nil,
		cccA.Id():        ptr.To(0),
		cccB.Id():        ptr.To(0),
		cccFallback.Id(): ptr.To(1),
		cccOther.Id():    nil,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("BucketNodeGroups() returned pools with unexpected priorities (-want +got):\n%s", diff)
	}
}

func TestBucketNodeGroupsAppliesInstanceTypeBucketersToEachPool(t *testing.T) {
	defaultA := newTestMIG("default-pool", "zone-a")
	defaultB := newTestMIG("default-pool", "zone-b")
	gpuA := newTestMIG("gpu-pool", "zone-a", gpuTaint)
	gpuB := newTestMIG("gpu-pool", "zone-b", gpuTaint)
	// mergeInstanceTypes moves all offerings that it is given into a single instance type.
	mergeInstanceTypes := func(instanceTypes []ProspectiveInstanceType) []ProspectiveInstanceType {
		var merged ProspectiveInstanceType
		for _, instanceType := range instanceTypes {
			merged.prospectiveOfferings = append(merged.prospectiveOfferings, instanceType.prospectiveOfferings...)
		}
		return []ProspectiveInstanceType{merged}
	}
	bucketer := newTestNodeGroupBucketer()
	bucketer.instanceTypeBucketers = []instanceTypeBucketer{mergeInstanceTypes}

	got := bucketer.BucketNodeGroups([]cloudprovider.NodeGroup{defaultA, gpuA, defaultB, gpuB}, buildTestNodeInfos(defaultA, gpuA, defaultB, gpuB))

	want := [][][]string{
		{{defaultA.Id(), defaultB.Id()}},
		{{gpuA.Id(), gpuB.Id()}},
	}
	if diff := cmp.Diff(normalizeMIGIDs(want), normalizeMIGIDs(migIDs(got))); diff != "" {
		t.Errorf("BucketNodeGroups() returned unexpected pools (-want +got):\n%s", diff)
	}
}
