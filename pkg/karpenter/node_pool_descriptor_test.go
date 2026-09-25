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
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// offeringWithTaints returns an offering whose template node has the given taints.
func offeringWithTaints(taints ...apiv1.Taint) ProspectiveOffering {
	node := test.BuildTestNode("template", 4000, 16*1024*1024*1024)
	node.Spec.Taints = taints
	return ProspectiveOffering{nodeInfo: framework.NewTestNodeInfo(node)}
}

// formatPriority returns the index of a ComputeClass priority group as text,
// or "no-priority" if priority is nil.
func formatPriority(priority *int) string {
	if priority == nil {
		return "no-priority"
	}
	return strconv.Itoa(*priority)
}

func TestNewNodePoolDescriptor(t *testing.T) {
	testCases := []struct {
		name         string
		taints       []apiv1.Taint
		computeClass string
		priority     *int
		want         nodePoolDescriptor
	}{
		{
			name: "no_taints_and_no_compute_class",
			want: nodePoolDescriptor{},
		},
		{
			name:         "compute_class_priority_without_taints",
			computeClass: "ccc",
			priority:     ptr.To(0),
			want: nodePoolDescriptor{
				computeClass: "ccc",
				priority:     0,
				hasPriority:  true,
			},
		},
		{
			name:         "compute_class_without_a_satisfied_priority",
			computeClass: "ccc",
			want: nodePoolDescriptor{
				computeClass: "ccc",
			},
		},
		{
			name:         "taints_and_compute_class_priority",
			taints:       []apiv1.Taint{gpuTaint, spotTaint},
			computeClass: "ccc",
			priority:     ptr.To(1),
			want: nodePoolDescriptor{
				taints:       `"cloud.google.com/gke-spot"="true":"NoSchedule","nvidia.com/gpu"="present":"NoSchedule"`,
				computeClass: "ccc",
				priority:     1,
				hasPriority:  true,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			offering := offeringWithTaints(tc.taints...)
			offering.computeClass, offering.priority = tc.computeClass, tc.priority
			got := newNodePoolDescriptor(offering)
			if diff := cmp.Diff(tc.want, got, cmp.AllowUnexported(nodePoolDescriptor{})); diff != "" {
				t.Errorf("newNodePoolDescriptor() mismatch for taints %+v and priority %s of ComputeClass %q (-want +got):\n%s", tc.taints, formatPriority(tc.priority), tc.computeClass, diff)
			}
		})
	}
}

func TestNodePoolDescriptorEquality(t *testing.T) {
	gpuOtherValueTaint := apiv1.Taint{Key: gpuTaint.Key, Value: "other", Effect: gpuTaint.Effect}
	gpuPreferTaint := apiv1.Taint{Key: gpuTaint.Key, Value: gpuTaint.Value, Effect: apiv1.TaintEffectPreferNoSchedule}

	type offeringSpec struct {
		taints       []apiv1.Taint
		computeClass string
		priority     *int
	}
	toOffering := func(spec offeringSpec) ProspectiveOffering {
		offering := offeringWithTaints(spec.taints...)
		offering.computeClass, offering.priority = spec.computeClass, spec.priority
		return offering
	}

	testCases := []struct {
		name      string
		a, b      offeringSpec
		wantEqual bool
	}{
		{
			name:      "no_taints_and_no_compute_class",
			wantEqual: true,
		},
		{
			name:      "equal_taints",
			a:         offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			b:         offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			wantEqual: true,
		},
		{
			name:      "equal_taints_in_different_order",
			a:         offeringSpec{taints: []apiv1.Taint{gpuTaint, spotTaint}},
			b:         offeringSpec{taints: []apiv1.Taint{spotTaint, gpuTaint}},
			wantEqual: true,
		},
		{
			name: "tainted_and_untainted",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}},
		},
		{
			name: "different_taint_keys",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			b:    offeringSpec{taints: []apiv1.Taint{spotTaint}},
		},
		{
			name: "different_taint_values",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			b:    offeringSpec{taints: []apiv1.Taint{gpuOtherValueTaint}},
		},
		{
			name: "different_taint_effects",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			b:    offeringSpec{taints: []apiv1.Taint{gpuPreferTaint}},
		},
		{
			name: "subset_of_taints",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}},
			b:    offeringSpec{taints: []apiv1.Taint{gpuTaint, spotTaint}},
		},
		{
			name:      "same_priority_of_the_same_compute_class",
			a:         offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
			b:         offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
			wantEqual: true,
		},
		{
			name: "different_priorities_of_the_same_compute_class",
			a:    offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
			b:    offeringSpec{computeClass: "class-a", priority: ptr.To(1)},
		},
		{
			name: "same_priority_index_of_different_compute_classes",
			a:    offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
			b:    offeringSpec{computeClass: "class-b", priority: ptr.To(0)},
		},
		{
			name: "with_and_without_compute_class",
			a:    offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
		},
		{
			name:      "no_priority_of_the_same_compute_class",
			a:         offeringSpec{computeClass: "class-a"},
			b:         offeringSpec{computeClass: "class-a"},
			wantEqual: true,
		},
		{
			name: "with_and_without_priority_of_the_same_compute_class",
			a:    offeringSpec{computeClass: "class-a", priority: ptr.To(0)},
			b:    offeringSpec{computeClass: "class-a"},
		},
		{
			name: "no_priority_of_different_compute_classes",
			a:    offeringSpec{computeClass: "class-a"},
			b:    offeringSpec{computeClass: "class-b"},
		},
		{
			name: "same_compute_class_and_priority_with_different_taints",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}, computeClass: "class-a", priority: ptr.To(0)},
			b:    offeringSpec{taints: []apiv1.Taint{spotTaint}, computeClass: "class-a", priority: ptr.To(0)},
		},
		{
			name: "same_taints_with_different_compute_class_priority",
			a:    offeringSpec{taints: []apiv1.Taint{gpuTaint}, computeClass: "class-a", priority: ptr.To(0)},
			b:    offeringSpec{taints: []apiv1.Taint{gpuTaint}, computeClass: "class-a", priority: ptr.To(1)},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			descriptorA := newNodePoolDescriptor(toOffering(tc.a))
			descriptorB := newNodePoolDescriptor(toOffering(tc.b))
			if gotEqual := descriptorA == descriptorB; gotEqual != tc.wantEqual {
				t.Errorf("newNodePoolDescriptor() for %q returned %+v and %+v, want equal descriptors: %t", tc.name, descriptorA, descriptorB, tc.wantEqual)
			}
		})
	}
}

func TestComputeClassPriority(t *testing.T) {
	computeClass := newTestComputeClass("ccc", []string{"first-pool"}, []string{"second-pool"})
	withoutPriorities := newTestComputeClass("no-priorities")
	// Priorities with the same priorityScore make up one rule group.
	scored := crd.NewTestCrd(crd.WithLabel(gkelabels.ComputeClassLabel), crd.WithName("scored"), crd.WithGroupedRules([][]rules.Rule{
		{
			rules.NewRule(rules.WithNodePoolsRule([]string{"high-score-pool"})),
			rules.NewRule(rules.WithNodePoolsRule([]string{"other-high-score-pool"})),
		},
		{
			rules.NewRule(rules.WithNodePoolsRule([]string{"low-score-pool"})),
		},
	}))
	bucketer := newTestNodeGroupBucketer(computeClass, withoutPriorities, scored)

	testCases := []struct {
		name             string
		mig              *gke.GkeMig
		wantComputeClass string
		wantPriority     *int
	}{
		{
			name: "no_compute_class",
			mig:  newTestMIG("first-pool", "zone-a"),
		},
		{
			name:             "first_priority",
			mig:              newTestComputeClassMIG("first-pool", "zone-a", "ccc"),
			wantComputeClass: "ccc",
			wantPriority:     ptr.To(0),
		},
		{
			name:             "later_priority",
			mig:              newTestComputeClassMIG("second-pool", "zone-a", "ccc"),
			wantComputeClass: "ccc",
			wantPriority:     ptr.To(1),
		},
		{
			name:             "no_satisfied_priority",
			mig:              newTestComputeClassMIG("other-pool", "zone-a", "ccc"),
			wantComputeClass: "ccc",
		},
		{
			name:             "compute_class_without_priorities",
			mig:              newTestComputeClassMIG("first-pool", "zone-a", "no-priorities"),
			wantComputeClass: "no-priorities",
		},
		{
			name:             "priority_with_the_highest_priority_score",
			mig:              newTestComputeClassMIG("high-score-pool", "zone-a", "scored"),
			wantComputeClass: "scored",
			wantPriority:     ptr.To(0),
		},
		{
			name:             "another_priority_with_the_same_priority_score",
			mig:              newTestComputeClassMIG("other-high-score-pool", "zone-a", "scored"),
			wantComputeClass: "scored",
			wantPriority:     ptr.To(0),
		},
		{
			name:             "priority_with_a_lower_priority_score",
			mig:              newTestComputeClassMIG("low-score-pool", "zone-a", "scored"),
			wantComputeClass: "scored",
			wantPriority:     ptr.To(1),
		},
		{
			name:             "compute_class_that_does_not_exist",
			mig:              newTestComputeClassMIG("first-pool", "zone-a", "missing"),
			wantComputeClass: "missing",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotComputeClass, gotPriority := bucketer.computeClassPriority(tc.mig)
			if gotComputeClass != tc.wantComputeClass || !cmp.Equal(gotPriority, tc.wantPriority) {
				t.Errorf("computeClassPriority() = (%q, %s) for a MIG of node pool %s with labels %v, want (%q, %s)", gotComputeClass, formatPriority(gotPriority), tc.mig.NodePoolName(), tc.mig.Spec().Labels, tc.wantComputeClass, formatPriority(tc.wantPriority))
			}
		})
	}
}

func TestTaintsKey(t *testing.T) {
	batchTaint := apiv1.Taint{Key: "dedicated", Value: "batch", Effect: apiv1.TaintEffectNoExecute}
	batchTaintWithTime := batchTaint
	batchTaintWithTime.TimeAdded = &metav1.Time{Time: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)}

	testCases := []struct {
		name   string
		taints []apiv1.Taint
		want   string
	}{
		{
			name:   "nil_taints",
			taints: nil,
			want:   "",
		},
		{
			name:   "empty_taints",
			taints: []apiv1.Taint{},
			want:   "",
		},
		{
			name:   "single_taint",
			taints: []apiv1.Taint{batchTaint},
			want:   `"dedicated"="batch":"NoExecute"`,
		},
		{
			name:   "taints_are_sorted",
			taints: []apiv1.Taint{gpuTaint, batchTaint},
			want:   `"dedicated"="batch":"NoExecute","nvidia.com/gpu"="present":"NoSchedule"`,
		},
		{
			name:   "time_added_is_ignored",
			taints: []apiv1.Taint{batchTaintWithTime},
			want:   `"dedicated"="batch":"NoExecute"`,
		},
		{
			name:   "duplicates_are_removed",
			taints: []apiv1.Taint{batchTaint, gpuTaint, batchTaint},
			want:   `"dedicated"="batch":"NoExecute","nvidia.com/gpu"="present":"NoSchedule"`,
		},
		{
			name:   "fields_are_quoted",
			taints: []apiv1.Taint{{Key: "a,b", Value: "c=d", Effect: `e:"f"`}},
			want:   `"a,b"="c=d":"e:\"f\""`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := taintsKey(tc.taints); got != tc.want {
				t.Errorf("taintsKey(%+v) = %#q, want %#q", tc.taints, got, tc.want)
			}
		})
	}
}
