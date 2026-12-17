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

package pod

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestGetMissingPods(t *testing.T) {
	var p = test.BuildTestPod("p1", 100, 1)
	var p2 = test.BuildTestPod("p2", 200, 2)
	var p3 = test.BuildTestPod("p3", 200, 2, func(p *v1.Pod) { p.Namespace = metav1.NamespaceSystem })

	testCases := []struct {
		desc               string
		unchedulableBefore []*v1.Pod
		unchedulableAfter  []*v1.Pod
		wantMissing        []*v1.Pod
	}{
		{
			desc:               "No missing",
			unchedulableBefore: []*v1.Pod{p, p2, p3},
			unchedulableAfter:  []*v1.Pod{p2, p, p3},
			wantMissing:        []*v1.Pod{},
		},
		{
			desc:               "All missing",
			unchedulableBefore: []*v1.Pod{p, p2, p3},
			unchedulableAfter:  []*v1.Pod{},
			wantMissing:        []*v1.Pod{p, p2, p3},
		},
		{
			desc:               "One missing",
			unchedulableBefore: []*v1.Pod{p, p2, p3},
			unchedulableAfter:  []*v1.Pod{p, p3},
			wantMissing:        []*v1.Pod{p2},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			missing := GetMissingPods(tc.unchedulableBefore, tc.unchedulableAfter)
			if diff := cmp.Diff(tc.wantMissing, missing); diff != "" {
				t.Errorf("GetMissingPods returned unexpected diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPodRequests(t *testing.T) {
	testCases := []struct {
		name string
		pod  *v1.Pod
		want v1.ResourceList
	}{
		{
			name: "shrunk container with stale pod-level status memory uses pod-level status",
			pod:  shrunkContainer(),
			want: resList("500m", "4Gi"),
		},
		{
			name: "pod-level shrink keeps higher pod status requests",
			pod: podLevel(resList("500m", "1Gi"), resList("500m", "2Gi"), func(p *v1.Pod) {
				p.Status.AllocatedResources = resList("500m", "1Gi")
			}),
			want: resList("500m", "2Gi"),
		},
		{
			name: "pod-level infeasible resize ignores unallocated spec increase",
			pod:  podLevel(resList("4", "8Gi"), resList("1", "2Gi"), withResizePending(v1.PodReasonInfeasible)),
			want: resList("1", "2Gi"),
		},
		{
			name: "pod-level deferred resize increase uses higher spec requests",
			pod:  podLevel(resList("4", "8Gi"), resList("1", "2Gi"), withResizePending(v1.PodReasonDeferred)),
			want: resList("4", "8Gi"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := PodRequests(tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("PodRequests(%q) mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestIsSchedulingGated(t *testing.T) {
	now := metav1.Now()
	testCases := []struct {
		desc string
		pod  *v1.Pod
		want bool
	}{
		{
			desc: "nil pod",
			pod:  nil,
			want: false,
		},
		{
			desc: "pending pod without scheduling gates or PodScheduled condition",
			pod:  &v1.Pod{},
			want: false,
		},
		{
			desc: "pending pod with scheduling gates and no condition",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					SchedulingGates: []v1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
				},
			},
			want: true,
		},
		{
			desc: "pending pod with scheduling gates and SchedulingGated condition",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					SchedulingGates: []v1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
				},
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionFalse,
							Reason: v1.PodReasonSchedulingGated,
						},
					},
				},
			},
			want: true,
		},
		{
			desc: "pending pod with gates removed while condition reason is still SchedulingGated",
			pod: &v1.Pod{
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionFalse,
							Reason: v1.PodReasonSchedulingGated,
						},
					},
				},
			},
			want: true,
		},
		{
			desc: "pending pod with gates removed and condition reason Unschedulable",
			pod: &v1.Pod{
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionFalse,
							Reason: v1.PodReasonUnschedulable,
						},
					},
				},
			},
			want: false,
		},
		{
			desc: "pending pod with ConditionTrue and SchedulingGated reason",
			pod: &v1.Pod{
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionTrue,
							Reason: v1.PodReasonSchedulingGated,
						},
					},
				},
			},
			want: false,
		},
		{
			desc: "scheduled pod with scheduling gates or SchedulingGated condition",
			pod: &v1.Pod{
				Spec: v1.PodSpec{
					NodeName:        "node-1",
					SchedulingGates: []v1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
				},
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionFalse,
							Reason: v1.PodReasonSchedulingGated,
						},
					},
				},
			},
			want: false,
		},
		{
			desc: "terminating pod with scheduling gates or SchedulingGated condition",
			pod: &v1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					DeletionTimestamp: &now,
				},
				Spec: v1.PodSpec{
					SchedulingGates: []v1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}},
				},
				Status: v1.PodStatus{
					Conditions: []v1.PodCondition{
						{
							Type:   v1.PodScheduled,
							Status: v1.ConditionFalse,
							Reason: v1.PodReasonSchedulingGated,
						},
					},
				},
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			if got := IsSchedulingGated(tc.pod); got != tc.want {
				t.Errorf("IsSchedulingGated(%q) = %t, want %t", tc.desc, got, tc.want)
			}
		})
	}
}

func resList(cpu, memory string) v1.ResourceList {
	return v1.ResourceList{
		v1.ResourceCPU:    resource.MustParse(cpu),
		v1.ResourceMemory: resource.MustParse(memory),
	}
}

func shrunkContainer() *v1.Pod {
	return &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name:      "app",
					Resources: v1.ResourceRequirements{Requests: resList("500m", "1Gi")},
				},
			},
		},
		Status: v1.PodStatus{
			ContainerStatuses: []v1.ContainerStatus{
				{
					Name:               "app",
					AllocatedResources: resList("500m", "1Gi"),
					Resources:          &v1.ResourceRequirements{Requests: resList("500m", "1Gi")},
				},
			},
			AllocatedResources: resList("500m", "1Gi"),
			Resources:          &v1.ResourceRequirements{Requests: resList("500m", "4Gi")},
		},
	}
}

func podLevel(specReqs, statusReqs v1.ResourceList, mutate ...func(*v1.Pod)) *v1.Pod {
	p := &v1.Pod{
		Spec: v1.PodSpec{
			Resources:  &v1.ResourceRequirements{Requests: specReqs},
			Containers: []v1.Container{{Name: "app"}},
		},
		Status: v1.PodStatus{
			AllocatedResources: statusReqs,
			Resources:          &v1.ResourceRequirements{Requests: statusReqs},
		},
	}
	for _, fn := range mutate {
		fn(p)
	}
	return p
}

func withResizePending(reason string) func(*v1.Pod) {
	return func(p *v1.Pod) {
		p.Status.Conditions = append(p.Status.Conditions, v1.PodCondition{
			Type:   v1.PodResizePending,
			Status: v1.ConditionTrue,
			Reason: reason,
		})
	}
}
