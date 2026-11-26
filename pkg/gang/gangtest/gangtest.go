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

// Package gangtest provides helpers for tests involving gang-scheduled pods.
package gangtest

import (
	apiv1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// NewPodGroupReader returns a client serving the given PodGroups.
func NewPodGroupReader(podGroups ...*schedulingv1beta1.PodGroup) client.Client {
	builder := fake.NewClientBuilder().WithScheme(scheme.Scheme)
	for _, podGroup := range podGroups {
		builder = builder.WithObjects(podGroup)
	}
	return builder.Build()
}

// NewGangPodGroup returns a PodGroup in the default namespace with the gang
// scheduling policy and the given minCount.
func NewGangPodGroup(name string, minCount int32) *schedulingv1beta1.PodGroup {
	return &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: schedulingv1beta1.PodGroupSpec{SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
			Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: minCount},
		}},
	}
}

// InPodGroup makes the pod a member of the named PodGroup.
func InPodGroup(name string) func(*apiv1.Pod) {
	return func(pod *apiv1.Pod) {
		pod.Spec.SchedulingGroup = &apiv1.PodSchedulingGroup{PodGroupName: &name}
	}
}
