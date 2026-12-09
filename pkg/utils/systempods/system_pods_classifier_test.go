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

package systempods

import (
	"testing"

	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestSystemPodsClassifier(t *testing.T) {
	classifier := NewClassifier([]string{"kube-system"})
	tests := []struct {
		name string
		pod  *v1.Pod
		want bool
	}{
		{
			name: "system pod",
			pod:  test.BuildTestPod("p1", 200, 2, func(p *v1.Pod) { p.Namespace = "kube-system" }),
			want: true,
		},
		{
			name: "user pod",
			pod:  test.BuildTestPod("p2", 200, 2, func(p *v1.Pod) { p.Namespace = "default" }),
			want: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifier.IsSystemPod(tc.pod); got != tc.want {
				t.Errorf("IsSystemPod: want %v, got %v", tc.want, got)
			}
		})
	}
}

func TestIsUserWorkload(t *testing.T) {
	singleTenant := NewClassifier([]string{"kube-system"})
	multitenant := NewMultitenantClassifier([]string{"kube-system"})
	tests := []struct {
		name       string
		classifier Classifier
		pod        *v1.Pod
		want       bool
	}{
		{
			name:       "user_pod",
			classifier: singleTenant,
			pod:        test.BuildTestPod("p1", 200, 2, test.WithNamespace("default")),
			want:       true,
		},
		{
			name:       "system_pod",
			classifier: singleTenant,
			pod:        test.BuildTestPod("p2", 200, 2, test.WithNamespace("kube-system")),
			want:       false,
		},
		{
			name:       "user_daemonset_pod",
			classifier: singleTenant,
			pod:        test.BuildTestPod("p3", 200, 2, test.WithNamespace("default"), test.WithDSController()),
			want:       false,
		},
		{
			name:       "system_daemonset_pod",
			classifier: singleTenant,
			pod:        test.BuildTestPod("p4", 200, 2, test.WithNamespace("kube-system"), test.WithDSController()),
			want:       false,
		},
		{
			name:       "daemonset_annotation_true",
			classifier: singleTenant,
			pod: test.BuildTestPod("p5", 200, 2, test.WithNamespace("default"), func(p *v1.Pod) {
				p.Annotations = map[string]string{pod.DaemonSetPodAnnotationKey: "true"}
			}),
			want: false,
		},
		{
			name:       "daemonset_annotation_false",
			classifier: singleTenant,
			pod: test.BuildTestPod("p6", 200, 2, test.WithNamespace("default"), func(p *v1.Pod) {
				p.Annotations = map[string]string{pod.DaemonSetPodAnnotationKey: "false"}
			}),
			want: true,
		},
		{
			name:       "tenant_user_pod",
			classifier: multitenant,
			pod:        test.BuildTestPod("p7", 200, 2, test.WithNamespace("t1234-abc-workloads")),
			want:       true,
		},
		{
			name:       "tenant_system_pod",
			classifier: multitenant,
			pod:        test.BuildTestPod("p8", 200, 2, test.WithNamespace("t1234-abc-system")),
			want:       false,
		},
		{
			name:       "tenant_user_daemonset_pod",
			classifier: multitenant,
			pod:        test.BuildTestPod("p9", 200, 2, test.WithNamespace("t1234-abc-workloads"), test.WithDSController()),
			want:       false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsUserWorkload(tc.pod, tc.classifier); got != tc.want {
				t.Errorf("IsUserWorkload(%s/%s) = %v, want %v", tc.pod.Namespace, tc.pod.Name, got, tc.want)
			}
		})
	}
}
