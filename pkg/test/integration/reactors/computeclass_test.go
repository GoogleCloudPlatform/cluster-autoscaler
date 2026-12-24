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

package reactors

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	cccfake "github.com/googlecloudplatform/compute-class-api/client/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPrependComputeClassUpdateStatus(t *testing.T) {
	tests := map[string]struct {
		resourceVersion string
		wantVersion     string
	}{
		"BumpsResourceVersion": {
			resourceVersion: "1",
			wantVersion:     "2",
		},
		"UnsetResourceVersion": {
			wantVersion: "1",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			stored := &cccv1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{Name: "test-ccc", ResourceVersion: tc.resourceVersion},
				Spec:       cccv1.ComputeClassSpec{NodePoolAutoCreation: &cccv1.NodePoolAutoCreation{Enabled: true}},
			}
			clientset := cccfake.NewSimpleClientset(stored)
			PrependComputeClassUpdate(clientset)
			client := clientset.CloudV1().ComputeClasses()

			updated := &cccv1.ComputeClass{
				ObjectMeta: stored.ObjectMeta,
				Status:     cccv1.ComputeClassStatus{Conditions: []metav1.Condition{{Type: "Health"}}},
			}
			if _, err := client.UpdateStatus(t.Context(), updated, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("UpdateStatus(%q) returned error: %v", updated.Name, err)
			}

			got, err := client.Get(t.Context(), updated.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Get(%q) returned error: %v", updated.Name, err)
			}
			want := stored.DeepCopy()
			want.ResourceVersion = tc.wantVersion
			want.Status = updated.Status
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("ComputeClass after UpdateStatus(%q) diff (-want +got):\n%s", updated.Name, diff)
			}
		})
	}
}

func TestPrependComputeClassUpdate(t *testing.T) {
	clientset := cccfake.NewSimpleClientset(&cccv1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "test-ccc", ResourceVersion: "1"},
	})
	PrependComputeClassUpdate(clientset)
	client := clientset.CloudV1().ComputeClasses()

	updated := &cccv1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "test-ccc", ResourceVersion: "1"},
		Spec:       cccv1.ComputeClassSpec{NodePoolAutoCreation: &cccv1.NodePoolAutoCreation{Enabled: true}},
	}
	if _, err := client.Update(t.Context(), updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Update(%q) returned error: %v", updated.Name, err)
	}

	got, err := client.Get(t.Context(), updated.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get(%q) returned error: %v", updated.Name, err)
	}
	want := updated.DeepCopy()
	want.ResourceVersion = "2"
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("ComputeClass after Update(%q) diff (-want +got):\n%s", updated.Name, diff)
	}
}
