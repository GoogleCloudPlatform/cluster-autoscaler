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
	"fmt"
	"strconv"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	cccfake "github.com/googlecloudplatform/compute-class-api/client/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

// PrependComputeClassUpdate makes the fake clientset treat ComputeClass
// updates the way the API server does: every update gets a new resourceVersion,
// and a status update leaves the spec unchanged. The CCC lister caches CRDs by
// resourceVersion, so without it the autoscaler never sees updated objects.
//
// The reactor only adjusts the object in the action, the default object
// reaction then stores it.
func PrependComputeClassUpdate(client *cccfake.Clientset) {
	client.PrependReactor("update", "computeclasses", func(action clienttesting.Action) (bool, runtime.Object, error) {
		updated, ok := action.(clienttesting.UpdateAction).GetObject().(*cccv1.ComputeClass)
		if !ok {
			return false, nil, nil
		}
		obj, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), updated.Name, metav1.GetOptions{})
		if err != nil {
			return true, nil, err
		}
		current := obj.(*cccv1.ComputeClass)
		version := 0
		if current.ResourceVersion != "" {
			if version, err = strconv.Atoi(current.ResourceVersion); err != nil {
				return true, nil, fmt.Errorf("ComputeClass %q has non-numeric resourceVersion: %v", updated.Name, err)
			}
		}
		updated.ResourceVersion = strconv.Itoa(version + 1)
		if action.GetSubresource() == "status" {
			updated.Spec = current.Spec
		}
		return false, nil, nil
	})
}
