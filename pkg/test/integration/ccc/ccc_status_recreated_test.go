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

package ccc_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

// TestCCCStatusRecreated verifies that a ComputeClass deleted and recreated
// under the same name starts from a fresh status, instead of inheriting the
// scaling history CA collected for the old object.
func TestCCCStatusRecreated(t *testing.T) {
	ccBuilder := ccc.NewComputeClassBuilder("my-ccc").
		WithPriorities(v1.Priority{
			Nodepools: []string{"default-pool"},
		})
	oldCC := ccBuilder.Build()
	oldCC.UID = "old-uid"

	nodePool := integration.EmptyNodePool("default-pool").
		WithMachineType("n1-standard-1").
		WithSize(3).
		WithMin(1).
		WithLocations("us-central1-b").
		WithCCCLabel("my-ccc").
		Build()

	testConfig := integration.NewTestConfig().
		WithNodePools(nodePool).
		WithCccCrds(oldCC).
		WithOverrides(
			integration.WithScaleDownUnneededTime(time.Second),
			integration.WithEnhancedCrdStatusReporting(true),
		)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		infra := integration.SetupInfrastructure(ctx, t)

		autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
		assert.NoError(t, err)
		defer integration_synctest.TearDown(cancel)

		// Consolidate 2 of the 3 nodes, so that the old ComputeClass has a
		// scaling history.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 0)
		time.Sleep(5 * time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 0)
		var remainingNodes *apiv1.NodeList
		for i := 0; i < 10; i++ {
			time.Sleep(5 * time.Second)
			remainingNodes, err = infra.Fakes.KubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
			assert.NoError(t, err)
			if len(remainingNodes.Items) == 1 {
				break
			}
		}
		assert.Len(t, remainingNodes.Items, 1, "Expected node pool to scale down to min size 1")
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 0)
		time.Sleep(35 * time.Second)

		got, err := infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, "my-ccc", metav1.GetOptions{})
		assert.NoError(t, err)
		if assert.NotEmpty(t, got.Status.PriorityStatuses) && assert.NotNil(t, got.Status.PriorityStatuses[0].ScalingEventsHistory) {
			assert.Equal(t, 2, *got.Status.PriorityStatuses[0].ScalingEventsHistory.ConsolidatedNodesCount)
		}

		// Recreate the ComputeClass under the same name.
		assert.NoError(t, infra.Fakes.CccClient.CloudV1().ComputeClasses().Delete(ctx, "my-ccc", metav1.DeleteOptions{}))
		newCC := ccBuilder.Build()
		newCC.UID = "new-uid"
		_, err = infra.Fakes.CccClient.CloudV1().ComputeClasses().Create(ctx, newCC, metav1.CreateOptions{})
		assert.NoError(t, err)
		synctest.Wait()

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 0)
		time.Sleep(35 * time.Second)

		got, err = infra.Fakes.CccClient.CloudV1().ComputeClasses().Get(ctx, "my-ccc", metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, newCC.UID, got.UID)
		// The new object gets a status, but none of the old object's history.
		if assert.NotEmpty(t, got.Status.PriorityStatuses, "expected CA to report a status for the recreated ComputeClass") {
			history := got.Status.PriorityStatuses[0].ScalingEventsHistory
			if history != nil {
				assert.Nil(t, history.ConsolidatedNodesCount, "recreated ComputeClass inherited the old consolidation count")
			}
		}
	})
}
