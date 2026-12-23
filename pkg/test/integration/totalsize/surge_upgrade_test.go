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

package totalsize_test

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/updateinfos/apis/nodemanagement.gke.io/v1alpha1"
)

// TestScaleDownDoesNotCountSurgeNodesTowardsTotalMin reproduces b/571002965.
func TestScaleDownDoesNotCountSurgeNodesTowardsTotalMin(t *testing.T) {
	testConfig := newTestConfig(limitedPoolSpec{
		zones:        []string{zoneA, zoneB},
		nodesPerZone: 2,
		totalMin:     4,
		totalMax:     100,
	}.build(),
		// The surge VM is created outside of CA: don't let CA fix the MIG size
		// before its instance cache sees the VM.
		integration.WithMaxNodeProvisionTime(15*time.Minute),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra, autoscaler := mustSetupAutoscaler(ctx, t, testConfig)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// GKE adds a surge VM in zone A and pairs it with the node to upgrade.
		migA := mustMIG(t, infra, zoneA)
		oldNodes := mustNodesByZone(t, infra)[zoneA]
		if err := infra.Fakes.GceService.ResizeMig(ctx, migA.GceRef(), 3); err != nil {
			t.Fatalf("ResizeMig(%v, 3) failed: %v", migA.GceRef(), err)
		}
		newNodes := mustNodesByZone(t, infra)[zoneA]
		surgeIdx := slices.IndexFunc(newNodes, func(n string) bool { return !slices.Contains(oldNodes, n) })
		if surgeIdx < 0 {
			t.Fatalf("no new node in zone A after ResizeMig, nodes before: %v, after: %v", oldNodes, newNodes)
		}
		upgraded := oldNodes[0]
		updateInfos := infra.Fakes.UpdateInfosClient.NodemanagementV1alpha1().UpdateInfos("")
		if _, err := updateInfos.Create(ctx, &v1alpha1.UpdateInfo{
			ObjectMeta: metav1.ObjectMeta{Name: "surge-upgrade"},
			Spec: v1alpha1.UpdateInfoSpec{
				TargetNode:       upgraded,
				SurgeNode:        newNodes[surgeIdx],
				Type:             "Upgrade",
				ValidUntil:       metav1.NewTime(time.Now().Add(time.Hour)),
				InstanceGroupUrl: migA.Id(),
			},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Create(UpdateInfo) failed: %v", err)
		}
		for range 3 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 5*time.Second)
			waitForDeletionBatches()
		}

		// The upgrade completes: GKE deletes the upgraded node.
		ref := migA.GceRef()
		if err := infra.Fakes.GceService.DeleteInstances(ctx, ref, []gce.GceRef{{Project: ref.Project, Zone: ref.Zone, Name: upgraded}}); err != nil {
			t.Fatalf("DeleteInstances(%s) failed: %v", upgraded, err)
		}
		if err := updateInfos.Delete(ctx, "surge-upgrade", metav1.DeleteOptions{}); err != nil {
			t.Fatalf("Delete(UpdateInfo) failed: %v", err)
		}
		for range 2 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 5*time.Second)
			waitForDeletionBatches()
		}

		if size, perZone := mustPoolSize(ctx, t, infra); size != 4 {
			t.Errorf("node pool size after a surge upgrade = %d %v, want 4 (total min size)", size, perZone)
		}
	})
}
