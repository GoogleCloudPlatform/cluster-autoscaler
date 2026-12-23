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

// Package totalsize_test contains Big Unit Tests for multi-zonal node pools
// with total size limits.
package totalsize_test

import (
	"context"
	"sort"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/api/container/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	config "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	zoneA = "us-central1-a"
	zoneB = "us-central1-b"
	zoneC = "us-central1-c"

	// productionBatcherInterval mirrors --node-deletion-batcher-interval.
	productionBatcherInterval = 5 * time.Second
)

// limitedPoolSpec describes a node pool with total size limits only.
type limitedPoolSpec struct {
	zones        []string
	nodesPerZone int64
	totalMin     int64
	totalMax     int64
}

func (s limitedPoolSpec) build() *container.NodePool {
	np := integration.DefaultNodePool(
		integration.WithNodePoolMachineType("n1-standard-2"),
		integration.WithNodePoolSize(s.nodesPerZone),
		integration.WithNodePoolLocations(s.zones...),
	)
	np.Autoscaling.MinNodeCount = 0
	np.Autoscaling.MaxNodeCount = 0
	np.Autoscaling.TotalMinNodeCount = s.totalMin
	np.Autoscaling.TotalMaxNodeCount = s.totalMax
	return np
}

// newTestConfig uses the production values of the flags relevant for total
// size limits.
func newTestConfig(np *container.NodePool, overrides ...integration.Option[*config.AutoscalingOptions]) *integration.TestConfig {
	defaults := []integration.Option[*config.AutoscalingOptions]{
		integration.WithBalanceSimilarNodeGroups(),
		integration.WithNodeDeletionBatcherInterval(productionBatcherInterval),
		integration.WithEnforceNodeGroupMinSize(false),
		integration.WithScaleDownUnneededTime(time.Second),
	}
	return integration.NewTestConfig().
		WithOverrides(append(defaults, overrides...)...).
		WithNodePools(np)
}

func mustSetupAutoscaler(ctx context.Context, t *testing.T, testConfig *integration.TestConfig) (*integration.TestInfrastructure, core.Autoscaler) {
	t.Helper()
	infra := integration.SetupInfrastructure(ctx, t)
	autoscaler, err := integration.SetupAutoscaler(ctx, t, testConfig, infra)
	if err != nil {
		t.Fatalf("integration.SetupAutoscaler() failed: %v", err)
	}
	return infra, autoscaler
}

// waitForDeletionBatches lets the node deletions batched so far happen.
func waitForDeletionBatches() {
	time.Sleep(productionBatcherInterval + time.Second)
	synctest.Wait()
}

// mustPoolSize returns the target size of the node pool in fake GCE, in total
// and per zone.
func mustPoolSize(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure) (int, map[string]int64) {
	t.Helper()
	perZone := map[string]int64{}
	total := 0
	for _, mig := range infra.GkeCache.GetMigs() {
		size, err := infra.Fakes.GceService.FetchMigTargetSize(ctx, mig.GceRef())
		if err != nil {
			t.Fatalf("FetchMigTargetSize(%v) failed: %v", mig.GceRef(), err)
		}
		perZone[mig.GceRef().Zone] += size
		total += int(size)
	}
	return total, perZone
}

func mustMIG(t *testing.T, infra *integration.TestInfrastructure, zone string) gce.Mig {
	t.Helper()
	for _, mig := range infra.GkeCache.GetMigs() {
		if mig.GceRef().Zone == zone {
			return mig
		}
	}
	t.Fatalf("no MIG in zone %s", zone)
	return nil
}

func mustNodesByZone(t *testing.T, infra *integration.TestInfrastructure) map[string][]string {
	t.Helper()
	byZone := map[string][]string{}
	for _, node := range infra.Fakes.K8s.Nodes().Items {
		ref, err := gce.GceRefFromProviderId(node.Spec.ProviderID)
		if err != nil {
			t.Fatalf("GceRefFromProviderId(%q) failed: %v", node.Spec.ProviderID, err)
		}
		byZone[ref.Zone] = append(byZone[ref.Zone], node.Name)
	}
	for _, names := range byZone {
		sort.Strings(names)
	}
	return byZone
}

// mustAddBlockingPod runs a pod without a controller on the node, which blocks the
// scale-down of the node.
func mustAddBlockingPod(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, name, node string) {
	t.Helper()
	pod := test.BuildTestPod(name, 1500, 0)
	pod.Spec.NodeName = node
	if _, err := infra.Fakes.KubeClient.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create(pod %s) failed: %v", name, err)
	}
}
