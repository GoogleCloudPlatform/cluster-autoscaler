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

// Package zonaloutage contains in-memory Big Unit Tests covering Cluster
// Autoscaler behavior during GCE zonal outages.
package zonaloutage

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	zoneA = "us-central1-a"
	zoneB = "us-central1-b"
	zoneC = "us-central1-c"

	defaultRegionalPoolName = "default-pool"
)

var zones = []string{zoneA, zoneB, zoneC}

func regionalBalancedTestConfig(extraOverrides ...integration.Option[*options.AutoscalingOptions]) *integration.TestConfig {
	// Match the GKE production flag --ok-total-unready-count=3.
	overrides := append([]integration.Option[*options.AutoscalingOptions]{
		integration.WithBalanceSimilarNodeGroups(),
	}, extraOverrides...)
	return integration.NewTestConfig().
		WithOkTotalUnreadyCount(3).
		WithNodePools(integration.DefaultNodePool(
			integration.WithNodePoolName(defaultRegionalPoolName),
			integration.WithNodePoolMachineType("n1-standard-4"),
			integration.WithNodePoolSize(0),
			integration.WithNodePoolMax(10),
			integration.WithNodePoolLocations(zones...),
			integration.WithNodePoolLocationPolicy("BALANCED"),
		)).
		WithOverrides(overrides...)
}

func zonalGCERef(migName, zone string) gce.GceRef {
	return gce.GceRef{
		Project: integration.DefaultProject(),
		Zone:    zone,
		Name:    migName,
	}
}

func resizeRegionalPoolMIGs(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, sizes map[string]int64) {
	t.Helper()
	for zone, size := range sizes {
		ref := zonalGCERef(defaultRegionalPoolName, zone)
		if err := infra.Fakes.GceService.ResizeMig(ctx, ref, size); err != nil {
			t.Fatalf("ResizeMig(%v, %d) failed: %v", ref, size, err)
		}
	}
}

func fillNodesInZones(infra *integration.TestInfrastructure, targetZones []string, cpuMillis int64) {
	for i, node := range infra.Fakes.K8s.Nodes().Items {
		zone := node.Labels[apiv1.LabelTopologyZone]
		if !slices.Contains(targetZones, zone) {
			continue
		}
		fillerPod := test.BuildTestPod(fmt.Sprintf("filler-pod-%d", i), cpuMillis, 0)
		fillerPod.Spec.NodeName = node.Name
		infra.Fakes.K8s.AddPod(fillerPod)
	}
}

func addUnschedulablePods(infra *integration.TestInfrastructure, count int, cpuMillis int64) {
	for i := range count {
		p := test.BuildTestPod(fmt.Sprintf("pending-pod-%d", i), cpuMillis, 0, test.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(p)
	}
}

func scheduledPodZone(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, podName string) string {
	t.Helper()
	p, err := infra.Fakes.KubeClient.CoreV1().Pods(apiv1.NamespaceDefault).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("KubeClient.Pods().Get(%q) failed: %v", podName, err)
	}
	if p.Spec.NodeName == "" {
		return ""
	}
	node, err := infra.Fakes.KubeClient.CoreV1().Nodes().Get(ctx, p.Spec.NodeName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("KubeClient.Nodes().Get(%q) for pod %q failed: %v", p.Spec.NodeName, podName, err)
	}
	return node.Labels[apiv1.LabelTopologyZone]
}

func migTargetSize(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, zone string) int64 {
	t.Helper()
	ref := zonalGCERef(defaultRegionalPoolName, zone)
	got, err := infra.Fakes.GceService.FetchMigTargetSize(ctx, ref)
	if err != nil {
		t.Fatalf("FetchMigTargetSize(%v) failed: %v", ref, err)
	}
	return got
}

func nodeCount(infra *integration.TestInfrastructure, zone string) int {
	count := 0
	for _, node := range infra.Fakes.K8s.Nodes().Items {
		if node.Labels[apiv1.LabelTopologyZone] == zone {
			count++
		}
	}
	return count
}

func unregisteredNodeTestConfig() *integration.TestConfig {
	return regionalBalancedTestConfig(
		integration.WithMaxNodeProvisionTime(15 * time.Minute),
	)
}
