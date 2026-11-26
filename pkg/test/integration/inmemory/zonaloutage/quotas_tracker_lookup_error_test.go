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

package zonaloutage

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integrationsynctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestQuotasTrackerNodeGroupLookupErrorFallsBack verifies that when
// CloudProvider.NodeGroupForNode returns an error for a node during
// quota usage calculation, Cluster Autoscaler counts that node's
// capacity towards MaxCoresTotal and still scales up, instead of
// aborting the pass with "could not create quotas tracker".
func TestQuotasTrackerNodeGroupLookupErrorFallsBack(t *testing.T) {
	// 3 MIG nodes (12 cores) plus the unresolved 4-core node use 16 cores,
	// so MaxCoresTotal=20 leaves room for one more 4-core node, not two.
	testConfig := regionalBalancedTestConfig(
		integration.WithMaxCoresTotal(20),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integrationsynctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		resizeRegionalPoolMIGs(ctx, t, infra, map[string]int64{
			zoneA: 1,
			zoneB: 1,
			zoneC: 1,
		})
		fillNodesInZones(infra, zones, 3500)

		// Add a Ready=False 4-core node with a malformed gce:// ProviderID so
		// NodeGroupForNode returns a non-nil error inside
		// usageCalculator.calculateUsages.
		unresolvedNode := test.BuildTestNode("unresolved-node", 4000, 16*1024*1024*1024, test.IsReady(false))
		unresolvedNode.Spec.ProviderID = "gce://malformed"
		infra.Fakes.K8s.AddNode(unresolvedNode)

		if _, err := autoscaler.CloudProvider.NodeGroupForNode(ctx, unresolvedNode); err == nil {
			t.Fatalf("NodeGroupForNode(%q) err = nil, want non-nil error to exercise usage.go fallback", unresolvedNode.Name)
		}

		// Two pods that each need a node of their own.
		addUnschedulablePods(infra, 2, 3000)
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		infra.Fakes.RunScheduler(ctx, t)

		// The scale-up goes ahead and the quota caps it at one new node.
		var gotTotalSize int64
		for _, zone := range zones {
			gotTotalSize += migTargetSize(ctx, t, infra, zone)
		}
		if gotTotalSize != 4 {
			t.Errorf("total MIG target size across %v = %d, want 4 (3 existing nodes + 1 new)", zones, gotTotalSize)
		}
		gotScheduled := 0
		for i := range 2 {
			name := fmt.Sprintf("pending-pod-%d", i)
			p, err := infra.Fakes.KubeClient.CoreV1().Pods(apiv1.NamespaceDefault).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("KubeClient.Pods().Get(%q) failed: %v", name, err)
			}
			if p.Spec.NodeName != "" {
				gotScheduled++
			}
		}
		if gotScheduled != 1 {
			t.Errorf("scheduled pending pods = %d, want 1", gotScheduled)
		}
	})
}
