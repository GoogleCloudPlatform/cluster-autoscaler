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
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/utils/ptr"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestScaleDownCountsDeletionsInProgressInOtherMIGs reproduces b/517995583.
func TestScaleDownCountsDeletionsInProgressInOtherMIGs(t *testing.T) {
	// The 2 nodes drained in zone A use up the scale-down budget of the pool.
	testConfig := newTestConfig(limitedPoolSpec{
		zones:        []string{zoneA, zoneB},
		nodesPerZone: 3,
		totalMin:     4,
		totalMax:     100,
	}.build(),
		integration.WithMaxDrainParallelism(100),
		integration.WithMaxGracefulTerminationSec(600),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra, autoscaler := mustSetupAutoscaler(ctx, t, testConfig)

		byZone := mustNodesByZone(t, infra)
		drained, sibling := byZone[zoneA][:2], byZone[zoneB][0]
		for _, node := range drained {
			pod := test.BuildTestPod("drained-"+node, 100, 0)
			test.SetRSPodSpec(pod, "rs")
			// Keep the drains in progress until the test deletes the evicted pods.
			pod.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)
			pod.Spec.NodeName = node
			infra.Fakes.K8s.AddPod(pod)
		}
		for _, node := range append(byZone[zoneA][2:], byZone[zoneB]...) {
			mustAddBlockingPod(ctx, t, infra, "busy-"+node, node)
		}

		// Start draining the 2 nodes in zone A.
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)
		// While the drains are in progress, a node in zone B becomes empty.
		infra.Fakes.K8s.DeletePod("default", "busy-"+sibling)
		for range 3 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)
			waitForDeletionBatches()
		}
		// The drains complete.
		for _, node := range drained {
			infra.Fakes.K8s.DeletePod("default", "drained-"+node)
		}
		for range 3 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
			waitForDeletionBatches()
		}

		if size, perZone := mustPoolSize(ctx, t, infra); size != 4 {
			t.Errorf("node pool size after draining 2 nodes in zone A and emptying a node in zone B = %d %v, want 4 (total min size)", size, perZone)
		}
	})
}
