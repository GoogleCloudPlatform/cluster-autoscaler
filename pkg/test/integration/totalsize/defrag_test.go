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
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/defrag/plugins/recycling"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

// TestDefragStopsAtTotalMin covers defrag, which bypasses TotalMinSizeProcessor.
func TestDefragStopsAtTotalMin(t *testing.T) {
	testConfig := newTestConfig(limitedPoolSpec{
		zones:        []string{zoneA, zoneB, zoneC},
		nodesPerZone: 3,
		totalMin:     5,
		totalMax:     100,
	}.build(),
		integration.WithDefragEnabled(recycling.PluginName),
		integration.WithDefragCandidateNodeLimit(20),
		integration.WithDefragScaleDownDelay(0),
		// Only defrag removes nodes in this test.
		integration.WithScaleDownUnneededTime(time.Hour),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra, autoscaler := mustSetupAutoscaler(ctx, t, testConfig)

		// All nodes are about to be terminated, so recycling offers all of them.
		terminationTime := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		for _, node := range infra.Fakes.K8s.Nodes().Items {
			node.Labels[gkelabels.NodeRecycleLeadTimeSecondsLabelKey] = strconv.Itoa(int((2 * time.Hour).Seconds()))
			if node.Annotations == nil {
				node.Annotations = map[string]string{}
			}
			node.Annotations[gkelabels.InstanceTerminationAnnotationKey] = terminationTime
			infra.Fakes.K8s.UpdateNode(&node)
		}
		for range 3 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
			waitForDeletionBatches()
		}

		if size, perZone := mustPoolSize(ctx, t, infra); size != 5 {
			t.Errorf("node pool size after defrag of all 9 nodes = %d %v, want 5 (total min size)", size, perZone)
		}
	})
}
