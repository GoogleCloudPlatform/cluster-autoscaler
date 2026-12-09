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

	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

// TestScaleDownStopsAtTotalMin is the control case: all zones scale down in the
// same loop.
func TestScaleDownStopsAtTotalMin(t *testing.T) {
	testConfig := newTestConfig(limitedPoolSpec{
		zones:        []string{zoneA, zoneB, zoneC},
		nodesPerZone: 2,
		totalMin:     4,
		totalMax:     100,
	}.build())

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra, autoscaler := mustSetupAutoscaler(ctx, t, testConfig)

		for range 5 {
			integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, 2*time.Second)
			waitForDeletionBatches()
		}

		if size, perZone := mustPoolSize(ctx, t, infra); size != 4 {
			t.Errorf("node pool size after scale-down of empty nodes = %d %v, want 4 (total min size)", size, perZone)
		}
	})
}
