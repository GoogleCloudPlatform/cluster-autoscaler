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
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integrationsynctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestStaggeredUnregisteredBatchesDoNotBypassBackoff verifies
// that when two unregistered batches overlap in a MIG, expiring and removing
// the first batch immediately backs off the MIG and fails its unmasked pod over
// to a healthy sibling zone without issuing a third CreateInstances call in the
// dead zone, while keeping the second batch's unexpired upcoming VM tracked
// until it also expires and fails over.
func TestStaggeredUnregisteredBatchesDoNotBypassBackoff(t *testing.T) {
	testConfig := unregisteredNodeTestConfig()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integrationsynctest.TearDown(cancel)

		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		resizeRegionalPoolMIGs(ctx, t, infra, map[string]int64{
			zoneA: 3,
			zoneB: 0,
			zoneC: 3,
		})
		fillNodesInZones(infra, zones, 3500)
		infra.Fakes.GceService.PauseNodeRegistration(zoneB)
		infra.Fakes.GceService.ResetCallCounts()

		// Batch 1 at t=10s: migB grows 0 -> 1; next loop at t=20s records
		// UnregisteredSince.
		p1 := test.BuildTestPod("stagger-pod-1", 3000, 0, test.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(p1)
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)
		if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 1 {
			t.Fatalf("CreateInstancesCallsForZone(%q) after batch 1 = %d, want 1", zoneB, got)
		}
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)

		// Batch 2 at +6m while Batch 1 is still < 15m old: migB grows 1 -> 2;
		// next loop at t=6m30s records UnregisteredSince for Batch 2.
		p2 := test.BuildTestPod("stagger-pod-2", 3000, 0, test.MarkUnschedulable())
		infra.Fakes.K8s.AddPod(p2)
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 6*time.Minute)
		if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 2 {
			t.Fatalf("CreateInstancesCallsForZone(%q) after batch 2 = %d, want 2", zoneB, got)
		}
		if got := migTargetSize(ctx, t, infra, zoneB); got != 2 {
			t.Fatalf("migTargetSize(%q) after batch 2 = %d, want 2", zoneB, got)
		}
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)

		// At +10m (Batch 1 is 16m10s > 15m; Batch 2 is 10m0s < 15m): Batch 1
		// is removed (migB TargetSize 2 -> 1), immediately backing off migB and
		// failing 1 unmasked pod over to -a/-c without a third CreateInstances
		// call in zoneB, while Batch 2's upcoming VM still holds the 2nd pod.
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Minute)
		infra.Fakes.RunScheduler(ctx, t)
		if got := migTargetSize(ctx, t, infra, zoneB); got != 1 {
			t.Fatalf("migTargetSize(%q) after batch 1 expired = %d, want 1", zoneB, got)
		}
		if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 2 {
			t.Fatalf("CreateInstancesCallsForZone(%q) after batch 1 expired = %d, want 2 (no leapfrog)", zoneB, got)
		}
		gotAfterBatch1 := map[string]int{"healthy": 0, "pending": 0, "unexpected": 0}
		podZones := make(map[string]string, 2)
		for _, name := range []string{"stagger-pod-1", "stagger-pod-2"} {
			gotZone := scheduledPodZone(ctx, t, infra, name)
			podZones[name] = gotZone
			switch gotZone {
			case zoneA, zoneC:
				gotAfterBatch1["healthy"]++
			case "":
				gotAfterBatch1["pending"]++
			default:
				gotAfterBatch1["unexpected"]++
			}
		}
		wantAfterBatch1 := map[string]int{"healthy": 1, "pending": 1, "unexpected": 0}
		if diff := cmp.Diff(wantAfterBatch1, gotAfterBatch1); diff != "" {
			t.Fatalf("scheduledPodZone summary after batch 1 expired diff (-want +got):\n%s (podZones=%v)", diff, podZones)
		}

		// At +6m (Batch 2 is 16m0s > 15m): Batch 2 expires, migB TargetSize
		// drops to 0, and the second pod fails over to -a/-c as well.
		integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 6*time.Minute)
		infra.Fakes.RunScheduler(ctx, t)

		if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 2 {
			t.Errorf("CreateInstancesCallsForZone(%q) after batch 2 timeout = %d, want 2", zoneB, got)
		}
		if got := migTargetSize(ctx, t, infra, zoneB); got != 0 {
			t.Errorf("migTargetSize(%q) after batch 2 timeout = %d, want 0", zoneB, got)
		}
		if got := nodeCount(infra, zoneB); got != 0 {
			t.Errorf("nodeCount(%q) = %d, want 0", zoneB, got)
		}
		gotZoneA, gotZoneC := nodeCount(infra, zoneA), nodeCount(infra, zoneC)
		if gotHealthy := gotZoneA + gotZoneC; gotHealthy != 8 {
			t.Errorf("nodeCount(%q) + nodeCount(%q) = %d (%d + %d), want 8", zoneA, zoneC, gotHealthy, gotZoneA, gotZoneC)
		}
		for _, name := range []string{"stagger-pod-1", "stagger-pod-2"} {
			if gotZone := scheduledPodZone(ctx, t, infra, name); gotZone != zoneA && gotZone != zoneC {
				t.Errorf("scheduledPodZone(%q) = %q, want %q or %q", name, gotZone, zoneA, zoneC)
			}
		}
	})
}
