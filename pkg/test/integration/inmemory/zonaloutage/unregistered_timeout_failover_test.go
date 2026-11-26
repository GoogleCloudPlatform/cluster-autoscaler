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
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/api/googleapi"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	integrationsynctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
)

// TestUnregisteredVMTimeoutBacksOffAndFailsOver verifies that when GCE
// accepts CreateInstances in a dead zone whose VMs never register, Cluster
// Autoscaler waits MaxNodeProvisionTime (15m) with phantom upcoming
// capacity suppressing parallel scale-ups in -a/-c, and then times out
// and backs off the failing MIG to fail over to a healthy sibling zone,
// even when the GCE DeleteInstances call itself fails with HTTP 503.
func TestUnregisteredVMTimeoutBacksOffAndFailsOver(t *testing.T) {
	tests := map[string]struct {
		cleanupWriteErr     error
		wantMIGBTargetAfter int64
	}{
		"clean_unregistered_delete": {
			wantMIGBTargetAfter: 1,
		},
		"unregistered_delete_fails_with_503": {
			cleanupWriteErr: &googleapi.Error{
				Code:    http.StatusServiceUnavailable,
				Message: "Backend Error",
			},
			wantMIGBTargetAfter: 2,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			testConfig := unregisteredNodeTestConfig()

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer integrationsynctest.TearDown(cancel)

				infra := integration.SetupInfrastructure(ctx, t)
				autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

				// Start zoneA and zoneC at 3 so even when zoneB stays at
				// TargetSize=2 after a 503 delete failure, zoneB (2 < 3) would
				// still be chosen by BALANCED unless timeout backoff holds.
				resizeRegionalPoolMIGs(ctx, t, infra, map[string]int64{
					zoneA: 3,
					zoneB: 1,
					zoneC: 3,
				})
				fillNodesInZones(infra, zones, 3500)
				infra.Fakes.GceService.PauseNodeRegistration(zoneB)
				infra.Fakes.GceService.ResetCallCounts()

				addUnschedulablePods(infra, 1, 3000)
				integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)

				if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 1 {
					t.Fatalf("CreateInstancesCallsForZone(%q) after initial scale-up = %d, want 1", zoneB, got)
				}
				if got := migTargetSize(ctx, t, infra, zoneB); got != 2 {
					t.Fatalf("migTargetSize(%q) after initial scale-up = %d, want 2", zoneB, got)
				}

				// Next 10s loop discovers the unregistered GCE instance,
				// recording UnregisteredSince.
				integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 10*time.Second)

				// During the 15m MaxNodeProvisionTime window, phantom upcoming
				// -b capacity keeps the scale-up open and suppresses parallel
				// scale-ups in -a and -c.
				for _, step := range []time.Duration{5 * time.Minute, 5 * time.Minute} {
					integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, step)
					infra.Fakes.RunScheduler(ctx, t)
					wantCreates := map[string]int{zoneA: 0, zoneB: 1, zoneC: 0}
					gotCreates := map[string]int{
						zoneA: infra.Fakes.GceService.CreateInstancesCallsForZone(zoneA),
						zoneB: infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB),
						zoneC: infra.Fakes.GceService.CreateInstancesCallsForZone(zoneC),
					}
					if diff := cmp.Diff(wantCreates, gotCreates); diff != "" {
						t.Fatalf("CreateInstancesCallsForZone before 15m timeout diff (-want +got):\n%s", diff)
					}
					if gotZone := scheduledPodZone(ctx, t, infra, "pending-pod-0"); gotZone != "" {
						t.Fatalf("scheduledPodZone(%q) before timeout = %q, want %q", "pending-pod-0", gotZone, "")
					}
				}

				if tc.cleanupWriteErr != nil {
					infra.Fakes.GceService.SetZoneWriteError(zoneB, tc.cleanupWriteErr)
				}

				// Cross 15m MaxNodeProvisionTime (+6m => 16m after
				// UnregisteredSince): ScaleUpTimedOut backs off migB and fails
				// over to -a or -c in the same loop.
				integrationsynctest.MustRunOnceAfter(ctx, t, autoscaler, 6*time.Minute)
				infra.Fakes.RunScheduler(ctx, t)

				if got := infra.Fakes.GceService.CreateInstancesCallsForZone(zoneB); got != 1 {
					t.Errorf("CreateInstancesCallsForZone(%q) after timeout failover = %d, want 1", zoneB, got)
				}
				if got := migTargetSize(ctx, t, infra, zoneB); got != tc.wantMIGBTargetAfter {
					t.Errorf("migTargetSize(%q) after timeout failover = %d, want %d", zoneB, got, tc.wantMIGBTargetAfter)
				}
				if gotZone := scheduledPodZone(ctx, t, infra, "pending-pod-0"); gotZone != zoneA && gotZone != zoneC {
					t.Errorf("scheduledPodZone(%q) = %q, want %q or %q", "pending-pod-0", gotZone, zoneA, zoneC)
				}
			})
		})
	}
}
