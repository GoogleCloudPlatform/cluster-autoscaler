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

package inplace

import (
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
)

func TestOperationManager_RejectionReasons(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr := NewOperationManager(ManagerOptions{
		MaxInFlight: 2,
		Recovering:  true,
	})

	planAccepted := testPlan("pool-accepted", "v1")
	planRunning := testPlan("pool-running", "v1")
	planBusy := testPlan("pool-busy", "v1")
	planSettling := testPlan("pool-settling", "v1")
	planBackoff := testPlan("pool-backoff", "v1")
	planFailed := testPlan("pool-failed", "v1")
	planOverCap := testPlan("pool-over-cap", "v1")

	settleUntil := t0.Add(10 * time.Minute)
	backoffUntil := t0.Add(5 * time.Minute)

	// 1. Recovering gate takes precedence over everything else.
	seed(mgr, Entry{
		NodePoolName: "pool-busy",
		State:        StateBusy,
		Operation:    "op-foreign",
		Since:        t0,
	})
	if got, want := mgr.Submit(planBusy, t0), (Decision{Reason: ReasonRecovering}); got != want {
		t.Fatalf("Submit(%q) while recovering = %+v, want %+v", "pool-busy", got, want)
	}
	mgr.CompleteRecovery()
	if mgr.Recovering() {
		t.Fatalf("mgr.Recovering() after CompleteRecovery() = true, want false")
	}

	// Seed one pool into each state, leaving 2 in flight (pool-accepted and
	// pool-running) so MaxInFlight=2 is saturated.
	seed(mgr, Entry{
		NodePoolName: "pool-settling",
		Plan:         planSettling,
		State:        StateSettling,
		Since:        t0,
		Until:        settleUntil,
	})
	seed(mgr, Entry{
		NodePoolName: "pool-backoff",
		Plan:         planBackoff,
		State:        StateBackoff,
		Error:        errors.New("conflict"),
		Since:        t0,
		Until:        backoffUntil,
		Attempts:     1,
	})
	seed(mgr, Entry{
		NodePoolName: "pool-failed",
		Plan:         planFailed,
		State:        StateFailed,
		Error:        errors.New("invalid label"),
		Since:        t0,
		Attempts:     1,
	})
	mustSubmit(t, mgr, planAccepted, t0)
	seed(mgr, Entry{
		NodePoolName: "pool-running",
		Plan:         planRunning,
		State:        StateRunning,
		Operation:    "op-run",
		Since:        t0,
	})

	// Note MaxInFlight=2 is now full: pool-settling, pool-backoff, pool-failed,
	// and pool-busy must still report their own pool-specific reason ahead of
	// ReasonInFlightLimit.
	tests := []struct {
		name string
		plan *Plan
		want Decision
	}{
		{
			name: "nil_plan",
			plan: nil,
			want: Decision{Reason: ReasonFailed},
		},
		{
			name: "empty_node_pool_name",
			plan: &Plan{},
			want: Decision{Reason: ReasonFailed},
		},
		{
			name: "own_accepted_in_flight",
			plan: planAccepted,
			want: Decision{Reason: ReasonInFlight},
		},
		{
			name: "own_running_in_flight",
			plan: testPlan("pool-running", "v2"),
			want: Decision{Reason: ReasonInFlight},
		},
		{
			name: "foreign_busy_in_flight",
			plan: planBusy,
			want: Decision{Reason: ReasonInFlight},
		},
		{
			name: "settling_blocks_same_and_new_hash",
			plan: testPlan("pool-settling", "v2"),
			want: Decision{
				Reason:  ReasonSettling,
				RetryAt: settleUntil,
			},
		},
		{
			name: "backoff_same_hash",
			plan: planBackoff,
			want: Decision{
				Reason:  ReasonBackoff,
				RetryAt: backoffUntil,
			},
		},
		{
			name: "failed_same_hash",
			plan: planFailed,
			want: Decision{Reason: ReasonFailed},
		},
		{
			name: "in_flight_limit_reached",
			plan: planOverCap,
			want: Decision{Reason: ReasonInFlightLimit},
		},
	}

	tCheck := t0.Add(time.Minute)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := mgr.Submit(tc.plan, tCheck); got != tc.want {
				t.Errorf("Submit(%+v, %s) = %+v, want %+v", tc.plan, tCheck, got, tc.want)
			}
		})
	}
}

func TestOperationManager_SupersedeAndForget(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	var dispatched []*Plan
	mgr := NewOperationManager(ManagerOptions{
		Dispatch: func(p *Plan) error {
			dispatched = append(dispatched, p)
			return nil
		},
	})

	planV1 := testPlan("pool-a", "v1")
	planV2 := testPlan("pool-a", "v2")
	planV3 := testPlan("pool-a", "v3")

	// Superseding a backed-off plan with a new plan hash admits immediately.
	seed(mgr, Entry{
		NodePoolName: "pool-a",
		Plan:         planV1,
		State:        StateBackoff,
		Since:        t0,
		Until:        t0.Add(5 * time.Minute),
	})
	if got := mgr.Submit(planV2, t0.Add(time.Minute)); !got.Accepted {
		t.Fatalf("Submit(%q, planV2) = %+v, want Accepted", "pool-a", got)
	}

	// Superseding a terminally Failed plan with a new plan hash admits
	// immediately.
	seed(mgr, Entry{
		NodePoolName: "pool-a",
		Plan:         planV2,
		State:        StateFailed,
		Since:        t0.Add(time.Minute),
	})
	if got := mgr.Submit(planV3, t0.Add(2*time.Minute)); !got.Accepted {
		t.Fatalf("Submit(%q, planV3) = %+v, want Accepted", "pool-a", got)
	}
	entry, found := mgr.State("pool-a", t0.Add(2*time.Minute))
	if !found || entry.Plan != planV3 || entry.State != StateAccepted {
		t.Fatalf("State(%q) after superseding Failed = (%+v, %v), want Accepted planV3", "pool-a", entry, found)
	}

	// Entries returns active entries sorted by NodePoolName.
	seed(mgr, Entry{
		NodePoolName: "pool-b",
		Plan:         testPlan("pool-b", "v1"),
		State:        StateSettling,
		Since:        t0,
		Until:        t0.Add(10 * time.Minute),
	})
	var gotNames []string
	for _, e := range mgr.Entries(t0.Add(2 * time.Minute)) {
		gotNames = append(gotNames, e.NodePoolName)
	}
	wantNames := []string{"pool-a", "pool-b"}
	if diff := cmp.Diff(wantNames, gotNames); diff != "" {
		t.Errorf("Entries() pool names diff (-want +got):\n%s", diff)
	}

	mgr.Settled("pool-b")
	if _, ok := mgr.State("pool-b", t0.Add(2*time.Minute)); ok {
		t.Errorf("State(%q) after Settled = found, want idle", "pool-b")
	}

	mgr.Forget("pool-a")
	if entries := mgr.Entries(t0.Add(2 * time.Minute)); len(entries) != 0 {
		t.Errorf("Entries() after Forget = %+v, want empty", entries)
	}
	if len(dispatched) != 2 {
		t.Errorf("len(dispatched) = %d, want 2", len(dispatched))
	}
}

func TestOperationManager_DispatchFailure(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	errQueueFull := errors.New("task queue full")
	dispatchErr := errQueueFull
	mgr := NewOperationManager(ManagerOptions{
		MaxInFlight: 1,
		Dispatch:    func(*Plan) error { return dispatchErr },
	})
	planA := testPlan("pool-a", "v1")
	retryAt := t0.Add(DefaultInitialBackoff)

	// A plan that could not be queued is backed off instead of staying in
	// StateAccepted.
	if got, want := mgr.Submit(planA, t0), (Decision{Reason: ReasonBackoff, RetryAt: retryAt}); got != want {
		t.Fatalf("Submit(%q, %s) with failing Dispatch = %+v, want %+v", "pool-a", t0, got, want)
	}
	wantEntry := Entry{
		NodePoolName: "pool-a",
		Plan:         planA,
		State:        StateBackoff,
		Error:        errQueueFull,
		Since:        t0,
		Until:        retryAt,
		Attempts:     1,
	}
	gotEntry, found := mgr.State("pool-a", t0)
	if !found {
		t.Fatalf("State(%q, %s) after failed Dispatch = not found, want %+v", "pool-a", t0, wantEntry)
	}
	if diff := cmp.Diff(wantEntry, gotEntry, cmpopts.EquateErrors()); diff != "" {
		t.Errorf("State(%q, %s) after failed Dispatch diff (-want +got):\n%s", "pool-a", t0, diff)
	}

	// The backed-off plan holds no MaxInFlight slot, so another node pool is
	// admitted although MaxInFlight is 1.
	dispatchErr = nil
	if got := mgr.Submit(testPlan("pool-b", "v1"), t0); !got.Accepted {
		t.Errorf("Submit(%q, %s) while %q is backed off = %+v, want Accepted", "pool-b", t0, "pool-a", got)
	}
	mgr.Forget("pool-b")

	// The same plan stays rejected until its backoff expires and is then
	// admitted again.
	beforeExpiry := retryAt.Add(-time.Nanosecond)
	if got, want := mgr.Submit(planA, beforeExpiry), (Decision{Reason: ReasonBackoff, RetryAt: retryAt}); got != want {
		t.Errorf("Submit(%q, %s) during backoff = %+v, want %+v", "pool-a", beforeExpiry, got, want)
	}
	if got := mgr.Submit(planA, retryAt); !got.Accepted {
		t.Errorf("Submit(%q, %s) at backoff expiry = %+v, want Accepted", "pool-a", retryAt, got)
	}
}

func TestOperationManager_DispatchFailureAfterForget(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	var mgr *OperationManager
	mgr = NewOperationManager(ManagerOptions{
		Dispatch: func(p *Plan) error {
			mgr.Forget(p.NodePoolName)
			return errors.New("task queue full")
		},
	})

	// Dispatch runs outside the manager lock, so Forget can drop the entry
	// before the failure is recorded. Nothing is left to back off then.
	if got, want := mgr.Submit(testPlan("pool-a", "v1"), t0), (Decision{Reason: ReasonBackoff}); got != want {
		t.Errorf("Submit(%q, %s) with Forget during failing Dispatch = %+v, want %+v", "pool-a", t0, got, want)
	}
	if entries := mgr.Entries(t0); len(entries) != 0 {
		t.Errorf("Entries(%s) after Forget during failing Dispatch = %+v, want empty", t0, entries)
	}
}

// seed inserts entry into m for admission-order unit tests before worker
// state transition methods are wired in.
func seed(m *OperationManager, entry Entry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := entry
	m.entries[entry.NodePoolName] = &cp
}

func testPlan(nodePoolName, version string) *Plan {
	return &Plan{
		NodePoolName:     nodePoolName,
		ComputeClassName: "cc-main",
		DesiredSpec: &gkeclient.NodePoolSpec{
			Labels: map[string]string{"version": version},
		},
	}
}

func mustSubmit(t *testing.T, mgr *OperationManager, plan *Plan, now time.Time) {
	t.Helper()
	if got := mgr.Submit(plan, now); !got.Accepted {
		t.Fatalf("Submit(%q, %s) = %+v, want Accepted", plan.NodePoolName, now, got)
	}
}
