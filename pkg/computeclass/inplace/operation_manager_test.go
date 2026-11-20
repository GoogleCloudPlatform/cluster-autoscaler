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
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
)

func TestOperationManager_RejectionReasons(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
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

	// 1. Recovering gate takes precedence over everything else.
	mgr.MarkBusy("pool-busy", "op-foreign", t0)
	if got, want := mgr.Submit(planBusy, t0), (Decision{Reason: ReasonRecovering}); got != want {
		t.Fatalf("Submit(%q) while recovering = %+v, want %+v", "pool-busy", got, want)
	}
	mgr.CompleteRecovery()
	if mgr.Recovering() {
		t.Fatalf("mgr.Recovering() after CompleteRecovery() = true, want false")
	}

	// Seed one pool into each state via public transitions, leaving 2 in flight
	// (pool-accepted and pool-running) so MaxInFlight=2 is saturated.
	settlingAttempt := mustSubmit(t, planSettling, t0)
	mgr.MarkRunning("pool-settling", settlingAttempt, "op-settle", t0)
	mgr.MarkSucceeded("pool-settling", settlingAttempt, t0)

	backoffAttempt := mustSubmit(t, planBackoff, t0)
	mgr.FailRequest("pool-backoff", backoffAttempt, errors.New("conflict"), true, t0)

	failedAttempt := mustSubmit(t, planFailed, t0)
	mgr.FailRequest("pool-failed", failedAttempt, errors.New("invalid label"), false, t0)

	mustSubmit(t, planAccepted, t0)
	runningAttempt := mustSubmit(t, planRunning, t0)
	mgr.MarkRunning("pool-running", runningAttempt, "op-run", t0)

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
				RetryAt: t0.Add(DefaultSettleTimeout),
			},
		},
		{
			name: "backoff_same_hash",
			plan: planBackoff,
			want: Decision{
				Reason:  ReasonBackoff,
				RetryAt: t0.Add(DefaultInitialBackoff),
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

func TestOperationManager_StateMachineAndSettleLifecycle(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

	// Verify Dispatch runs outside the manager lock so synchronous re-entrant
	// transitions (e.g. MarkRunning inside Dispatch) never deadlock.
	var mgr *OperationManager
	var dispatched []*Plan
	var attempt AttemptID
	mgr = NewOperationManager(ManagerOptions{
		Dispatch: func(p *Plan, id AttemptID) error {
			dispatched = append(dispatched, p)
			attempt = id
			if p.NodePoolName == "pool-reentrant" {
				mgr.MarkRunning(p.NodePoolName, id, "op-sync", t0)
			}
			return nil
		},
	})

	reentrantPlan := testPlan("pool-reentrant", "v1")
	if got := mgr.Submit(reentrantPlan, t0); !got.Accepted {
		t.Fatalf("Submit(%q, %s) = %+v, want Accepted", "pool-reentrant", t0, got)
	}
	entry, found := mgr.State("pool-reentrant", t0)
	if !found || entry.State != StateRunning || entry.Operation != "op-sync" || !entry.AcceptedByGKE {
		t.Fatalf("State(%q) = (%+v, %v), want Running op-sync with AcceptedByGKE=true", "pool-reentrant", entry, found)
	}
	// Sequential second operation on the same attempt updates Operation while
	// staying Running.
	tStep2 := t0.Add(10 * time.Second)
	mgr.MarkRunning("pool-reentrant", attempt, "op-sync-2", tStep2)
	entry, _ = mgr.State("pool-reentrant", tStep2)
	if entry.Operation != "op-sync-2" || !entry.Since.Equal(tStep2) {
		t.Errorf("State(%q) after second MarkRunning = %+v, want op-sync-2 at %s", "pool-reentrant", entry, tStep2)
	}

	tDone := t0.Add(30 * time.Second)
	mgr.MarkSucceeded("pool-reentrant", attempt, tDone)
	entry, found = mgr.State("pool-reentrant", tDone)
	wantSettling := Entry{
		NodePoolName:  "pool-reentrant",
		Plan:          reentrantPlan,
		State:         StateSettling,
		Since:         tDone,
		Until:         tDone.Add(DefaultSettleTimeout),
		AcceptedByGKE: true,
	}
	if !found {
		t.Fatalf("State(%q) after MarkSucceeded = not found, want %+v", "pool-reentrant", wantSettling)
	}
	if diff := cmp.Diff(wantSettling, entry); diff != "" {
		t.Errorf("State(%q) settling entry diff (-want +got):\n%s", "pool-reentrant", diff)
	}

	// Settle timeout marks the pool idle if GKE never reported the spec.
	if _, ok := mgr.State("pool-reentrant", wantSettling.Until.Add(-time.Nanosecond)); !ok {
		t.Errorf("State(%q) just before SettleTimeout = idle, want Settling", "pool-reentrant")
	}
	if _, ok := mgr.State("pool-reentrant", wantSettling.Until); ok {
		t.Errorf("State(%q) at SettleTimeout = found, want expired to idle", "pool-reentrant")
	}
	if len(dispatched) != 1 || dispatched[0] != reentrantPlan {
		t.Errorf("dispatched = %v, want [%v]", dispatched, reentrantPlan)
	}
}

func TestOperationManager_FailedNeverReachedAfterAcceptance(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{MaxInFlight: 2})

	// Case 1a: Pre-start retryable failure enters StateBackoff with
	// AcceptedByGKE=false (not predicted).
	preStartRetryable := testPlan("pool-prestart-retry", "v1")
	preRetryAttempt := mustSubmit(t, preStartRetryable, t0)
	mgr.FailRequest("pool-prestart-retry", preRetryAttempt, errors.New("429 quota"), true, t0)
	retryEntry, found := mgr.State("pool-prestart-retry", t0)
	if !found || retryEntry.State != StateBackoff || retryEntry.AcceptedByGKE || retryEntry.Predicted() {
		t.Errorf("State(%q) after retryable pre-start FailRequest = (%+v, %v), want unpredicted StateBackoff", "pool-prestart-retry", retryEntry, found)
	}

	// Case 1b: Pre-start non-retryable failure enters StateFailed immediately.
	preStartPlan := testPlan("pool-prestart", "v1")
	preStartAttempt := mustSubmit(t, preStartPlan, t0)
	mgr.FailRequest("pool-prestart", preStartAttempt, errors.New("managed label rejected"), false, t0)
	entry, found := mgr.State("pool-prestart", t0.Add(24*time.Hour))
	if !found || entry.State != StateFailed {
		t.Errorf("State(%q) after non-retryable FailRequest = (%+v, %v), want StateFailed", "pool-prestart", entry, found)
	}

	// Case 2: Once GKE has accepted an operation for (pool, hash), neither
	// FailOperation nor a later non-retryable FailRequest on a retry can ever
	// enter StateFailed — even across 100 consecutive failures — and
	// AcceptedByGKE stays true so the pending template remains predicted.
	acceptedPlan := testPlan("pool-accepted", "v1")
	now := t0
	for attempt := 1; attempt <= 100; attempt++ {
		id := mustSubmit(t, acceptedPlan, now)
		if attempt == 1 || attempt%2 == 0 {
			mgr.MarkRunning("pool-accepted", id, fmt.Sprintf("op-%d", attempt), now)
			mgr.FailOperation("pool-accepted", id, errors.New("node failed"), now)
		} else {
			// Even if a later retry fails at request time with retryable=false,
			// attempt 1 already ran on GKE so the pool must keep backing off.
			mgr.FailRequest("pool-accepted", id, errors.New("unexpected 400"), false, now)
		}

		got, ok := mgr.State("pool-accepted", now)
		if !ok {
			t.Fatalf("attempt %d: State(%q) = idle, want StateBackoff", attempt, "pool-accepted")
		}
		if got.State != StateBackoff {
			t.Fatalf("attempt %d: State = %q, want %q (Failed must never be reached after acceptance)", attempt, got.State, StateBackoff)
		}
		if !got.AcceptedByGKE || !got.Predicted() || got.OverridesNodes() {
			t.Errorf("attempt %d: (AcceptedByGKE, Predicted, OverridesNodes) = (%v, %v, %v), want (true, true, false)", attempt, got.AcceptedByGKE, got.Predicted(), got.OverridesNodes())
		}
		if got.Attempts != attempt {
			t.Errorf("attempt %d: Attempts = %d, want %d", attempt, got.Attempts, attempt)
		}
		now = got.Until
	}
}

func TestOperationManager_AcceptedByGKEPreservedAfterBackoffExpiry(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{MaxInFlight: 1})

	// Pre-start backoff (!AcceptedByGKE) expires to idle at Until.
	preStartPlan := testPlan("pool-prestart", "v1")
	preID := mustSubmit(t, preStartPlan, t0)
	mgr.FailRequest("pool-prestart", preID, errors.New("quota"), true, t0)
	if _, ok := mgr.State("pool-prestart", t0.Add(DefaultInitialBackoff)); ok {
		t.Errorf("State(%q) at pre-start backoff expiry = found, want idle", "pool-prestart")
	}

	// Post-start backoff (AcceptedByGKE) keeps its entry after Until so
	// Predicted() stays true even when the next Submit is rejected by
	// ReasonInFlightLimit.
	planA := testPlan("pool-a", "v1")
	id1 := mustSubmit(t, planA, t0)
	mgr.MarkRunning("pool-a", id1, "op-a-1", t0)
	mgr.FailOperation("pool-a", id1, errors.New("1 of 4 nodes failed"), t0)

	tExpired := t0.Add(DefaultInitialBackoff)
	entry, found := mgr.State("pool-a", tExpired)
	if !found || entry.State != StateBackoff || !entry.AcceptedByGKE || !entry.Predicted() {
		t.Fatalf("State(%q) at post-start backoff expiry = (%+v, %v), want predicted StateBackoff", "pool-a", entry, found)
	}

	// Occupy MaxInFlight=1 with pool-b so pool-a's retries are rejected with
	// ReasonInFlightLimit; each rejected retry refreshes the retention window,
	// keeping pool-a predicted even past the original SettleTimeout grace.
	mustSubmit(t, testPlan("pool-b", "v1"), tExpired)
	tRetry := tExpired.Add(DefaultSettleTimeout - time.Minute)
	if got, want := mgr.Submit(planA, tRetry), (Decision{Reason: ReasonInFlightLimit}); got != want {
		t.Fatalf("Submit(%q, %s) at MaxInFlight=1 = %+v, want %+v", "pool-a", tRetry, got, want)
	}
	tPastInitialGrace := tExpired.Add(DefaultSettleTimeout + time.Minute)
	entry, found = mgr.State("pool-a", tPastInitialGrace)
	if !found || entry.State != StateBackoff || !entry.AcceptedByGKE || !entry.Predicted() {
		t.Fatalf("State(%q, %s) after refreshed InFlightLimit rejection = (%+v, %v), want predicted StateBackoff", "pool-a", tPastInitialGrace, entry, found)
	}

	// Once pool-b finishes, pool-a is re-admitted with AcceptedByGKE intact.
	mgr.Forget("pool-b")
	id2 := mustSubmit(t, planA, tPastInitialGrace)
	entry, found = mgr.State("pool-a", tPastInitialGrace)
	if !found || entry.State != StateAccepted || !entry.AcceptedByGKE || !entry.Predicted() {
		t.Fatalf("State(%q, %s) after re-admission = (%+v, %v), want Accepted with AcceptedByGKE=true", "pool-a", tPastInitialGrace, entry, found)
	}

	// Settled clears a post-start StateBackoff entry and resets AcceptedByGKE
	// if the pool converges out of band.
	tPartial := tPastInitialGrace.Add(time.Minute)
	mgr.MarkRunning("pool-a", id2, "op-a-2", tPartial)
	mgr.FailOperation("pool-a", id2, errors.New("partial"), tPartial)
	mgr.Settled("pool-a")
	if _, ok := mgr.State("pool-a", tPartial); ok {
		t.Fatalf("State(%q, %s) after Settled on post-start Backoff = found, want idle", "pool-a", tPartial)
	}
	tResubmit := tPartial.Add(time.Minute)
	id3 := mustSubmit(t, planA, tResubmit)
	mgr.FailRequest("pool-a", id3, errors.New("rejected"), false, tResubmit)
	if got, ok := mgr.State("pool-a", tResubmit); !ok || got.State != StateFailed || got.AcceptedByGKE {
		t.Errorf("State(%q, %s) after Settled + resubmitted pre-start failure = (%+v, %v), want StateFailed with AcceptedByGKE=false", "pool-a", tResubmit, got, ok)
	}

	// An abandoned post-start StateBackoff (for example after a ComputeClass
	// revert if Forget is not called) expires automatically once its
	// post-backoff retention window elapses without a retry submission.
	planAbandoned := testPlan("pool-abandoned", "v1")
	abandonedID := mustSubmit(t, planAbandoned, t0)
	mgr.MarkRunning("pool-abandoned", abandonedID, "op-ab-1", t0)
	mgr.FailOperation("pool-abandoned", abandonedID, errors.New("partial"), t0)
	tAbandonedGraceEnd := t0.Add(DefaultInitialBackoff + DefaultSettleTimeout)
	if _, ok := mgr.State("pool-abandoned", tAbandonedGraceEnd.Add(-time.Nanosecond)); !ok {
		t.Errorf("State(%q) just before retention expiry = idle, want StateBackoff", "pool-abandoned")
	}
	if got, ok := mgr.State("pool-abandoned", tAbandonedGraceEnd); ok {
		t.Errorf("State(%q) at retention expiry = (%+v, %v), want idle", "pool-abandoned", got, ok)
	}

	// Superseding a post-start backed-off plan with a new plan resets
	// AcceptedByGKE so a pre-start rejection of the new plan enters StateFailed
	// rather than falsely predicting the unaccepted new plan.
	planC1 := testPlan("pool-supersede", "v1")
	planC2 := testPlan("pool-supersede", "v2")
	idC1 := mustSubmit(t, planC1, t0)
	mgr.MarkRunning("pool-supersede", idC1, "op-c-1", t0)
	mgr.FailOperation("pool-supersede", idC1, errors.New("partial"), t0)
	idC2 := mustSubmit(t, planC2, tExpired)
	mgr.FailRequest("pool-supersede", idC2, errors.New("invalid label"), false, tExpired)
	if got, ok := mgr.State("pool-supersede", tExpired); !ok || got.State != StateFailed || got.AcceptedByGKE || got.Predicted() {
		t.Errorf("State(%q) after superseding post-start Backoff + pre-start rejection = (%+v, %v), want unpredicted StateFailed", "pool-supersede", got, ok)
	}
}

func TestOperationManager_AttemptIDDropsStaleOutcomes(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{})

	// Resubmitting the exact same *Plan pointer produces a distinct AttemptID,
	// so late callbacks from attempt 1 cannot mutate attempt 2.
	plan := testPlan("pool-a", "v1")
	attempt1 := mustSubmit(t, plan, t0)
	mgr.FailRequest("pool-a", attempt1, errors.New("transient"), true, t0)

	t1 := t0.Add(DefaultInitialBackoff)
	attempt2 := mustSubmit(t, plan, t1)
	if attempt2 == attempt1 {
		t.Fatalf("Submit(%q, %s) returned AttemptID %d, want != %d", plan.NodePoolName, t1, attempt2, attempt1)
	}

	mgr.MarkRunning("pool-a", attempt1, "op-stale", t1)
	mgr.MarkSucceeded("pool-a", attempt1, t1)
	mgr.FailRequest("pool-a", attempt1, errors.New("stale"), false, t1)
	mgr.FailOperation("pool-a", attempt1, errors.New("stale"), t1)
	if got, ok := mgr.State("pool-a", t1); !ok || got.State != StateAccepted || got.Operation != "" {
		t.Fatalf("State(%q) after stale attempt1 callbacks = (%+v, %v), want untouched StateAccepted", "pool-a", got, ok)
	}

	// Outcomes for attempt2 apply normally, even without passing *Plan back.
	mgr.MarkRunning("pool-a", attempt2, "op-live", t1)
	mgr.MarkSucceeded("pool-a", attempt2, t1.Add(time.Second))
	if got, ok := mgr.State("pool-a", t1.Add(time.Second)); !ok || got.State != StateSettling {
		t.Fatalf("State(%q) after attempt2 MarkSucceeded = (%+v, %v), want StateSettling", "pool-a", got, ok)
	}
}

func TestOperationManager_CompletedPlanStartsOver(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{})

	settledFatal := testPlan("pool-settled-fatal", "v1")
	settledRetryable := testPlan("pool-settled-retryable", "v1")
	timedOutFatal := testPlan("pool-timed-out-fatal", "v1")
	timedOutRetryable := testPlan("pool-timed-out-retryable", "v1")

	// Every plan completes an update on GKE. Two node pools then leave
	// StateSettling through Settled and the other two through SettleTimeout.
	for _, plan := range []*Plan{settledFatal, settledRetryable, timedOutFatal, timedOutRetryable} {
		id := mustSubmit(t, plan, t0)
		mgr.MarkRunning(plan.NodePoolName, id, "op-"+plan.NodePoolName, t0)
		mgr.MarkSucceeded(plan.NodePoolName, id, t0)
	}
	mgr.Settled("pool-settled-fatal")
	mgr.Settled("pool-settled-retryable")

	// Later the node pools are reverted out of band, so the same plans are
	// submitted again. This time every request fails before GKE starts an
	// operation, which must be handled like the first attempt of a new plan.
	t1 := t0.Add(time.Hour)
	tests := []struct {
		plan      *Plan
		retryable bool
		wantState State
	}{
		{plan: settledFatal, retryable: false, wantState: StateFailed},
		{plan: settledRetryable, retryable: true, wantState: StateBackoff},
		{plan: timedOutFatal, retryable: false, wantState: StateFailed},
		{plan: timedOutRetryable, retryable: true, wantState: StateBackoff},
	}
	for _, tc := range tests {
		t.Run(tc.plan.NodePoolName, func(t *testing.T) {
			id := mustSubmit(t, tc.plan, t1)
			mgr.FailRequest(tc.plan.NodePoolName, id, errors.New("rejected"), tc.retryable, t1)

			got, found := mgr.State(tc.plan.NodePoolName, t1)
			if !found || got.State != tc.wantState || got.AcceptedByGKE || got.Predicted() {
				t.Errorf("State(%q, %s) after FailRequest(retryable=%t) on a resubmitted completed plan = (%+v, %t), want unpredicted %s without AcceptedByGKE", tc.plan.NodePoolName, t1, tc.retryable, got, found, tc.wantState)
			}
		})
	}
}

func TestOperationManager_SupersedeForgetAndForeignBusy(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
		MaxInFlight: 1,
	})

	planV1 := testPlan("pool-a", "v1")
	planV2 := testPlan("pool-a", "v2")
	planV3 := testPlan("pool-a", "v3")

	// Drive pool-a into StateBackoff on planV1.
	id1 := mustSubmit(t, planV1, t0)
	mgr.FailRequest("pool-a", id1, errors.New("conflict-1"), true, t0)
	t1 := t0.Add(DefaultInitialBackoff)
	id2 := mustSubmit(t, planV1, t1)
	mgr.FailRequest("pool-a", id2, errors.New("conflict-2"), true, t1)

	// Occupy MaxInFlight=1 with pool-b, then submit planV2 on pool-a: planV2
	// supersedes the obsolete backed-off planV1 even while admission of planV2
	// awaits ReasonInFlightLimit.
	planPoolB := testPlan("pool-b", "v1")
	mustSubmit(t, planPoolB, t1)
	if got, want := mgr.Submit(planV2, t1.Add(time.Minute)), (Decision{Reason: ReasonInFlightLimit}); got != want {
		t.Fatalf("Submit(planV2) while MaxInFlight full = %+v, want %+v", got, want)
	}
	mgr.Forget("pool-b")

	// Superseding a terminally Failed plan admits the new plan immediately.
	idV2 := mustSubmit(t, planV2, t1.Add(time.Minute))
	mgr.FailRequest("pool-a", idV2, errors.New("invalid"), false, t1.Add(time.Minute))
	idV3 := mustSubmit(t, planV3, t1.Add(2*time.Minute))
	entry, found := mgr.State("pool-a", t1.Add(2*time.Minute))
	if !found || entry.Plan != planV3 || entry.Attempts != 0 {
		t.Fatalf("State(%q) after superseding Failed with planV3 = (%+v, %v), want Accepted planV3 with Attempts=0", "pool-a", entry, found)
	}

	// Forget drops the pool's entry and history; late worker callbacks for the
	// forgotten attempt are ignored without recreating entries or history.
	mgr.Forget("pool-a")
	mgr.MarkRunning("pool-a", idV3, "op-stale", t1.Add(3*time.Minute))
	mgr.MarkSucceeded("pool-a", idV3, t1.Add(4*time.Minute))
	mgr.FailRequest("pool-a", idV3, errors.New("stale"), false, t1.Add(4*time.Minute))
	mgr.FailOperation("pool-a", idV3, errors.New("stale"), t1.Add(4*time.Minute))
	if entries := mgr.Entries(t1.Add(4 * time.Minute)); len(entries) != 0 {
		t.Errorf("Entries() after Forget + stale worker callbacks = %+v, want empty", entries)
	}

	// Foreign Busy tracking blocks its own pool without consuming MaxInFlight,
	// ignores mismatched ClearBusy opName, and clears on matching opName.
	mgr.MarkBusy("pool-foreign", "op-manual-1", t1)
	mgr.ClearBusy("pool-foreign", "op-other")
	if _, ok := mgr.State("pool-foreign", t1); !ok {
		t.Errorf("State(%q) after mismatched ClearBusy = idle, want Busy", "pool-foreign")
	}
	mustSubmit(t, testPlan("pool-ca", "v1"), t1)
	// MarkBusy on a pool that already has a CA operation in flight is a no-op.
	mgr.MarkBusy("pool-ca", "op-foreign-race", t1)
	if caEntry, ok := mgr.State("pool-ca", t1); !ok || caEntry.State != StateAccepted {
		t.Errorf("State(%q) after MarkBusy on in-flight CA pool = (%+v, %v), want Accepted", "pool-ca", caEntry, ok)
	}

	var gotNames []string
	for _, e := range mgr.Entries(t1) {
		gotNames = append(gotNames, e.NodePoolName)
	}
	wantNames := []string{"pool-ca", "pool-foreign"}
	if diff := cmp.Diff(wantNames, gotNames); diff != "" {
		t.Errorf("Entries() pool names diff (-want +got):\n%s", diff)
	}

	mgr.ClearBusy("pool-foreign", "op-manual-1")
	if _, ok := mgr.State("pool-foreign", t1); ok {
		t.Errorf("State(%q) after matching ClearBusy = found, want idle", "pool-foreign")
	}

	// Empty pool name or zero AttemptID no-ops on outcome methods must not panic.
	mgr.MarkRunning("", idV3, "op", t1)
	mgr.MarkRunning("pool-ca", 0, "op", t1)
	mgr.MarkSucceeded("", idV3, t1)
	mgr.MarkSucceeded("pool-ca", 0, t1)
	mgr.FailRequest("", idV3, errors.New("err"), true, t1)
	mgr.FailRequest("pool-ca", 0, errors.New("err"), true, t1)
	mgr.FailOperation("", idV3, errors.New("err"), t1)
	mgr.FailOperation("pool-ca", 0, errors.New("err"), t1)
	mgr.MarkBusy("", "op", t1)
}

func TestOperationManager_MarkBusyKeepsPlanEntries(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{})

	settling := testPlan("pool-settling", "v1")
	settlingID := mustSubmit(t, settling, t0)
	mgr.MarkRunning("pool-settling", settlingID, "op-settling", t0)
	mgr.MarkSucceeded("pool-settling", settlingID, t0)

	preStartBackoff := testPlan("pool-prestart-backoff", "v1")
	preBackoffID := mustSubmit(t, preStartBackoff, t0)
	mgr.FailRequest("pool-prestart-backoff", preBackoffID, errors.New("quota exceeded"), true, t0)

	postStartBackoff := testPlan("pool-poststart-backoff", "v1")
	postBackoffID := mustSubmit(t, postStartBackoff, t0)
	mgr.MarkRunning("pool-poststart-backoff", postBackoffID, "op-backoff", t0)
	mgr.FailOperation("pool-poststart-backoff", postBackoffID, errors.New("node failed"), t0)

	failed := testPlan("pool-failed", "v1")
	failedID := mustSubmit(t, failed, t0)
	mgr.FailRequest("pool-failed", failedID, errors.New("invalid label"), false, t0)

	// A foreign operation starts and ends on each node pool while its entry
	// tracks a CA plan.
	t1 := t0.Add(time.Minute)
	tests := []struct {
		pool      string
		wantState State
	}{
		{pool: "pool-settling", wantState: StateSettling},
		{pool: "pool-prestart-backoff", wantState: StateBackoff},
		{pool: "pool-poststart-backoff", wantState: StateBackoff},
		{pool: "pool-failed", wantState: StateFailed},
	}
	for _, tc := range tests {
		t.Run(tc.pool, func(t *testing.T) {
			before, _ := mgr.State(tc.pool, t1)
			mgr.MarkBusy(tc.pool, "op-foreign", t1)
			mgr.ClearBusy(tc.pool, "op-foreign")

			after, found := mgr.State(tc.pool, t1)
			if !found || after.State != tc.wantState {
				t.Fatalf("State(%q, %s) after MarkBusy and ClearBusy = (%+v, %t), want a %s entry", tc.pool, t1, after, found, tc.wantState)
			}
			if diff := cmp.Diff(before, after, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("State(%q, %s) changed across MarkBusy and ClearBusy (-before +after):\n%s", tc.pool, t1, diff)
			}
		})
	}

	// The terminally failed plan is still rejected rather than retried.
	if got, want := mgr.Submit(failed, t1), (Decision{Reason: ReasonFailed}); got != want {
		t.Errorf("Submit(%q, %s) after MarkBusy and ClearBusy = %+v, want %+v", "pool-failed", t1, got, want)
	}
}

func TestOperationManager_DispatchFailure(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	errQueueFull := errors.New("task queue full")
	dispatchErr := errQueueFull
	mgr := NewOperationManager(ManagerOptions{
		MaxInFlight: 1,
		Dispatch:    func(*Plan, AttemptID) error { return dispatchErr },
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
		Dispatch: func(p *Plan, _ AttemptID) error {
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

func testPlan(nodePoolName, version string) *Plan {
	return &Plan{
		NodePoolName:     nodePoolName,
		ComputeClassName: "cc-main",
		DesiredSpec: &gkeclient.NodePoolSpec{
			Labels: map[string]string{"version": version},
		},
	}
}

func newTestManager(opts ManagerOptions) (*OperationManager, func(t *testing.T, plan *Plan, now time.Time) AttemptID) {
	var lastAttempt AttemptID
	inner := opts.Dispatch
	opts.Dispatch = func(plan *Plan, attempt AttemptID) error {
		lastAttempt = attempt
		if inner != nil {
			return inner(plan, attempt)
		}
		return nil
	}
	mgr := NewOperationManager(opts)
	mustSubmit := func(t *testing.T, plan *Plan, now time.Time) AttemptID {
		t.Helper()
		lastAttempt = 0
		if got := mgr.Submit(plan, now); !got.Accepted {
			t.Fatalf("Submit(%q, %s) = %+v, want Accepted", plan.NodePoolName, now, got)
		}
		return lastAttempt
	}
	return mgr, mustSubmit
}
