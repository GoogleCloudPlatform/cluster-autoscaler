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
	"sync"
	"testing"
	"testing/synctest"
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
	planSpaced := testPlan("pool-spaced", "v1")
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

	spacedAttempt := mustSubmit(t, planSpaced, t0)
	mgr.MarkRunning("pool-spaced", spacedAttempt, "op-spaced", t0)
	mgr.MarkSucceeded("pool-spaced", spacedAttempt, t0)
	mgr.Settled("pool-spaced", t0)

	backoffAttempt := mustSubmit(t, planBackoff, t0)
	mgr.FailRequest("pool-backoff", backoffAttempt, errors.New("conflict"), true, t0)

	failedAttempt := mustSubmit(t, planFailed, t0)
	mgr.FailRequest("pool-failed", failedAttempt, errors.New("invalid label"), false, t0)

	mustSubmit(t, planAccepted, t0)
	runningAttempt := mustSubmit(t, planRunning, t0)
	mgr.MarkRunning("pool-running", runningAttempt, "op-run", t0)

	// Note MaxInFlight=2 is now full: pool-settling, pool-backoff, pool-failed,
	// pool-busy, and pool-spaced must still report their own pool-specific
	// reason ahead of ReasonInFlightLimit.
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
			name: "recently_applied_same_hash",
			plan: planSpaced,
			want: Decision{
				Reason:  ReasonRecentlyApplied,
				RetryAt: t0.Add(DefaultInitialBackoff),
			},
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

	// Case 1b: Pre-start non-retryable failure enters StateFailed and is stuck
	// failing immediately.
	preStartPlan := testPlan("pool-prestart", "v1")
	preStartAttempt := mustSubmit(t, preStartPlan, t0)
	mgr.FailRequest("pool-prestart", preStartAttempt, errors.New("managed label rejected"), false, t0)
	entry, found := mgr.State("pool-prestart", t0.Add(24*time.Hour))
	if !found || entry.State != StateFailed {
		t.Errorf("State(%q) after non-retryable FailRequest = (%+v, %v), want StateFailed", "pool-prestart", entry, found)
	}
	if !mgr.StuckFailing(preStartPlan, t0) {
		t.Errorf("StuckFailing(%q, %s) = false, want true for StateFailed", "pool-prestart", t0)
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
		delay := got.Until.Sub(now)
		if attempt >= 5 && delay != DefaultMaxBackoff {
			t.Fatalf("attempt %d: backoff delay = %s, want capped %s", attempt, delay, DefaultMaxBackoff)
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
	// keeping pool-a predicted even past the original MaxBackoff grace.
	mustSubmit(t, testPlan("pool-b", "v1"), tExpired)
	tRetry := tExpired.Add(DefaultMaxBackoff - time.Minute)
	if got, want := mgr.Submit(planA, tRetry), (Decision{Reason: ReasonInFlightLimit}); got != want {
		t.Fatalf("Submit(%q, %s) at MaxInFlight=1 = %+v, want %+v", "pool-a", tRetry, got, want)
	}
	tPastInitialGrace := tExpired.Add(DefaultMaxBackoff + time.Minute)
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
	mgr.Settled("pool-a", tPartial)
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
	tAbandonedGraceEnd := t0.Add(DefaultInitialBackoff + DefaultMaxBackoff)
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
	mgr.Settled("pool-settled-fatal", t0)
	mgr.Settled("pool-settled-retryable", t0)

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

func TestOperationManager_BackoffGrowthStuckFailingAndRepeatSpacing(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{})
	plan := testPlan("pool-a", "v1")

	wantDelays := []time.Duration{
		5 * time.Minute,
		10 * time.Minute,
		20 * time.Minute,
		40 * time.Minute,
		time.Hour,
		time.Hour,
	}

	now := t0
	for i, wantDelay := range wantDelays {
		attempt := i + 1
		id := mustSubmit(t, plan, now)
		// The plan stays stuck failing across retry admission once the
		// threshold (5) is reached.
		wantStuckBeforeAttempt := attempt > DefaultStuckFailingThreshold
		if got := mgr.StuckFailing(plan, now); got != wantStuckBeforeAttempt {
			t.Errorf("attempt %d (while Accepted): StuckFailing(%q, %s) = %v, want %v", attempt, plan.NodePoolName, now, got, wantStuckBeforeAttempt)
		}

		mgr.MarkRunning("pool-a", id, fmt.Sprintf("op-%d", attempt), now)
		mgr.FailOperation("pool-a", id, errors.New("transient failure"), now)

		entry, found := mgr.State("pool-a", now)
		if !found || entry.State != StateBackoff {
			t.Fatalf("attempt %d: State(%q) = (%+v, %v), want StateBackoff", attempt, "pool-a", entry, found)
		}
		if gotDelay := entry.Until.Sub(now); gotDelay != wantDelay {
			t.Errorf("attempt %d: backoff = %s, want %s", attempt, gotDelay, wantDelay)
		}
		wantStuck := attempt >= DefaultStuckFailingThreshold
		if got := mgr.StuckFailing(plan, now); got != wantStuck {
			t.Errorf("attempt %d (in Backoff): StuckFailing(%q, %s) = %v, want %v", attempt, plan.NodePoolName, now, got, wantStuck)
		}
		// Advance to backoff expiry; the signal must not flap to false while
		// waiting between retries.
		now = entry.Until
		if got := mgr.StuckFailing(plan, now); got != wantStuck {
			t.Errorf("attempt %d (at expiry): StuckFailing(%q, %s) = %v, want %v", attempt, plan.NodePoolName, now, got, wantStuck)
		}
	}

	// Successful completion resets failures, so the plan is no longer stuck
	// failing until repeated identical applications themselves reach
	// DefaultStuckFailingThreshold (5). Repeated catch-up submissions are
	// spaced from the time each application settles (5m -> 10m -> ... -> 1h).
	for i, wantSpacing := range wantDelays {
		id := mustSubmit(t, plan, now)
		mgr.MarkRunning("pool-a", id, "op-ok", now)
		finishAt := now.Add(30 * time.Second)
		mgr.MarkSucceeded("pool-a", id, finishAt)
		wantRepeatStuck := i+1 >= DefaultStuckFailingThreshold
		if got := mgr.StuckFailing(plan, finishAt); got != wantRepeatStuck {
			t.Errorf("application %d: StuckFailing(%q, %s) after MarkSucceeded = %v, want %v", i+1, plan.NodePoolName, finishAt, got, wantRepeatStuck)
		}
		settledAt := finishAt.Add(time.Minute)
		mgr.Settled("pool-a", settledAt)

		wantRetryAt := settledAt.Add(wantSpacing)
		got := mgr.Submit(plan, settledAt.Add(time.Second))
		want := Decision{Reason: ReasonRecentlyApplied, RetryAt: wantRetryAt}
		if got != want {
			t.Fatalf("application %d: Submit(%q, %s) = %+v, want %+v", i+1, plan.NodePoolName, settledAt.Add(time.Second), got, want)
		}
		now = wantRetryAt
	}
}

func TestOperationManager_StuckFailingFollowsThePlan(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
		MaxInFlight:           1,
		StuckFailingThreshold: 1,
	})
	failing := testPlan("pool-a", "v1")
	replacement := testPlan("pool-a", "v2")

	// The plan is stuck failing, and its backoff expires.
	id := mustSubmit(t, failing, t0)
	mgr.FailRequest("pool-a", id, errors.New("quota exceeded"), true, t0)
	idleAt := t0.Add(DefaultInitialBackoff)
	if !mgr.StuckFailing(failing, idleAt) {
		t.Fatalf("StuckFailing(failing, %s) between retries = false, want true", idleAt)
	}

	// The ComputeClass changes, but the replacement plan has to wait for a
	// slot. The node pool is not reported for the replacement, nor when no
	// plan is wanted at all.
	mustSubmit(t, testPlan("pool-b", "v1"), idleAt)
	if got, want := mgr.Submit(replacement, idleAt), (Decision{Reason: ReasonInFlightLimit}); got != want {
		t.Fatalf("Submit(replacement, %s) while MaxInFlight is full = %+v, want %+v", idleAt, got, want)
	}
	if mgr.StuckFailing(replacement, idleAt) {
		t.Errorf("StuckFailing(replacement, %s) while it waits for a slot = true, want false", idleAt)
	}
	if mgr.StuckFailing(nil, idleAt) {
		t.Errorf("StuckFailing(nil, %s) = true, want false", idleAt)
	}
}

func TestOperationManager_RepeatSpacingAfterSettleTimeout(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
		StuckFailingThreshold: 2,
	})
	plan := testPlan("pool-a", "v1")

	id1 := mustSubmit(t, plan, t0)
	mgr.MarkRunning("pool-a", id1, "op-1", t0)
	mgr.MarkSucceeded("pool-a", id1, t0)

	// GKE never reports the expected spec, so settling ends by timeout. The
	// spacing counts from that moment rather than from MarkSucceeded, which
	// lies a full SettleTimeout in the past by then.
	settleEnd := t0.Add(DefaultSettleTimeout)
	retryAt := settleEnd.Add(DefaultInitialBackoff)
	if got, want := mgr.Submit(plan, settleEnd), (Decision{Reason: ReasonRecentlyApplied, RetryAt: retryAt}); got != want {
		t.Errorf("Submit(%q, %s) right after the settle timeout = %+v, want %+v", "pool-a", settleEnd, got, want)
	}
	if mgr.StuckFailing(plan, retryAt) {
		t.Errorf("StuckFailing(%q, %s) after 1 settle timeout = true, want false", "pool-a", retryAt)
	}

	// A second unconfirmed application reaches StuckFailingThreshold=2, so
	// StuckFailing reports true even though every GKE operation succeeded.
	id2 := mustSubmit(t, plan, retryAt)
	mgr.MarkRunning("pool-a", id2, "op-2", retryAt)
	mgr.MarkSucceeded("pool-a", id2, retryAt)
	settleEnd2 := retryAt.Add(DefaultSettleTimeout)
	if !mgr.StuckFailing(plan, settleEnd2) {
		t.Errorf("StuckFailing(%q, %s) after 2 settle timeouts = false, want true", "pool-a", settleEnd2)
	}
	if mgr.StuckFailing(testPlan("pool-a", "v2"), settleEnd2) {
		t.Errorf("StuckFailing(v2, %s) for replacement plan = true, want false", settleEnd2)
	}
}

func TestOperationManager_RepeatApplicationDecaysWhenIdle(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
		StuckFailingThreshold: 2,
	})
	plan := testPlan("pool-occasional", "v1")

	// Legitimate out-of-band reverts spaced at least 2*MaxBackoff apart decay
	// the repeat counter back to 0: StuckFailing never fires and repeat spacing
	// stays at InitialBackoff rather than escalating to MaxBackoff.
	now := t0
	for i := range 5 {
		id := mustSubmit(t, plan, now)
		mgr.MarkRunning("pool-occasional", id, fmt.Sprintf("op-%d", i+1), now)
		mgr.MarkSucceeded("pool-occasional", id, now)
		mgr.Settled("pool-occasional", now)

		if mgr.StuckFailing(plan, now) {
			t.Errorf("revert %d: StuckFailing(%q, %s) = true, want false", i+1, "pool-occasional", now)
		}
		wantRetryAt := now.Add(DefaultInitialBackoff)
		if got, want := mgr.Submit(plan, now.Add(time.Second)), (Decision{Reason: ReasonRecentlyApplied, RetryAt: wantRetryAt}); got != want {
			t.Fatalf("revert %d: Submit(%q) immediately after settle = %+v, want %+v", i+1, "pool-occasional", got, want)
		}
		now = now.Add(2 * DefaultMaxBackoff)
	}

	// A genuinely stuck loop retrying at MaxBackoff + 10s (loop jitter) stays
	// above threshold without flapping, then clears once idle for 2*MaxBackoff.
	stuckPlan := testPlan("pool-stuck", "v1")
	tStuck := t0
	for i := range 3 {
		id := mustSubmit(t, stuckPlan, tStuck)
		mgr.MarkRunning("pool-stuck", id, fmt.Sprintf("op-stuck-%d", i+1), tStuck)
		mgr.MarkSucceeded("pool-stuck", id, tStuck)
		mgr.Settled("pool-stuck", tStuck)
		if i >= 1 && !mgr.StuckFailing(stuckPlan, tStuck) {
			t.Errorf("stuck apply %d: StuckFailing(%q, %s) = false, want true", i+1, "pool-stuck", tStuck)
		}
		tStuck = tStuck.Add(DefaultMaxBackoff + 10*time.Second)
		if i >= 1 && !mgr.StuckFailing(stuckPlan, tStuck) {
			t.Errorf("stuck apply %d before next retry: StuckFailing(%q, %s) = false, want true", i+1, "pool-stuck", tStuck)
		}
	}
	tIdle := tStuck.Add(2 * DefaultMaxBackoff)
	if mgr.StuckFailing(stuckPlan, tIdle) {
		t.Errorf("StuckFailing(%q, %s) after 2*MaxBackoff idle = true, want false", "pool-stuck", tIdle)
	}
}

func TestOperationManager_SupersedeForgetAndForeignBusy(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	mgr, mustSubmit := newTestManager(ManagerOptions{
		MaxInFlight:           1,
		StuckFailingThreshold: 2,
	})

	planV1 := testPlan("pool-a", "v1")
	planV2 := testPlan("pool-a", "v2")
	planV3 := testPlan("pool-a", "v3")

	// Drive pool-a into StateBackoff on planV1, with planV1 stuck failing.
	id1 := mustSubmit(t, planV1, t0)
	mgr.FailRequest("pool-a", id1, errors.New("conflict-1"), true, t0)
	t1 := t0.Add(DefaultInitialBackoff)
	id2 := mustSubmit(t, planV1, t1)
	mgr.FailRequest("pool-a", id2, errors.New("conflict-2"), true, t1)
	if !mgr.StuckFailing(planV1, t1) {
		t.Fatalf("StuckFailing(planV1, %s) after 2 failures = false, want true", t1)
	}

	// Occupy MaxInFlight=1 with pool-b, then submit planV2 on pool-a: planV2
	// supersedes the obsolete backed-off planV1 (clearing its entry and
	// failure history) even while admission of planV2 awaits
	// ReasonInFlightLimit.
	planPoolB := testPlan("pool-b", "v1")
	mustSubmit(t, planPoolB, t1)
	if got, want := mgr.Submit(planV2, t1.Add(time.Minute)), (Decision{Reason: ReasonInFlightLimit}); got != want {
		t.Fatalf("Submit(planV2) while MaxInFlight full = %+v, want %+v", got, want)
	}
	if mgr.StuckFailing(planV1, t1.Add(time.Minute)) {
		t.Errorf("StuckFailing(planV1, %s) after supersede by planV2 = true, want false", t1.Add(time.Minute))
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

func TestOperationManager_SynctestFakeUpdater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		updater := newFakeAsyncUpdater()
		var mgr *OperationManager
		var mustSubmit func(t *testing.T, plan *Plan, now time.Time) AttemptID
		mgr, mustSubmit = newTestManager(ManagerOptions{
			MaxInFlight: 2,
			Dispatch: func(plan *Plan, attempt AttemptID) error {
				updater.start(mgr, plan.NodePoolName, attempt)
				return nil
			},
		})

		planA := testPlan("pool-a", "v1")
		planB := testPlan("pool-b", "v1")
		planC := testPlan("pool-c", "v1")

		// pool-a fails once after starting (retryable op failure -> 5m backoff)
		// and succeeds on retry; pool-b succeeds on its first attempt.
		updater.failNextOperation("pool-a", errors.New("1 of 4 nodes failed"))

		mustSubmit(t, planA, time.Now())
		mustSubmit(t, planB, time.Now())
		// Third pool hits MaxInFlight=2 while pool-a and pool-b are running.
		if got, want := mgr.Submit(planC, time.Now()), (Decision{Reason: ReasonInFlightLimit}); got != want {
			t.Fatalf("Submit(%q) at MaxInFlight=2 = %+v, want %+v", planC.NodePoolName, got, want)
		}

		synctest.Wait()
		// Both worker goroutines called MarkRunning and await the 10s op.
		if entryA, found := mgr.State("pool-a", time.Now()); !found || entryA.State != StateRunning {
			t.Fatalf("State(%q) mid-op = (%+v, %v), want Running", "pool-a", entryA, found)
		}

		// Advance virtual clock by 10s so both operations finish:
		// pool-a -> StateBackoff (5m), pool-b -> StateSettling (10m).
		time.Sleep(10 * time.Second)
		synctest.Wait()

		entryA, okA := mgr.State("pool-a", time.Now())
		if !okA || entryA.State != StateBackoff || !entryA.AcceptedByGKE || !entryA.Predicted() {
			t.Fatalf("State(%q) after failed op = (%+v, %v), want predicted Backoff", "pool-a", entryA, okA)
		}
		entryB, okB := mgr.State("pool-b", time.Now())
		if !okB || entryB.State != StateSettling {
			t.Fatalf("State(%q) after succeeded op = (%+v, %v), want Settling", "pool-b", entryB, okB)
		}

		// With 0 operations in flight now, pool-c can be admitted immediately.
		mustSubmit(t, planC, time.Now())
		time.Sleep(10 * time.Second)
		synctest.Wait()
		mgr.Settled("pool-c", time.Now())

		// Resubmitting planA while its 5m backoff is active must be rejected
		// with ReasonBackoff and the expected RetryAt deadline.
		if got, want := mgr.Submit(planA, time.Now()), (Decision{Reason: ReasonBackoff, RetryAt: entryA.Until}); got != want {
			t.Fatalf("Submit(%q) during backoff = %+v, want %+v", planA.NodePoolName, got, want)
		}

		// Advance to pool-a's backoff deadline and re-submit planA; it succeeds.
		time.Sleep(time.Until(entryA.Until))
		synctest.Wait()
		mustSubmit(t, planA, time.Now())
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if retryEntry, found := mgr.State("pool-a", time.Now()); !found || retryEntry.State != StateSettling {
			t.Fatalf("State(%q) after retry succeeded = (%+v, %v), want Settling", "pool-a", retryEntry, found)
		}
		mgr.Settled("pool-a", time.Now())

		// Advance past SettleTimeout so pool-b's unconfirmed entry expires.
		time.Sleep(DefaultSettleTimeout)
		synctest.Wait()
		if entries := mgr.Entries(time.Now()); len(entries) != 0 {
			t.Errorf("Entries() after all pools settled/expired = %+v, want empty", entries)
		}
	})
}

func TestOperationManager_SynctestFakeUpdaterStaleOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		updater := newFakeAsyncUpdater()
		var mgr *OperationManager
		var mustSubmit func(t *testing.T, plan *Plan, now time.Time) AttemptID
		mgr, mustSubmit = newTestManager(ManagerOptions{
			MaxInFlight: 2,
			Dispatch: func(plan *Plan, attempt AttemptID) error {
				updater.start(mgr, plan.NodePoolName, attempt)
				return nil
			},
		})

		// Case 1: Forget while a worker is mid-operation; when the worker
		// finishes, its stale MarkSucceeded must not resurrect the entry.
		mustSubmit(t, testPlan("pool-forget", "v1"), time.Now())
		synctest.Wait()
		if entry, found := mgr.State("pool-forget", time.Now()); !found || entry.State != StateRunning {
			t.Fatalf("State(%q) mid-op = (%+v, %v), want Running", "pool-forget", entry, found)
		}
		mgr.Forget("pool-forget")

		// Case 2: A new plan cannot replace an in-flight operation directly,
		// and after Forget + submitting a replacement plan (running 30s), the
		// old worker's failure at t=10s must not disturb the new attempt.
		planV1 := testPlan("pool-change", "v1")
		planV2 := testPlan("pool-change", "v2")
		updater.failNextOperation("pool-change", errors.New("stale attempt failed"))
		mustSubmit(t, planV1, time.Now())
		synctest.Wait()
		if got, want := mgr.Submit(planV2, time.Now()), (Decision{Reason: ReasonInFlight}); got != want {
			t.Fatalf("Submit(%q, v2) while v1 is Running = %+v, want %+v", "pool-change", got, want)
		}

		mgr.Forget("pool-change")
		updater.setDelay(30 * time.Second)
		mustSubmit(t, planV2, time.Now())
		synctest.Wait()
		v2Running, foundV2 := mgr.State("pool-change", time.Now())
		if !foundV2 || v2Running.State != StateRunning || v2Running.Plan != planV2 {
			t.Fatalf("State(%q) after replacement submit = (%+v, %v), want Running planV2", "pool-change", v2Running, foundV2)
		}

		// At t=10s both old workers finish (pool-forget succeeds, pool-change
		// v1 fails); neither stale callback may affect current state.
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if entry, found := mgr.State("pool-forget", time.Now()); found {
			t.Errorf("State(%q) after stale worker finished = (%+v, %v), want idle", "pool-forget", entry, found)
		}
		if entry, found := mgr.State("pool-change", time.Now()); !found || entry.State != StateRunning || entry.Plan != planV2 || entry.Operation != v2Running.Operation {
			t.Errorf("State(%q) after stale v1 failure = (%+v, %v), want untouched Running planV2 (%s)", "pool-change", entry, found, v2Running.Operation)
		}

		// At t=30s planV2 finishes and transitions cleanly to StateSettling.
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if entry, found := mgr.State("pool-change", time.Now()); !found || entry.State != StateSettling || entry.Plan != planV2 {
			t.Errorf("State(%q) after planV2 finished = (%+v, %v), want Settling planV2", "pool-change", entry, found)
		}
	})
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

type fakeAsyncUpdater struct {
	mu      sync.Mutex
	seq     int
	opErrs  map[string]error
	opDelay time.Duration
}

func newFakeAsyncUpdater() *fakeAsyncUpdater {
	return &fakeAsyncUpdater{
		opErrs:  make(map[string]error),
		opDelay: 10 * time.Second,
	}
}

func (u *fakeAsyncUpdater) setDelay(d time.Duration) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.opDelay = d
}

func (u *fakeAsyncUpdater) failNextOperation(nodePoolName string, err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.opErrs[nodePoolName] = err
}

func (u *fakeAsyncUpdater) start(mgr *OperationManager, nodePoolName string, attempt AttemptID) {
	u.mu.Lock()
	u.seq++
	opName := fmt.Sprintf("op-%s-%d", nodePoolName, u.seq)
	injectedErr := u.opErrs[nodePoolName]
	delete(u.opErrs, nodePoolName)
	delay := u.opDelay
	u.mu.Unlock()

	go func() {
		mgr.MarkRunning(nodePoolName, attempt, opName, time.Now())
		time.Sleep(delay)
		if injectedErr != nil {
			mgr.FailOperation(nodePoolName, attempt, injectedErr, time.Now())
			return
		}
		mgr.MarkSucceeded(nodePoolName, attempt, time.Now())
	}()
}
