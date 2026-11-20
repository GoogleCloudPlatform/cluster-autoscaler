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

package test_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/inplace"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/inplace/test"
)

func TestFakeManager_AdmissionAndLifecycle(t *testing.T) {
	fake := test.NewFakeManager()
	var mgr inplace.Manager = fake

	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)
	planV1 := samplePlan("pool-a", "v1")
	planV2 := samplePlan("pool-a", "v2")

	// Recovering fails closed before admitting anything.
	fake.SetRecovering(true)
	if got, want := mgr.Submit(planV1, t0), (inplace.Decision{Reason: inplace.ReasonRecovering}); got != want {
		t.Fatalf("Submit while recovering = %+v, want %+v", got, want)
	}
	fake.SetRecovering(false)

	// First submission is accepted into StateAccepted.
	if got, want := mgr.Submit(planV1, t0), (inplace.Decision{Accepted: true}); got != want {
		t.Fatalf("Submit(planV1) = %+v, want %+v", got, want)
	}
	entry, found := mgr.State("pool-a", t0)
	if !found || entry.State != inplace.StateAccepted || entry.Plan != planV1 {
		t.Fatalf("State(%q) = (%+v, %v), want Accepted entry for planV1", "pool-a", entry, found)
	}

	// Duplicate submission while accepted or running is rejected with
	// ReasonInFlight.
	if got, want := mgr.Submit(planV1, t0), (inplace.Decision{Reason: inplace.ReasonInFlight}); got != want {
		t.Errorf("Submit while Accepted = %+v, want %+v", got, want)
	}
	fake.MarkRunning("pool-a", "op-1", t0.Add(time.Second))
	if got, want := mgr.Submit(planV2, t0.Add(time.Second)), (inplace.Decision{Reason: inplace.ReasonInFlight}); got != want {
		t.Errorf("Submit while Running = %+v, want %+v", got, want)
	}

	// Settling rejects submissions until Settled() is called or Until expires.
	settleUntil := t0.Add(10 * time.Minute)
	fake.MarkSettling("pool-a", t0.Add(2*time.Second), settleUntil)
	if got, want := mgr.Submit(planV1, t0.Add(3*time.Second)), (inplace.Decision{Reason: inplace.ReasonSettling, RetryAt: settleUntil}); got != want {
		t.Errorf("Submit while Settling = %+v, want %+v", got, want)
	}
	mgr.Settled("pool-a", t0.Add(3*time.Second))
	if _, ok := mgr.State("pool-a", t0.Add(4*time.Second)); ok {
		t.Errorf("State(%q) after Settled = found, want idle", "pool-a")
	}

	// The settled update is complete, so resubmitting the same plan starts
	// without AcceptedByGKE.
	if got := mgr.Submit(planV1, t0); !got.Accepted {
		t.Fatalf("Submit(planV1) after settle = %+v, want accepted", got)
	}
	if resubmitted, ok := mgr.State("pool-a", t0); !ok || resubmitted.AcceptedByGKE {
		t.Errorf("State(%q) after resubmitting a settled plan = (%+v, %v), want AcceptedByGKE=false", "pool-a", resubmitted, ok)
	}

	// Backoff after MarkRunning keeps AcceptedByGKE=true (predicting pending
	// spec without overriding existing nodes), rejects the same plan hash until
	// Until, and stays visible past Until so Predicted() holds until re-admitted.
	fake.MarkRunning("pool-a", "op-2", t0.Add(30*time.Second))
	backoffUntil := t0.Add(5 * time.Minute)
	fake.MarkBackoff("pool-a", errors.New("node failed"), 1, t0.Add(time.Minute), backoffUntil)
	if backedOff, ok := mgr.State("pool-a", t0.Add(time.Minute)); !ok || !backedOff.AcceptedByGKE || !backedOff.Predicted() || backedOff.OverridesNodes() {
		t.Errorf("State(%q) in post-accept Backoff = (%+v, %v), want AcceptedByGKE=true, Predicted=true, OverridesNodes=false", "pool-a", backedOff, ok)
	}
	if got, want := mgr.Submit(planV1, t0.Add(2*time.Minute)), (inplace.Decision{Reason: inplace.ReasonBackoff, RetryAt: backoffUntil}); got != want {
		t.Errorf("Submit same plan during Backoff = %+v, want %+v", got, want)
	}
	if expired, ok := mgr.State("pool-a", backoffUntil); !ok || expired.State != inplace.StateBackoff || !expired.AcceptedByGKE || !expired.Predicted() {
		t.Errorf("State(%q) at post-accept backoff expiry = (%+v, %v), want predicted StateBackoff", "pool-a", expired, ok)
	}
	// Settled clears a post-accept StateBackoff if the pool converged out of band.
	mgr.Settled("pool-a", backoffUntil)
	if _, ok := mgr.State("pool-a", backoffUntil); ok {
		t.Errorf("State(%q) after Settled on post-accept Backoff = found, want idle", "pool-a")
	}

	// Failed rejects the same plan indefinitely, while a changed plan hash
	// supersedes it.
	if got := mgr.Submit(planV1, backoffUntil); !got.Accepted {
		t.Fatalf("Submit(planV1) after backoff expiry = %+v, want accepted", got)
	}
	fake.MarkFailed("pool-a", errors.New("invalid label"), 1, backoffUntil.Add(time.Second))
	if got, want := mgr.Submit(planV1, backoffUntil.Add(24*time.Hour)), (inplace.Decision{Reason: inplace.ReasonFailed}); got != want {
		t.Errorf("Submit same plan while Failed = %+v, want %+v", got, want)
	}
	if got := mgr.Submit(planV2, backoffUntil.Add(24*time.Hour)); !got.Accepted {
		t.Errorf("Submit(planV2) superseding Failed planV1 = %+v, want accepted", got)
	}
}

func TestFakeManager_BusyInFlightLimitOrderingAndForget(t *testing.T) {
	fake := test.NewFakeManager()
	fake.SetMaxInFlight(1)
	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)

	// A foreign Busy operation blocks its own pool with ReasonInFlight without
	// consuming CA's in-flight cap for other pools.
	fake.MarkBusy("pool-busy", "op-foreign", t0)
	if got, want := fake.Submit(samplePlan("pool-busy", "v1"), t0), (inplace.Decision{Reason: inplace.ReasonInFlight}); got != want {
		t.Errorf("Submit on Busy pool = %+v, want %+v", got, want)
	}

	if got := fake.Submit(samplePlan("pool-b", "v1"), t0); !got.Accepted {
		t.Fatalf("Submit(%q) with 0 CA ops in flight = %+v, want accepted", "pool-b", got)
	}
	if got, want := fake.Submit(samplePlan("pool-a", "v1"), t0), (inplace.Decision{Reason: inplace.ReasonInFlightLimit}); got != want {
		t.Errorf("Submit(%q) at MaxInFlight=1 = %+v, want %+v", "pool-a", got, want)
	}

	// Forced per-pool rejection (e.g. ReasonRecentlyApplied) is honoured and
	// cleared by Forget.
	retryAt := t0.Add(5 * time.Minute)
	fake.SetRejection("pool-c", inplace.ReasonRecentlyApplied, retryAt)
	if got, want := fake.Submit(samplePlan("pool-c", "v1"), t0), (inplace.Decision{Reason: inplace.ReasonRecentlyApplied, RetryAt: retryAt}); got != want {
		t.Errorf("Submit(%q) with forced rejection = %+v, want %+v", "pool-c", got, want)
	}

	// Entries returns active entries sorted by NodePoolName.
	var gotNames []string
	for _, e := range fake.Entries(t0) {
		gotNames = append(gotNames, e.NodePoolName)
	}
	wantNames := []string{"pool-b", "pool-busy"}
	if diff := cmp.Diff(wantNames, gotNames); diff != "" {
		t.Errorf("Entries() pool names diff (-want +got):\n%s", diff)
	}

	fake.Forget("pool-b")
	fake.Forget("pool-c")
	if got := fake.Submit(samplePlan("pool-c", "v1"), t0); !got.Accepted {
		t.Errorf("Submit(%q) after Forget = %+v, want accepted", "pool-c", got)
	}
	var gotSubmitted []string
	for _, p := range fake.Submitted() {
		gotSubmitted = append(gotSubmitted, p.NodePoolName)
	}
	wantSubmitted := []string{"pool-busy", "pool-b", "pool-a", "pool-c", "pool-c"}
	if diff := cmp.Diff(wantSubmitted, gotSubmitted); diff != "" {
		t.Errorf("Submitted() pool names diff (-want +got):\n%s", diff)
	}
}

func TestFakeManager_EdgeCasesAndDirectSeeding(t *testing.T) {
	fake := test.NewFakeManager()
	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)

	// Nil or unnamed plans are rejected without recording a submission.
	if got, want := fake.Submit(nil, t0), (inplace.Decision{Reason: inplace.ReasonFailed}); got != want {
		t.Errorf("Submit(nil) = %+v, want %+v", got, want)
	}
	if got, want := fake.Submit(&inplace.Plan{}, t0), (inplace.Decision{Reason: inplace.ReasonFailed}); got != want {
		t.Errorf("Submit(empty NodePoolName) = %+v, want %+v", got, want)
	}

	// Transition helpers on unknown pools and empty SetEntry are safe no-ops.
	fake.SetEntry(inplace.Entry{State: inplace.StateRunning})
	fake.MarkRunning("missing", "op-1", t0)
	fake.MarkSettling("missing", t0, t0.Add(time.Minute))
	fake.MarkBackoff("missing", errors.New("boom"), 1, t0, t0.Add(time.Minute))
	fake.MarkFailed("missing", errors.New("boom"), 1, t0)
	if entries := fake.Entries(t0); len(entries) != 0 {
		t.Errorf("Entries() after no-op transitions = %+v, want empty", entries)
	}

	// SetEntry derives NodePoolName from Plan when omitted, records
	// AcceptedByGKE, and Settled is a no-op while the pool is still Running.
	plan := samplePlan("pool-seeded", "v1")
	fake.SetEntry(inplace.Entry{Plan: plan, State: inplace.StateRunning, Operation: "op-seeded", AcceptedByGKE: true, Since: t0})
	fake.Settled("pool-seeded", t0)
	if entry, found := fake.State("pool-seeded", t0); !found || entry.State != inplace.StateRunning || !entry.AcceptedByGKE {
		t.Errorf("State(%q) after Settled on Running entry = (%+v, %v), want Running with AcceptedByGKE=true", "pool-seeded", entry, found)
	}
	// Submitting a different hash on pool-seeded clears the old accepted hash.
	fake.MarkBackoff("pool-seeded", errors.New("node err"), 1, t0, t0.Add(5*time.Minute))
	if got := fake.Submit(samplePlan("pool-seeded", "v2"), t0.Add(time.Minute)); !got.Accepted {
		t.Fatalf("Submit(%q, v2) superseding Backoff = %+v, want accepted", "pool-seeded", got)
	}
	if entry, ok := fake.State("pool-seeded", t0.Add(time.Minute)); !ok || entry.AcceptedByGKE {
		t.Errorf("State(%q) after supersede by v2 = (%+v, %v), want AcceptedByGKE=false", "pool-seeded", entry, ok)
	}

	// ClearRejection restores normal admission without forgetting entries.
	fake.SetRejection("pool-clear", inplace.ReasonInFlightLimit, time.Time{})
	fake.ClearRejection("pool-clear")
	if got := fake.Submit(samplePlan("pool-clear", "v1"), t0); !got.Accepted {
		t.Errorf("Submit(%q) after ClearRejection = %+v, want accepted", "pool-clear", got)
	}

	// Pre-start Backoff (before MarkRunning) leaves AcceptedByGKE=false,
	// drops prediction, and expires to idle at Until.
	fake.MarkBackoff("pool-clear", errors.New("transient"), 1, t0, t0.Add(5*time.Minute))
	if entry, ok := fake.State("pool-clear", t0); !ok || entry.AcceptedByGKE || entry.Predicted() {
		t.Errorf("State(%q) in pre-start Backoff = (%+v, %v), want AcceptedByGKE=false and Predicted=false", "pool-clear", entry, ok)
	}
	if _, ok := fake.State("pool-clear", t0.Add(5*time.Minute)); ok {
		t.Errorf("State(%q) at pre-start backoff expiry = found, want idle", "pool-clear")
	}
	if got := fake.Submit(samplePlan("pool-clear", "v2"), t0.Add(5*time.Minute)); !got.Accepted {
		t.Errorf("Submit(%q, v2) after pre-start Backoff expiry = %+v, want accepted", "pool-clear", got)
	}
}

func TestFakeManager_ConcurrentAccess(t *testing.T) {
	fake := test.NewFakeManager()
	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup
	for i := range 8 {
		pool := "pool-" + string(rune('a'+i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			plan := samplePlan(pool, "v1")
			fake.Submit(plan, t0)
			fake.State(pool, t0)
			fake.MarkSettling(pool, t0, t0.Add(time.Minute))
			fake.Entries(t0)
			fake.Settled(pool, t0)
			fake.Forget(pool)
		}()
	}
	wg.Wait()
}

func samplePlan(nodePool, tier string) *inplace.Plan {
	return &inplace.Plan{
		NodePoolName: nodePool,
		CurrentSpec:  &gkeclient.NodePoolSpec{},
		DesiredSpec: &gkeclient.NodePoolSpec{
			Labels: map[string]string{"tier": tier},
		},
	}
}
