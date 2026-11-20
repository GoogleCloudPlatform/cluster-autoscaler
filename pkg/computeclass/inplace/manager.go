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
	"fmt"
	"time"
)

// State represents the lifecycle phase of a node pool in a Manager. A node pool
// without an entry in the manager is idle.
type State string

const (
	// StateAccepted means the plan was admitted and queued for execution, and
	// its GKE operation has not started yet.
	StateAccepted State = "Accepted"
	// StateRunning means a CA-initiated GKE operation for the plan is in
	// progress on the node pool.
	StateRunning State = "Running"
	// StateSettling means the GKE operation finished successfully and the
	// manager is waiting for GKE's reported node pool specification to reflect
	// the desired state.
	StateSettling State = "Settling"
	// StateBackoff means the last attempt failed with a retryable error. Once
	// Entry.Until is reached, a pre-start backoff (!AcceptedByGKE) becomes idle,
	// while a post-start backoff (AcceptedByGKE) remains visible so Predicted
	// holds while retries await admission (for example under
	// ReasonInFlightLimit or ReasonRecovering), until re-admitted, settled,
	// superseded, forgotten, or its post-backoff retention window elapses.
	StateBackoff State = "Backoff"
	// StateFailed means the request was rejected before GKE started an
	// operation; the node pool remains failed until superseded by a different
	// plan or forgotten.
	StateFailed State = "Failed"
	// StateBusy means an operation that CA did not start (or found running on
	// startup recovery and has not yet adopted) is running on the node pool.
	StateBusy State = "Busy"
)

// Entry holds the operational state tracked by a Manager for a single node
// pool.
type Entry struct {
	// NodePoolName is always populated, including for StateBusy entries where
	// Plan is nil.
	NodePoolName string
	// Plan is the CA-initiated update plan, or nil when State is StateBusy for
	// a foreign or unadopted operation.
	Plan *Plan
	// State is the current lifecycle phase of the node pool.
	State State
	// Operation is the name of the running GKE operation, if any.
	Operation string
	// Error is the error from the most recent failed attempt, if any.
	Error error
	// Since is when the entry entered State.
	Since time.Time
	// Until is when a StateBackoff entry expires or a StateSettling entry stops
	// waiting for the reported specification. Zero for other states.
	Until time.Time
	// Attempts is the number of failed attempts recorded for Plan.
	Attempts int
	// AcceptedByGKE reports whether GKE has accepted at least one operation
	// for Plan during this update, meaning the node pool's instance template
	// may already carry Plan.DesiredSpec even if the latest attempt is in
	// StateBackoff. An update lasts until an operation for Plan succeeds, so
	// a completed plan that is submitted again starts over.
	AcceptedByGKE bool
}

// InFlight reports whether the entry counts against CA's concurrent in-place
// operation budget.
func (e Entry) InFlight() bool {
	return e.State == StateAccepted || e.State == StateRunning
}

// Predicted reports whether Entry.Plan shapes the pending node pool
// specification and upcoming-node template for the node pool.
//
// Prediction holds while an operation is actively converging (StateAccepted,
// StateRunning, StateSettling) and across StateBackoff only once GKE has
// accepted an operation for Plan (AcceptedByGKE), when the node pool's
// instance template may already carry Plan.DesiredSpec so scale-up grows the
// updating pool rather than provisioning a duplicate node pool. Pre-start
// backoffs (!AcceptedByGKE), StateFailed, and unadopted StateBusy entries
// leave the reported specification untouched.
func (e Entry) Predicted() bool {
	if e.Plan == nil {
		return false
	}
	switch e.State {
	case StateAccepted, StateRunning, StateSettling:
		return true
	case StateBackoff:
		return e.AcceptedByGKE
	default:
		return false
	}
}

// OverridesNodes reports whether Entry.Plan should be overlaid onto existing
// nodes of the node pool in the cluster snapshot.
//
// Existing nodes are overridden only while an update is actively converging
// (StateAccepted, StateRunning, StateSettling). During StateBackoff, real Node
// objects already reflect which nodes were updated before the failure, so
// unpatched nodes do not appear to satisfy pending pods across long backoffs.
func (e Entry) OverridesNodes() bool {
	if e.Plan == nil {
		return false
	}
	return e.State == StateAccepted || e.State == StateRunning || e.State == StateSettling
}

// RejectReason identifies why Manager.Submit rejected a plan.
type RejectReason string

const (
	// ReasonRecovering means the manager has not yet completed its startup
	// operation recovery fetch and is failing closed.
	ReasonRecovering RejectReason = "Recovering"
	// ReasonInFlight means an operation (CA-initiated or foreign) is already in
	// progress on the node pool.
	ReasonInFlight RejectReason = "OperationInFlight"
	// ReasonSettling means the previous plan finished and is waiting for GKE's
	// reported node pool specification to reflect the update.
	ReasonSettling RejectReason = "Settling"
	// ReasonBackoff means an earlier attempt of the same plan failed recently
	// and is backing off until Decision.RetryAt.
	ReasonBackoff RejectReason = "Backoff"
	// ReasonFailed means the same plan was rejected terminally before GKE
	// started an operation.
	ReasonFailed RejectReason = "Failed"
	// ReasonRecentlyApplied means an identical plan completed recently and
	// re-application is spaced out until Decision.RetryAt to avoid reconfigure
	// storms.
	ReasonRecentlyApplied RejectReason = "RecentlyApplied"
	// ReasonInFlightLimit means the per-cluster limit of concurrent in-place
	// operations has been reached.
	ReasonInFlightLimit RejectReason = "InFlightLimit"
)

// Decision is the synchronous admission result returned by Manager.Submit.
type Decision struct {
	// Accepted reports whether the manager admitted the plan.
	Accepted bool
	// Reason explains why the plan was rejected when Accepted is false.
	Reason RejectReason
	// RetryAt is when a rejected plan may become eligible for admission, or
	// zero if unknown or unbounded.
	RetryAt time.Time
}

// String formats Decision for logging and diagnostics.
func (d Decision) String() string {
	if d.Accepted {
		return "accepted"
	}
	if d.RetryAt.IsZero() {
		return fmt.Sprintf("rejected (%s)", d.Reason)
	}
	return fmt.Sprintf("rejected (%s, retry at %s)", d.Reason, d.RetryAt.Format(time.RFC3339))
}

// Manager is the synchronised admission and state contract shared between the
// autoscaling loop and the out-of-loop in-place update workers.
//
// Every method is safe for concurrent use and returns immediately without
// waiting on GKE RPCs or worker execution, ensuring the autoscaling loop never
// blocks.
type Manager interface {
	// Submit admits plan for execution or rejects it with a reason and optional
	// retry timestamp. Submitting a plan with a different Hash than a
	// StateBackoff or StateFailed entry on the same node pool supersedes that
	// entry.
	//
	// Foreign StateBusy operations are rejected with ReasonInFlight.
	// TODO(b/586886550): Adopt recovered CA-initiated StateBusy operations into
	// StateRunning when a matching plan is submitted so prediction and
	// StateSettling are restored across restarts without starting a second
	// operation.
	Submit(plan *Plan, now time.Time) Decision
	// State returns the current entry for nodePoolName at now, or false if the
	// node pool is idle.
	State(nodePoolName string, now time.Time) (Entry, bool)
	// Entries returns a copy of all non-idle entries at now, ordered by
	// NodePoolName.
	Entries(now time.Time) []Entry
	// Settled marks a StateSettling node pool, or a post-start (AcceptedByGKE)
	// StateBackoff node pool, idle at now once GKE reports the specification
	// its plan converged to. It is a no-op for other states. For StateSettling,
	// the spacing of repeated identical plans (ReasonRecentlyApplied) counts
	// from now.
	Settled(nodePoolName string, now time.Time)
	// Forget removes all state and history tracked for nodePoolName, for
	// example when the node pool has disappeared or when a ComputeClass revert
	// leaves a StateBackoff or StateFailed node pool compliant against the
	// current ComputeClass so the abandoned plan is no longer wanted.
	Forget(nodePoolName string)
}
