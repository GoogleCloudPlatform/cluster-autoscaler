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
	"cmp"
	"slices"
	"sync"
	"time"

	"k8s.io/klog/v2"
)

// DefaultInitialBackoff is the initial retry delay when
// ManagerOptions.InitialBackoff is non-positive.
const DefaultInitialBackoff = 5 * time.Minute

var _ Manager = (*OperationManager)(nil)

// ManagerOptions configures an OperationManager.
type ManagerOptions struct {
	// MaxInFlight bounds the concurrent CA-initiated operations in flight
	// across the cluster. Values below 1 default to 1.
	MaxInFlight int
	// InitialBackoff is the delay after a retryable failure of a plan.
	InitialBackoff time.Duration
	// Recovering starts the manager in its fail-closed startup recovery gate
	// (rejecting submissions with ReasonRecovering) until CompleteRecovery is
	// called.
	Recovering bool
	// Dispatch queues an admitted plan for execution and returns without
	// waiting for it to run. Submit calls it synchronously, after releasing
	// the manager lock, each time it admits a plan into StateAccepted. A
	// non-nil error means the plan was not queued and no outcome will be
	// reported for it; Submit then backs the plan off for InitialBackoff and
	// rejects it with ReasonBackoff. May be nil in tests that drive outcome
	// transitions directly.
	Dispatch func(plan *Plan) error
}

// OperationManager is the synchronised, goroutine-free Manager implementation
// shared between the autoscaling loop and out-of-loop node updater workers.
//
// All methods are safe for concurrent use and never block on RPCs or worker
// execution.
type OperationManager struct {
	mu         sync.Mutex
	opts       ManagerOptions
	recovering bool
	entries    map[string]*Entry
}

// NewOperationManager returns an OperationManager configured with opts,
// substituting package defaults for unset bounds and durations.
func NewOperationManager(opts ManagerOptions) *OperationManager {
	if opts.MaxInFlight < 1 {
		opts.MaxInFlight = 1
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = DefaultInitialBackoff
	}
	return &OperationManager{
		opts:       opts,
		recovering: opts.Recovering,
		entries:    make(map[string]*Entry),
	}
}

// Submit implements Manager.
//
// Admission checks run in strict order:
//  1. Startup recovery has completed (not ReasonRecovering).
//  2. No CA-initiated or foreign operation is running on the node pool
//     (not ReasonInFlight).
//  3. The node pool is not settling, and is not backed off or terminally failed
//     for the same plan hash (a different plan hash supersedes StateBackoff or
//     StateFailed).
//  4. Active CA-initiated operations are below MaxInFlight (not
//     ReasonInFlightLimit).
//
// An admitted plan is handed to ManagerOptions.Dispatch. If Dispatch fails,
// the plan is backed off and rejected with ReasonBackoff instead, so that a
// plan nobody will execute neither holds a MaxInFlight slot nor stays
// predicted.
func (m *OperationManager) Submit(plan *Plan, now time.Time) Decision {
	decision, dispatch := m.admit(plan, now)
	if dispatch == nil {
		return decision
	}
	if err := dispatch(plan); err != nil {
		return m.failDispatch(plan, err, now)
	}
	return decision
}

// State implements Manager.
func (m *OperationManager) State(nodePoolName string, now time.Time) (Entry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	entry, found := m.entries[nodePoolName]
	if !found {
		return Entry{}, false
	}
	return *entry, true
}

// Entries implements Manager.
func (m *OperationManager) Entries(now time.Time) []Entry {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	result := make([]Entry, 0, len(m.entries))
	for _, entry := range m.entries {
		result = append(result, *entry)
	}
	slices.SortFunc(result, func(a, b Entry) int {
		return cmp.Compare(a.NodePoolName, b.NodePoolName)
	})
	return result
}

// Settled implements Manager.
func (m *OperationManager) Settled(nodePoolName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry, found := m.entries[nodePoolName]; found && entry.State == StateSettling {
		delete(m.entries, nodePoolName)
	}
}

// Forget implements Manager. Any outcome later reported for an already-running
// operation of nodePoolName is discarded.
func (m *OperationManager) Forget(nodePoolName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.entries, nodePoolName)
}

// CompleteRecovery lifts the startup recovery gate so subsequent Submit calls
// can be admitted.
func (m *OperationManager) CompleteRecovery() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recovering = false
}

// Recovering reports whether the manager is still in its fail-closed startup
// recovery gate.
func (m *OperationManager) Recovering() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.recovering
}

func (m *OperationManager) admit(plan *Plan, now time.Time) (Decision, func(*Plan) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)

	if plan == nil || plan.NodePoolName == "" {
		return Decision{Reason: ReasonFailed}, nil
	}
	if m.recovering {
		return Decision{Reason: ReasonRecovering}, nil
	}

	name := plan.NodePoolName
	hash := plan.Hash()
	if entry, found := m.entries[name]; found {
		switch entry.State {
		// TODO(b/586886550): Support adopting recovered StateBusy entries.
		case StateAccepted, StateRunning, StateBusy:
			return Decision{Reason: ReasonInFlight}, nil
		// Hold off any new plan while settling: GKE's reported spec has not yet
		// caught up with the just-completed operation, so wait for Settled
		// (typically the next cluster refresh) or SettleTimeout before computing
		// and admitting a follow-up update.
		case StateSettling:
			return Decision{Reason: ReasonSettling, RetryAt: entry.Until}, nil
		case StateBackoff:
			if entry.Plan != nil && entry.Plan.Hash() == hash {
				return Decision{Reason: ReasonBackoff, RetryAt: entry.Until}, nil
			}
			delete(m.entries, name)
		case StateFailed:
			if entry.Plan != nil && entry.Plan.Hash() == hash {
				return Decision{Reason: ReasonFailed}, nil
			}
			delete(m.entries, name)
		}
	}

	if m.inFlightLocked() >= m.opts.MaxInFlight {
		return Decision{Reason: ReasonInFlightLimit}, nil
	}

	// Prediction starts here, before anything is sent to GKE: an Accepted
	// entry is already Predicted and overrides the nodes of its node pool, so
	// that the loop submitting the plan simulates the converged node pool in
	// its own scale-up. Otherwise that scale-up still acts on the stale
	// specification and can, for example, grow the node pool for pods that a
	// newly added taint repels.
	// TODO(b/586888181): Bound how long a plan may wait for a worker in
	// StateAccepted. The node updater should report a plan that stayed queued
	// past a deadline as a retryable failure, ending its prediction until the
	// retry.
	m.entries[name] = &Entry{
		NodePoolName: name,
		Plan:         plan,
		State:        StateAccepted,
		Since:        now,
	}
	return Decision{Accepted: true}, m.opts.Dispatch
}

// failDispatch backs off a plan that Dispatch could not queue, which releases
// its MaxInFlight slot and ends its prediction until the backoff expires.
func (m *OperationManager) failDispatch(plan *Plan, err error, now time.Time) Decision {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, found := m.entries[plan.NodePoolName]
	if !found || entry.Plan != plan || entry.State != StateAccepted {
		// The entry changed while Dispatch ran outside the lock, for example
		// because Forget dropped it, so there is nothing left to back off.
		return Decision{Reason: ReasonBackoff}
	}
	entry.State = StateBackoff
	entry.Error = err
	entry.Attempts++
	entry.Since = now
	entry.Until = now.Add(m.opts.InitialBackoff)
	klog.Warningf("In-place update of node pool %s could not be dispatched: %v; backing off until %s", entry.NodePoolName, err, entry.Until.Format(time.RFC3339))
	return Decision{Reason: ReasonBackoff, RetryAt: entry.Until}
}

func (m *OperationManager) expireLocked(now time.Time) {
	for name, entry := range m.entries {
		switch entry.State {
		case StateBackoff, StateSettling:
			if !entry.Until.IsZero() && !now.Before(entry.Until) {
				delete(m.entries, name)
			}
		}
	}
}

func (m *OperationManager) inFlightLocked() int {
	count := 0
	for _, entry := range m.entries {
		if entry.InFlight() {
			count++
		}
	}
	return count
}
