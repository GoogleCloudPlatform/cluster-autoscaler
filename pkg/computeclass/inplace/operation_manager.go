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

const (
	// DefaultInitialBackoff is the initial retry delay and repeat-application
	// spacing when ManagerOptions.InitialBackoff is non-positive.
	DefaultInitialBackoff = 5 * time.Minute
	// DefaultMaxBackoff caps exponential backoff and repeat-application spacing
	// when ManagerOptions.MaxBackoff is non-positive.
	DefaultMaxBackoff = time.Hour
	// DefaultStuckFailingThreshold is the consecutive failure or repeated
	// application count at which OperationManager.StuckFailing reports true when
	// ManagerOptions.StuckFailingThreshold is non-positive.
	DefaultStuckFailingThreshold = 5
	// DefaultSettleTimeout bounds how long a completed plan waits in
	// StateSettling when ManagerOptions.SettleTimeout is non-positive.
	DefaultSettleTimeout = 10 * time.Minute
)

var _ Manager = (*OperationManager)(nil)

// AttemptID uniquely identifies one admitted execution attempt of a plan in an
// OperationManager. Worker outcome methods require the AttemptID passed to
// ManagerOptions.Dispatch so late callbacks from forgotten or superseded
// attempts are ignored without relying on *Plan pointer identity.
type AttemptID uint64

// ManagerOptions configures an OperationManager.
type ManagerOptions struct {
	// MaxInFlight bounds the concurrent CA-initiated operations in flight
	// across the cluster. Values below 1 default to 1.
	MaxInFlight int
	// InitialBackoff is the delay after the first retryable failure of a plan
	// and the minimum spacing before re-applying an identical completed plan,
	// counted from the end of settling. Doubles on each consecutive failure or
	// repetition up to MaxBackoff.
	InitialBackoff time.Duration
	// MaxBackoff caps the exponential growth of InitialBackoff.
	MaxBackoff time.Duration
	// StuckFailingThreshold is the consecutive failure or repeated application
	// count at or above which StuckFailing reports true for status and alerting
	// visibility without stopping retries.
	StuckFailingThreshold int
	// SettleTimeout bounds how long a completed plan waits in StateSettling for
	// GKE's reported specification to satisfy the plan before becoming idle.
	SettleTimeout time.Duration
	// Recovering starts the manager in its fail-closed startup recovery gate
	// (rejecting submissions with ReasonRecovering) until CompleteRecovery is
	// called.
	Recovering bool
	// Dispatch queues an admitted plan for execution and returns without
	// waiting for it to run. Submit calls it synchronously, after releasing
	// the manager lock, each time it admits a plan into StateAccepted, passing
	// the unique AttemptID that worker outcome callbacks must echo back. A
	// non-nil error means the plan was not queued and no outcome will be
	// reported for it; Submit then records a retryable failure for the plan
	// and rejects it with ReasonBackoff. May be nil in tests that do not drive
	// worker outcomes.
	Dispatch func(plan *Plan, attempt AttemptID) error
}

// OperationManager is the synchronised, goroutine-free Manager implementation
// shared between the autoscaling loop and out-of-loop node updater workers.
//
// All methods are safe for concurrent use and never block on RPCs or worker
// execution.
type OperationManager struct {
	mu          sync.Mutex
	opts        ManagerOptions
	recovering  bool
	nextAttempt AttemptID
	entries     map[string]*trackedEntry
	history     map[string]*planHistory
}

type trackedEntry struct {
	entry   Entry
	attempt AttemptID
	// predictUntil bounds how long a post-start (AcceptedByGKE) StateBackoff
	// entry stays visible past Entry.Until without a retry submission, so an
	// abandoned plan (for example after a ComputeClass revert) cannot predict
	// forever even if the caller does not call Forget.
	predictUntil time.Time
}

type planHistory struct {
	hash     string
	failures int
	// acceptedByGKE reports whether GKE accepted an operation for the plan in
	// an update that has not completed yet, so that the node pool may be
	// partially updated.
	acceptedByGKE bool
	// applied counts the consecutive completed applications of the plan, and
	// lastApplied is when the latest one stopped settling. Repeat spacing is
	// derived from both.
	applied     int
	lastApplied time.Time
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
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = DefaultMaxBackoff
	}
	if opts.MaxBackoff < opts.InitialBackoff {
		opts.MaxBackoff = opts.InitialBackoff
	}
	if opts.StuckFailingThreshold <= 0 {
		opts.StuckFailingThreshold = DefaultStuckFailingThreshold
	}
	if opts.SettleTimeout <= 0 {
		opts.SettleTimeout = DefaultSettleTimeout
	}
	return &OperationManager{
		opts:       opts,
		recovering: opts.Recovering,
		entries:    make(map[string]*trackedEntry),
		history:    make(map[string]*planHistory),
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
//  4. An identical plan was not completed too recently (not
//     ReasonRecentlyApplied).
//  5. Active CA-initiated operations are below MaxInFlight (not
//     ReasonInFlightLimit).
//
// An admitted plan is handed to ManagerOptions.Dispatch. If Dispatch fails,
// the attempt is recorded as a retryable failure and the plan is rejected
// with ReasonBackoff, so that a plan nobody will execute does not stay in
// StateAccepted holding a MaxInFlight slot.
func (m *OperationManager) Submit(plan *Plan, now time.Time) Decision {
	decision, attempt, dispatch := m.admit(plan, now)
	if dispatch == nil {
		return decision
	}
	if err := dispatch(plan, attempt); err != nil {
		return m.failDispatch(plan.NodePoolName, attempt, err, now)
	}
	return decision
}

// State implements Manager.
func (m *OperationManager) State(nodePoolName string, now time.Time) (Entry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	tracked, found := m.entries[nodePoolName]
	if !found {
		return Entry{}, false
	}
	return tracked.entry, true
}

// Entries implements Manager.
func (m *OperationManager) Entries(now time.Time) []Entry {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	result := make([]Entry, 0, len(m.entries))
	for _, tracked := range m.entries {
		result = append(result, tracked.entry)
	}
	slices.SortFunc(result, func(a, b Entry) int {
		return cmp.Compare(a.NodePoolName, b.NodePoolName)
	})
	return result
}

// Settled implements Manager. Repeat spacing for the settled plan counts from
// now.
func (m *OperationManager) Settled(nodePoolName string, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	tracked, found := m.entries[nodePoolName]
	if !found {
		return
	}
	switch tracked.entry.State {
	case StateSettling:
		m.endSettlingLocked(&tracked.entry, now)
	case StateBackoff:
		if tracked.entry.AcceptedByGKE {
			delete(m.entries, nodePoolName)
			if history := m.history[nodePoolName]; history != nil {
				history.failures = 0
				history.acceptedByGKE = false
			}
		}
	}
}

// Forget implements Manager. Any outcome later reported for an already-running
// operation of nodePoolName is discarded.
func (m *OperationManager) Forget(nodePoolName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.entries, nodePoolName)
	delete(m.history, nodePoolName)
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

// MarkRunning records that GKE accepted an UpdateNodePool request for attempt
// on nodePoolName and started opName. From then until MarkSucceeded completes
// the update, failures of that plan never enter StateFailed, because GKE may
// already have swapped the instance template or patched a subset of nodes.
func (m *OperationManager) MarkRunning(nodePoolName string, attempt AttemptID, opName string, now time.Time) {
	if nodePoolName == "" || attempt == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.attempt != attempt {
		return
	}
	entry := &tracked.entry
	if entry.State != StateAccepted && entry.State != StateRunning {
		return
	}
	history := m.historyLocked(entry.Plan)
	history.acceptedByGKE = true
	entry.State = StateRunning
	entry.Operation = opName
	entry.AcceptedByGKE = true
	entry.Since = now
	entry.Until = time.Time{}
}

// MarkSucceeded records that all operations of attempt on nodePoolName finished
// successfully, transitioning the node pool to StateSettling until Settled is
// called or SettleTimeout elapses.
//
// This completes the update. A later submission of the same plan, for example
// after the node pool was reverted out of band, starts over as if GKE had
// never accepted an operation for it.
func (m *OperationManager) MarkSucceeded(nodePoolName string, attempt AttemptID, now time.Time) {
	if nodePoolName == "" || attempt == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.attempt != attempt {
		return
	}
	entry := &tracked.entry
	if entry.State != StateAccepted && entry.State != StateRunning {
		return
	}
	history := m.historyLocked(entry.Plan)
	history.failures = 0
	history.acceptedByGKE = false
	history.applied++
	entry.State = StateSettling
	entry.Operation = ""
	entry.Error = nil
	entry.AcceptedByGKE = true
	entry.Since = now
	entry.Until = now.Add(m.opts.SettleTimeout)
}

// FailRequest records a failure to start a GKE operation for attempt on
// nodePoolName.
//
// When retryable is false and GKE has not accepted any operation for this
// (node pool, plan hash) in the current update, the entry enters StateFailed
// until superseded by a different plan. Otherwise the entry enters
// StateBackoff with exponential delay.
func (m *OperationManager) FailRequest(nodePoolName string, attempt AttemptID, err error, retryable bool, now time.Time) {
	if nodePoolName == "" || attempt == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.attempt != attempt {
		return
	}
	entry := &tracked.entry
	if entry.State != StateAccepted && entry.State != StateRunning {
		return
	}
	history := m.historyLocked(entry.Plan)
	terminal := !retryable && entry.State == StateAccepted && !history.acceptedByGKE
	m.recordFailureLocked(tracked, history, err, terminal, now)
}

// FailOperation records a failure of an already-started GKE operation for
// attempt on nodePoolName.
//
// Failures after GKE accepted the operation never enter StateFailed: the pool
// may be partially updated, so the entry always enters StateBackoff (doubling
// up to MaxBackoff) and retries indefinitely until convergence or supersede.
func (m *OperationManager) FailOperation(nodePoolName string, attempt AttemptID, err error, now time.Time) {
	if nodePoolName == "" || attempt == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.attempt != attempt || tracked.entry.State != StateRunning {
		return
	}
	entry := &tracked.entry
	history := m.historyLocked(entry.Plan)
	history.acceptedByGKE = true
	m.recordFailureLocked(tracked, history, err, false, now)
}

// MarkBusy records a foreign or unadopted GKE operation running on nodePoolName
// in StateBusy. It applies only to a node pool that is idle or already Busy.
// An entry that tracks a CA-initiated plan is left untouched, so that the plan
// keeps its prediction, backoff, or terminal failure while the foreign
// operation runs.
//
// TODO(b/586887640): Add a transition that defers a CA plan whose request was
// rejected because a foreign operation is running, instead of backing it off.
func (m *OperationManager) MarkBusy(nodePoolName, opName string, now time.Time) {
	if nodePoolName == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	if tracked, found := m.entries[nodePoolName]; found && tracked.entry.State != StateBusy {
		return
	}
	m.entries[nodePoolName] = &trackedEntry{
		entry: Entry{
			NodePoolName: nodePoolName,
			State:        StateBusy,
			Operation:    opName,
			Since:        now,
		},
	}
}

// ClearBusy clears a StateBusy entry on nodePoolName when the watched foreign
// operation completes. If opName is non-empty, the entry is cleared only when
// Entry.Operation matches opName.
func (m *OperationManager) ClearBusy(nodePoolName, opName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.entry.State != StateBusy {
		return
	}
	if opName != "" && tracked.entry.Operation != opName {
		return
	}
	delete(m.entries, nodePoolName)
}

// StuckFailing reports whether plan fails to converge on its node pool: its
// request was rejected terminally before GKE started an operation
// (StateFailed), its last StuckFailingThreshold or more attempts failed in a
// row, or the same plan hash has been applied StuckFailingThreshold or more
// times in a row without converging (for example repeated settle timeouts or
// rapid out-of-band reverts). Repeated-application counts decay after
// 2*MaxBackoff of idle time since settling so occasional reverts do not
// accumulate indefinitely.
//
// Only plan itself is considered. A node pool is not reported for a failing
// plan that the caller no longer wants, or that a different plan is waiting to
// replace.
func (m *OperationManager) StuckFailing(plan *Plan, now time.Time) bool {
	if plan == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)
	m.decayAppliedLocked(plan.NodePoolName, now)
	history := m.history[plan.NodePoolName]
	if history == nil || history.hash != plan.Hash() {
		return false
	}
	if tracked := m.entries[plan.NodePoolName]; tracked != nil && tracked.entry.State == StateFailed {
		return true
	}
	return history.failures >= m.opts.StuckFailingThreshold || history.applied >= m.opts.StuckFailingThreshold
}

func (m *OperationManager) admit(plan *Plan, now time.Time) (Decision, AttemptID, func(*Plan, AttemptID) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.expireLocked(now)

	if plan == nil || plan.NodePoolName == "" {
		return Decision{Reason: ReasonFailed}, 0, nil
	}
	name := plan.NodePoolName
	hash := plan.Hash()
	if m.recovering {
		m.refreshPostBackoffLocked(name, hash, now)
		return Decision{Reason: ReasonRecovering}, 0, nil
	}

	if tracked, found := m.entries[name]; found {
		entry := &tracked.entry
		switch entry.State {
		// TODO(b/586886550): Support adopting recovered StateBusy entries.
		case StateAccepted, StateRunning, StateBusy:
			return Decision{Reason: ReasonInFlight}, 0, nil
		// Hold off any new plan while settling: GKE's reported spec has not yet
		// caught up with the just-completed operation, so wait for Settled
		// (typically the next cluster refresh) or SettleTimeout before computing
		// and admitting a follow-up update.
		case StateSettling:
			return Decision{Reason: ReasonSettling, RetryAt: entry.Until}, 0, nil
		case StateBackoff:
			if entry.Plan != nil && entry.Plan.Hash() == hash {
				if !entry.Until.IsZero() && now.Before(entry.Until) {
					return Decision{Reason: ReasonBackoff, RetryAt: entry.Until}, 0, nil
				}
				// Backoff elapsed while AcceptedByGKE kept the entry alive for
				// prediction; extend its retention window and fall through
				// without deleting it so a rejected retry (e.g.
				// ReasonInFlightLimit) preserves Predicted() while the plan is
				// still being submitted.
				tracked.predictUntil = now.Add(m.postBackoffRetention())
			} else {
				// Superseding with a different plan intentionally resets
				// acceptedByGKE: AcceptedByGKE drives Entry.Predicted() for the
				// current plan, so inheriting it onto the new plan would falsely
				// predict an unaccepted spec if the new plan is rejected
				// pre-start, and would mask a permanent rejection behind
				// retries instead of surfacing StateFailed.
				delete(m.entries, name)
				delete(m.history, name)
			}
		case StateFailed:
			if entry.Plan != nil && entry.Plan.Hash() == hash {
				return Decision{Reason: ReasonFailed}, 0, nil
			}
			delete(m.entries, name)
			delete(m.history, name)
		}
	}

	m.decayAppliedLocked(name, now)
	history := m.history[name]
	if history == nil || history.hash != hash {
		history = &planHistory{hash: hash}
	}
	if history.applied > 0 {
		retryAt := history.lastApplied.Add(m.backoff(history.applied))
		if now.Before(retryAt) {
			return Decision{Reason: ReasonRecentlyApplied, RetryAt: retryAt}, 0, nil
		}
	}

	if m.inFlightLocked() >= m.opts.MaxInFlight {
		return Decision{Reason: ReasonInFlightLimit}, 0, nil
	}

	m.history[name] = history
	m.nextAttempt++
	attempt := m.nextAttempt
	// Prediction starts here, before anything is sent to GKE: an Accepted
	// entry is already Predicted and overrides the nodes of its node pool, so
	// that the loop submitting the plan simulates the converged node pool in
	// its own scale-up. Otherwise that scale-up still acts on the stale
	// specification and can, for example, grow the node pool for pods that a
	// newly added taint repels.
	// TODO(b/586888181, b/586887602, b/586887640): Bound in-flight entry
	// lifetimes across StateAccepted, StateRunning, and StateBusy so a dropped
	// worker or operation-watcher callback cannot wedge a pool or consume
	// MaxInFlight until CA restarts. The node updater (b/586888181) should
	// report a queued StateAccepted plan that misses its deadline as a
	// retryable failure, and the operation watcher (b/586887602, b/586887640)
	// should guarantee terminal callbacks for StateRunning and StateBusy.
	m.entries[name] = &trackedEntry{
		entry: Entry{
			NodePoolName:  name,
			Plan:          plan,
			State:         StateAccepted,
			Since:         now,
			Attempts:      history.failures,
			AcceptedByGKE: history.acceptedByGKE,
		},
		attempt: attempt,
	}
	return Decision{Accepted: true}, attempt, m.opts.Dispatch
}

// failDispatch records a retryable failure for a plan that Dispatch could not
// queue, which backs the plan off and releases its MaxInFlight slot.
func (m *OperationManager) failDispatch(nodePoolName string, attempt AttemptID, err error, now time.Time) Decision {
	m.mu.Lock()
	defer m.mu.Unlock()
	tracked, found := m.entries[nodePoolName]
	if !found || tracked.attempt != attempt || tracked.entry.State != StateAccepted {
		// The entry changed while Dispatch ran outside the lock, for example
		// because Forget dropped it, so there is nothing left to back off.
		return Decision{Reason: ReasonBackoff}
	}
	entry := &tracked.entry
	m.recordFailureLocked(tracked, m.historyLocked(entry.Plan), err, false, now)
	return Decision{Reason: ReasonBackoff, RetryAt: entry.Until}
}

func (m *OperationManager) recordFailureLocked(tracked *trackedEntry, history *planHistory, err error, terminal bool, now time.Time) {
	entry := &tracked.entry
	history.failures++
	history.applied = 0
	entry.Operation = ""
	entry.Error = err
	entry.Attempts = history.failures
	entry.AcceptedByGKE = history.acceptedByGKE
	entry.Since = now
	if terminal {
		entry.State = StateFailed
		entry.Until = time.Time{}
		tracked.predictUntil = time.Time{}
		klog.Errorf("In-place update request for node pool %s rejected terminally before operation start: %v", entry.NodePoolName, err)
		return
	}
	delay := m.backoff(history.failures)
	entry.State = StateBackoff
	entry.Until = now.Add(delay)
	if entry.AcceptedByGKE {
		tracked.predictUntil = entry.Until.Add(m.postBackoffRetention())
	} else {
		tracked.predictUntil = time.Time{}
	}
	klog.Warningf("In-place update of node pool %s failed (attempt %d): %v; backing off until %s", entry.NodePoolName, history.failures, err, entry.Until.Format(time.RFC3339))
}

func (m *OperationManager) postBackoffRetention() time.Duration {
	return m.opts.MaxBackoff
}

// decayAppliedLocked resets consecutive repeat-application history once the
// node pool has been idle for at least 2*MaxBackoff since settling. Using
// 2*MaxBackoff (strictly above the MaxBackoff repeat spacing) keeps a
// genuinely stuck loop above threshold without flapping while letting
// occasional out-of-band reverts hours or months apart start fresh.
func (m *OperationManager) decayAppliedLocked(name string, now time.Time) {
	if _, active := m.entries[name]; active {
		return
	}
	history := m.history[name]
	if history == nil || history.applied == 0 || history.lastApplied.IsZero() {
		return
	}
	if !now.Before(history.lastApplied.Add(2 * m.opts.MaxBackoff)) {
		history.applied = 0
		history.lastApplied = time.Time{}
	}
}

func (m *OperationManager) refreshPostBackoffLocked(name, hash string, now time.Time) {
	tracked, found := m.entries[name]
	if !found {
		return
	}
	entry := &tracked.entry
	if entry.State == StateBackoff && entry.AcceptedByGKE && entry.Plan != nil && entry.Plan.Hash() == hash && !now.Before(entry.Until) {
		tracked.predictUntil = now.Add(m.postBackoffRetention())
	}
}

func (m *OperationManager) historyLocked(plan *Plan) *planHistory {
	hash := plan.Hash()
	history := m.history[plan.NodePoolName]
	if history == nil || history.hash != hash {
		history = &planHistory{hash: hash}
		m.history[plan.NodePoolName] = history
	}
	return history
}

// endSettlingLocked makes the settling node pool of entry idle at the given
// time, from which the spacing of repeated identical plans is counted.
func (m *OperationManager) endSettlingLocked(entry *Entry, at time.Time) {
	if history := m.history[entry.NodePoolName]; history != nil {
		history.lastApplied = at
	}
	delete(m.entries, entry.NodePoolName)
}

func (m *OperationManager) expireLocked(now time.Time) {
	for name, tracked := range m.entries {
		entry := &tracked.entry
		switch entry.State {
		case StateBackoff:
			if entry.Until.IsZero() || now.Before(entry.Until) {
				continue
			}
			if !entry.AcceptedByGKE || (!tracked.predictUntil.IsZero() && !now.Before(tracked.predictUntil)) {
				delete(m.entries, name)
			}
		case StateSettling:
			if !entry.Until.IsZero() && !now.Before(entry.Until) {
				klog.Warningf("GKE did not report the expected spec for node pool %s within %s; marking idle", name, m.opts.SettleTimeout)
				m.endSettlingLocked(entry, entry.Until)
			}
		}
	}
}

func (m *OperationManager) inFlightLocked() int {
	count := 0
	for _, tracked := range m.entries {
		if tracked.entry.InFlight() {
			count++
		}
	}
	return count
}

func (m *OperationManager) backoff(count int) time.Duration {
	if count <= 1 {
		return m.opts.InitialBackoff
	}
	delay := m.opts.InitialBackoff
	for i := 1; i < count && delay < m.opts.MaxBackoff; i++ {
		if delay > m.opts.MaxBackoff/2 {
			return m.opts.MaxBackoff
		}
		delay *= 2
	}
	if delay > m.opts.MaxBackoff {
		return m.opts.MaxBackoff
	}
	return delay
}
