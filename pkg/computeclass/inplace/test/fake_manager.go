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

// Package test provides test doubles for ComputeClass in-place updates.
package test

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/inplace"
)

var _ inplace.Manager = (*FakeManager)(nil)

// FakeManager is an in-memory, concurrency-safe inplace.Manager fake for
// testing loop-side components (such as the live drift detector-trigger,
// operations reconciler, and debug plan sources) without running background
// workers or GKE operations.
type FakeManager struct {
	mu             sync.Mutex
	recovering     bool
	maxInFlight    int
	entries        map[string]*inplace.Entry
	acceptedHashes map[string]string
	rejections     map[string]inplace.Decision
	submitted      []*inplace.Plan
}

// NewFakeManager returns an idle FakeManager with no in-flight cap.
func NewFakeManager() *FakeManager {
	return &FakeManager{
		entries:        make(map[string]*inplace.Entry),
		acceptedHashes: make(map[string]string),
		rejections:     make(map[string]inplace.Decision),
	}
}

// Submit implements inplace.Manager.
func (f *FakeManager) Submit(plan *inplace.Plan, now time.Time) inplace.Decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expireLocked(now)

	if plan == nil || plan.NodePoolName == "" {
		return inplace.Decision{Reason: inplace.ReasonFailed}
	}
	f.submitted = append(f.submitted, plan)

	if f.recovering {
		return inplace.Decision{Reason: inplace.ReasonRecovering}
	}
	name := plan.NodePoolName
	if forced, ok := f.rejections[name]; ok {
		return forced
	}

	hash := plan.Hash()
	if entry, found := f.entries[name]; found {
		switch entry.State {
		// TODO(b/586886550): Support adopting recovered StateBusy entries.
		case inplace.StateAccepted, inplace.StateRunning, inplace.StateBusy:
			return inplace.Decision{Reason: inplace.ReasonInFlight}
		case inplace.StateSettling:
			return inplace.Decision{Reason: inplace.ReasonSettling, RetryAt: entry.Until}
		case inplace.StateBackoff:
			if entry.Plan != nil && entry.Plan.Hash() == hash {
				if !entry.Until.IsZero() && now.Before(entry.Until) {
					return inplace.Decision{Reason: inplace.ReasonBackoff, RetryAt: entry.Until}
				}
			} else {
				delete(f.entries, name)
				delete(f.acceptedHashes, name)
			}
		case inplace.StateFailed:
			if entry.Plan.Hash() == hash {
				return inplace.Decision{Reason: inplace.ReasonFailed}
			}
			delete(f.entries, name)
			delete(f.acceptedHashes, name)
		}
	}

	if f.maxInFlight > 0 && f.inFlightLocked() >= f.maxInFlight {
		return inplace.Decision{Reason: inplace.ReasonInFlightLimit}
	}

	accepted := f.acceptedHashes[name] == hash
	if !accepted {
		delete(f.acceptedHashes, name)
	}
	f.entries[name] = &inplace.Entry{
		NodePoolName:  name,
		Plan:          plan,
		State:         inplace.StateAccepted,
		Since:         now,
		AcceptedByGKE: accepted,
	}
	return inplace.Decision{Accepted: true}
}

// State implements inplace.Manager.
func (f *FakeManager) State(nodePoolName string, now time.Time) (inplace.Entry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expireLocked(now)
	entry, found := f.entries[nodePoolName]
	if !found {
		return inplace.Entry{}, false
	}
	return *entry, true
}

// Entries implements inplace.Manager.
func (f *FakeManager) Entries(now time.Time) []inplace.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expireLocked(now)
	result := make([]inplace.Entry, 0, len(f.entries))
	for _, entry := range f.entries {
		result = append(result, *entry)
	}
	slices.SortFunc(result, func(a, b inplace.Entry) int {
		return cmp.Compare(a.NodePoolName, b.NodePoolName)
	})
	return result
}

// Settled implements inplace.Manager.
func (f *FakeManager) Settled(nodePoolName string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expireLocked(now)
	if entry, found := f.entries[nodePoolName]; found {
		if entry.State == inplace.StateSettling || (entry.State == inplace.StateBackoff && entry.AcceptedByGKE) {
			delete(f.entries, nodePoolName)
			delete(f.acceptedHashes, nodePoolName)
		}
	}
}

// Forget implements inplace.Manager.
func (f *FakeManager) Forget(nodePoolName string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, nodePoolName)
	delete(f.acceptedHashes, nodePoolName)
	delete(f.rejections, nodePoolName)
}

// SetRecovering configures whether Submit rejects all plans with
// inplace.ReasonRecovering.
func (f *FakeManager) SetRecovering(recovering bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recovering = recovering
}

// SetMaxInFlight configures the concurrent in-flight cap enforced by Submit. A
// non-positive limit disables the cap.
func (f *FakeManager) SetMaxInFlight(limit int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.maxInFlight = limit
}

// SetRejection forces Submit for nodePoolName to return a rejection with the
// given reason and retry timestamp until cleared with ClearRejection or Forget.
func (f *FakeManager) SetRejection(nodePoolName string, reason inplace.RejectReason, retryAt time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rejections[nodePoolName] = inplace.Decision{Reason: reason, RetryAt: retryAt}
}

// ClearRejection removes any forced rejection configured for nodePoolName.
func (f *FakeManager) ClearRejection(nodePoolName string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.rejections, nodePoolName)
}

// SetEntry directly installs or overwrites an Entry in the fake manager. If
// entry.NodePoolName is empty and entry.Plan is non-nil, NodePoolName is
// populated from entry.Plan.NodePoolName.
func (f *FakeManager) SetEntry(entry inplace.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if entry.NodePoolName == "" && entry.Plan != nil {
		entry.NodePoolName = entry.Plan.NodePoolName
	}
	if entry.NodePoolName == "" {
		return
	}
	copied := entry
	f.trackAcceptanceLocked(&copied)
	f.entries[entry.NodePoolName] = &copied
}

// MarkRunning transitions an existing entry for nodePoolName to
// inplace.StateRunning with opName and marks AcceptedByGKE.
func (f *FakeManager) MarkRunning(nodePoolName, opName string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, found := f.entries[nodePoolName]
	if !found {
		return
	}
	entry.State = inplace.StateRunning
	entry.Operation = opName
	entry.AcceptedByGKE = true
	f.trackAcceptanceLocked(entry)
	entry.Since = now
	entry.Until = time.Time{}
}

// MarkSettling transitions an existing entry for nodePoolName to
// inplace.StateSettling until the given deadline. This completes the update, so
// a later submission of the same plan starts without AcceptedByGKE.
func (f *FakeManager) MarkSettling(nodePoolName string, now, until time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, found := f.entries[nodePoolName]
	if !found {
		return
	}
	entry.State = inplace.StateSettling
	entry.AcceptedByGKE = true
	f.trackAcceptanceLocked(entry)
	entry.Since = now
	entry.Until = until
}

// MarkBackoff transitions an existing entry for nodePoolName to
// inplace.StateBackoff.
func (f *FakeManager) MarkBackoff(nodePoolName string, err error, attempts int, now, until time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, found := f.entries[nodePoolName]
	if !found {
		return
	}
	entry.State = inplace.StateBackoff
	entry.Operation = ""
	entry.Error = err
	entry.Attempts = attempts
	entry.Since = now
	entry.Until = until
}

// MarkFailed transitions an existing entry for nodePoolName to
// inplace.StateFailed.
func (f *FakeManager) MarkFailed(nodePoolName string, err error, attempts int, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, found := f.entries[nodePoolName]
	if !found {
		return
	}
	entry.State = inplace.StateFailed
	entry.Operation = ""
	entry.Error = err
	entry.Attempts = attempts
	entry.Since = now
	entry.Until = time.Time{}
}

// MarkBusy records a foreign or unadopted operation on nodePoolName in
// inplace.StateBusy.
func (f *FakeManager) MarkBusy(nodePoolName, opName string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[nodePoolName] = &inplace.Entry{
		NodePoolName: nodePoolName,
		State:        inplace.StateBusy,
		Operation:    opName,
		Since:        now,
	}
}

// Submitted returns a copy of all named plans passed to Submit, in call order.
func (f *FakeManager) Submitted() []*inplace.Plan {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.submitted)
}

// trackAcceptanceLocked mirrors how OperationManager carries AcceptedByGKE over
// to later submissions of the same plan: from the first operation GKE accepts
// until the update completes and the node pool settles.
func (f *FakeManager) trackAcceptanceLocked(entry *inplace.Entry) {
	switch {
	case entry.State == inplace.StateSettling:
		delete(f.acceptedHashes, entry.NodePoolName)
	case entry.AcceptedByGKE && entry.Plan != nil:
		f.acceptedHashes[entry.NodePoolName] = entry.Plan.Hash()
	}
}

func (f *FakeManager) expireLocked(now time.Time) {
	for name, entry := range f.entries {
		switch entry.State {
		case inplace.StateBackoff:
			if !entry.Until.IsZero() && !now.Before(entry.Until) && !entry.AcceptedByGKE {
				delete(f.entries, name)
			}
		case inplace.StateSettling:
			if !entry.Until.IsZero() && !now.Before(entry.Until) {
				delete(f.entries, name)
			}
		}
	}
}

func (f *FakeManager) inFlightLocked() int {
	count := 0
	for _, entry := range f.entries {
		if entry.InFlight() {
			count++
		}
	}
	return count
}
