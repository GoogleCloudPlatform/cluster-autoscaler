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

package handler

import "sync"

// consumeStep is a step a node waits on before it counts as consumed. Each
// step is its own bit, so steps can be combined with | (e.g. patchStep|readinessStep).
type consumeStep uint8

const (
	// patchStep is the node's consume patch going out, or being skipped because
	// the node is no longer tracked.
	patchStep consumeStep = 1
	// readinessStep is a resumed node being seen ready, or deleted, by Kubernetes.
	readinessStep consumeStep = 2
	// allSteps is every step a node waits on before it counts as consumed.
	allSteps = patchStep | readinessStep
)

// releaseGate releases each node once it has finished every step.
//
// A step that fails is never marked done, so its node is never released; the
// caller reports the failure instead.
//
// It is safe for concurrent use: the patch worker and the readiness watcher
// mark steps done from their own goroutines.
type releaseGate struct {
	release func(nodeName string)

	mu sync.Mutex
	// stepsDone maps each node to the steps it has finished so far.
	stepsDone map[string]consumeStep
}

func newReleaseGate(maxNodes int, release func(nodeName string)) *releaseGate {
	return &releaseGate{
		release:   release,
		stepsDone: make(map[string]consumeStep, maxNodes),
	}
}

// done marks steps done for nodeName, and releases the node, outside the lock,
// once it has finished every step. Steps that come in after the node was
// released are ignored, so a node is released at most once.
func (g *releaseGate) done(nodeName string, steps consumeStep) {
	if g.markDone(nodeName, steps) {
		g.release(nodeName)
	}
}

// markDone marks steps done for nodeName, and reports whether the node has just
// finished its last step.
func (g *releaseGate) markDone(nodeName string, steps consumeStep) (last bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	before := g.stepsDone[nodeName]
	g.stepsDone[nodeName] = before | steps
	return before != allSteps && before|steps == allSteps
}
