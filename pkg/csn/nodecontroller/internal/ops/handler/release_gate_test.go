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

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReleaseGate_ReleasesOnceEveryStepIsDone(t *testing.T) {
	const nodeName = "node"

	tests := []struct {
		name         string
		done         []consumeStep
		wantReleased bool
	}{
		{name: "patched_then_ready", done: []consumeStep{patchStep, readinessStep}, wantReleased: true},
		{name: "ready_then_patched", done: []consumeStep{readinessStep, patchStep}, wantReleased: true},
		{name: "both_at_once", done: []consumeStep{patchStep | readinessStep}, wantReleased: true},
		{name: "patched_but_not_ready", done: []consumeStep{patchStep}, wantReleased: false},
		{name: "ready_but_not_patched", done: []consumeStep{readinessStep}, wantReleased: false},
		{name: "steps_repeated_after_release", done: []consumeStep{patchStep, readinessStep, readinessStep, patchStep | readinessStep}, wantReleased: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var released []string
			g := newReleaseGate(1, func(name string) { released = append(released, name) })

			for _, steps := range tc.done {
				g.done(nodeName, steps)
			}

			var want []string
			if tc.wantReleased {
				want = []string{nodeName}
			}
			assert.Equal(t, want, released, "the node should be released exactly once, or not at all")
		})
	}
}
