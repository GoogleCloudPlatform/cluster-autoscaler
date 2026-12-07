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

package experiments

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
)

type fakeEvaluator struct {
	stringFlags map[string]string
	boolFlags   map[string]bool
}

func (f *fakeEvaluator) UpdateReleaseChannel(_ string) {}

func (f *fakeEvaluator) EvaluateStringFlagOrFailsafe(flag, failsafe string) string {
	if val, ok := f.stringFlags[flag]; ok {
		return val
	}
	return failsafe
}

func (f *fakeEvaluator) EvaluateBoolFlagOrFailsafe(flag string, failsafe bool) bool {
	if val, ok := f.boolFlags[flag]; ok {
		return val
	}
	return failsafe
}

func (f *fakeEvaluator) DirectLaunchBoolFlag(flag string) bool {
	if val, ok := f.boolFlags[flag]; ok && !val {
		return false
	}
	return true
}

func (f *fakeEvaluator) SubscribeToUpdate(subscriber Subscriber) {
}

func (f *fakeEvaluator) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func TestManagerVersionEvaluation(t *testing.T) {
	testCases := []struct {
		desc             string
		componentVersion string
		flags            map[string]string
		flagToTest       string
		failsafe         bool
		wantEnabled      bool
	}{
		{
			desc:             "fails with too early version",
			componentVersion: "27.100.0",
			flags:            map[string]string{"somefeature": "27.110.0"},
			flagToTest:       "somefeature",
			wantEnabled:      false,
		},
		{
			desc:             "check passes with the same version",
			componentVersion: "1.2.3",
			flags:            map[string]string{"somefeature": "1.2.3"},
			flagToTest:       "somefeature",
			wantEnabled:      true,
		},
		{
			desc:             "correct version comparison",
			componentVersion: "1.2.20",
			flags:            map[string]string{"somefeature": "1.2.3"},
			flagToTest:       "somefeature",
			wantEnabled:      true,
		},
		{
			desc:             "check passes with later version",
			componentVersion: "3.2.1",
			flags:            map[string]string{"somefeature": "1.2.3"},
			flagToTest:       "somefeature",
			wantEnabled:      true,
		},
		{
			desc:             "flag not found, fail-open",
			componentVersion: "1.2.3",
			flagToTest:       "nonexistentflag",
			failsafe:         true,
			wantEnabled:      true,
		},
		{
			desc:             "flag not found, fail-close",
			componentVersion: "1.2.3",
			flagToTest:       "nonexistentflag",
			wantEnabled:      false,
		},
		{
			desc:             "flag enabled for current CA major",
			componentVersion: "28.122.0",
			flags:            map[string]string{"somefeatureFor28": "28.122.0"},
			flagToTest:       "somefeature",
			wantEnabled:      true,
		},
		{
			desc:             "flag disabled for current CA major",
			componentVersion: "28.122.0",
			flags:            map[string]string{"somefeatureFor28": "28.123.0"},
			flagToTest:       "somefeature",
			wantEnabled:      false,
		},
		{
			desc:             "flag enabled, but disabled for current CA major",
			componentVersion: "28.122.0",
			flags: map[string]string{
				"somefeature":      "28.122.0",
				"somefeatureFor28": "28.123.0",
			},
			flagToTest:  "somefeature",
			wantEnabled: false,
		},
		{
			desc:             "flag disabled, but enabled for current CA major",
			componentVersion: "28.122.0",
			flags: map[string]string{
				"somefeature":      "29.130.0",
				"somefeatureFor28": "28.122.0",
			},
			flagToTest:  "somefeature",
			wantEnabled: true,
		},
		{
			desc:             "flag enabled only for a different CA major",
			componentVersion: "28.122.0",
			flags: map[string]string{
				"somefeatureFor27": "27.110.0",
			},
			flagToTest:  "somefeature",
			wantEnabled: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				stringFlags: tc.flags,
			}
			v, err := version.FromString(tc.componentVersion)
			if err != nil {
				t.Fatalf("component version %s is not a correct version: %v", tc.componentVersion, err)
			}
			manager := NewManager(v, evaluator)
			enabled := manager.EvaluateMinimumVersionFlagOrFailsafe(tc.flagToTest, tc.failsafe)
			if enabled != tc.wantEnabled {
				t.Errorf("unexpected flag evaluation for %v, got %v, want %v", tc.flagToTest, enabled, tc.wantEnabled)
			}
		})
	}
}

func TestManagerIsFeatureEnabled(t *testing.T) {
	const feature = "SomeFeature"
	minVersionFlag := feature + MinCAVersionSuffix
	enabledFlag := feature + EnabledSuffix
	testCases := []struct {
		desc        string
		stringFlags map[string]string
		boolFlags   map[string]bool
		failsafe    bool
		wantEnabled bool
	}{
		{
			desc:        "flags not set, failsafe true",
			failsafe:    true,
			wantEnabled: true,
		},
		{
			desc:        "flags not set, failsafe false",
			wantEnabled: false,
		},
		{
			desc:        "min version not met",
			stringFlags: map[string]string{minVersionFlag: "1.2.4"},
			failsafe:    true,
			wantEnabled: false,
		},
		{
			desc:        "min version met, but disabled via enabled flag",
			stringFlags: map[string]string{minVersionFlag: "1.2.3"},
			boolFlags:   map[string]bool{enabledFlag: false},
			failsafe:    true,
			wantEnabled: false,
		},
		{
			desc:        "min version met, enabled flag not set, failsafe false",
			stringFlags: map[string]string{minVersionFlag: "1.2.3"},
			wantEnabled: false,
		},
		{
			desc:        "min version met and enabled, failsafe false",
			stringFlags: map[string]string{minVersionFlag: "1.2.3"},
			boolFlags:   map[string]bool{enabledFlag: true},
			wantEnabled: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				stringFlags: tc.stringFlags,
				boolFlags:   tc.boolFlags,
			}
			manager := NewManager(version.Version{1, 2, 3, 0}, evaluator)
			assert.Equal(t, tc.wantEnabled, manager.IsFeatureEnabled(feature, tc.failsafe))
		})
	}
}

func TestManagerDurationEvaluation(t *testing.T) {
	testCases := []struct {
		desc     string
		flags    map[string]string
		flag     string
		fallback time.Duration
		expected time.Duration
	}{
		{
			desc: "happy path",
			flags: map[string]string{
				"myflag": "1234",
			},
			flag:     "myflag",
			fallback: time.Duration(5678) * time.Second,
			expected: time.Duration(1234) * time.Second,
		},
		{
			desc: "negative values are ok",
			flags: map[string]string{
				"myflag": "-1234",
			},
			flag:     "myflag",
			fallback: time.Duration(5678) * time.Second,
			expected: time.Duration(-1234) * time.Second,
		},
		{
			desc:     "flag missing",
			flag:     "myflag",
			fallback: time.Duration(5678) * time.Second,
			expected: time.Duration(5678) * time.Second,
		},
		{
			desc: "flag has an unparsable value",
			flags: map[string]string{
				"myflag": "28.123.0",
			},
			flag:     "myflag",
			fallback: time.Duration(5678) * time.Second,
			expected: time.Duration(5678) * time.Second,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				stringFlags: tc.flags,
			}
			manager := NewManager(version.Version{}, evaluator)
			assert.Equal(t, tc.expected, manager.EvaluateDurationSecondsFlagOrFailsafe(tc.flag, tc.fallback))
		})
	}
}

func TestManagerIntEvaluation(t *testing.T) {
	testCases := []struct {
		desc     string
		flags    map[string]string
		flag     string
		fallback int
		expected int
	}{
		{
			desc: "happy path",
			flags: map[string]string{
				"myflag": "1234",
			},
			flag:     "myflag",
			fallback: 5678,
			expected: 1234,
		},
		{
			desc: "negative values are ok",
			flags: map[string]string{
				"myflag": "-1234",
			},
			flag:     "myflag",
			fallback: 5678,
			expected: -1234,
		},
		{
			desc:     "flag missing",
			flag:     "myflag",
			fallback: 5678,
			expected: 5678,
		},
		{
			desc: "flag has an unparsable value",
			flags: map[string]string{
				"myflag": "28.123.0",
			},
			flag:     "myflag",
			fallback: 5678,
			expected: 5678,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				stringFlags: tc.flags,
			}
			manager := NewManager(version.Version{}, evaluator)
			assert.Equal(t, tc.expected, manager.EvaluateIntFlagOrFailsafe(tc.flag, tc.fallback))
		})
	}
}

func TestManagerFloat64Evaluation(t *testing.T) {
	const fallback = 0.125
	testCases := []struct {
		desc  string
		flags map[string]string
		want  float64
	}{
		{
			desc:  "valid float",
			flags: map[string]string{"myflag": "0.05"},
			want:  0.05,
		},
		{
			desc:  "zero",
			flags: map[string]string{"myflag": "0"},
			want:  0,
		},
		{
			desc:  "negative float",
			flags: map[string]string{"myflag": "-0.25"},
			want:  -0.25,
		},
		{
			desc: "flag missing",
			want: fallback,
		},
		{
			desc:  "empty string",
			flags: map[string]string{"myflag": ""},
			want:  fallback,
		},
		{
			desc:  "invalid string",
			flags: map[string]string{"myflag": "not-a-float"},
			want:  fallback,
		},
		{
			desc:  "NaN",
			flags: map[string]string{"myflag": "NaN"},
			want:  fallback,
		},
		{
			desc:  "Inf",
			flags: map[string]string{"myflag": "Inf"},
			want:  fallback,
		},
		{
			desc:  "negative Inf",
			flags: map[string]string{"myflag": "-Inf"},
			want:  fallback,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				stringFlags: tc.flags,
			}
			m := NewManager(version.Version{}, evaluator)
			assert.Equal(t, tc.want, m.EvaluateFloat64FlagOrFailsafe("myflag", fallback))
		})
	}
}

func TestManagerDirectLaunchBoolFlag(t *testing.T) {
	flag := "SOME_FLAG"
	testCases := []struct {
		desc  string
		flags map[string]bool
		want  bool
	}{
		{
			desc: "true_without_flag_config",
			want: true,
		},
		{
			desc: "true_when_explicitly_enabled",
			flags: map[string]bool{
				flag: true,
			},
			want: true,
		},
		{
			desc: "true_when_another_flag_enabled",
			flags: map[string]bool{
				"OTHER_FLAG": true,
			},
			want: true,
		},
		{
			desc: "true_when_another_flag_disabled",
			flags: map[string]bool{
				"OTHER_FLAG": false,
			},
			want: true,
		},
		{
			desc: "false_when_explicitly_disabled",
			flags: map[string]bool{
				flag: false,
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			evaluator := &fakeEvaluator{
				boolFlags: tc.flags,
			}
			manager := NewManager(version.Version{}, evaluator)
			assert.Equal(t, tc.want, manager.DirectLaunchBoolFlag(flag))
		})
	}
}

func TestManagerStart(t *testing.T) {
	tests := map[string]struct {
		evaluator Evaluator
	}{
		"StartsEvaluatorAndBlocksUntilContextDone": {
			evaluator: &fakeEvaluator{},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				m := NewManager(version.Version{}, tc.evaluator)

				done := make(chan error, 1)
				go func() {
					done <- m.Start(ctx)
				}()

				synctest.Wait()
				cancel()
				synctest.Wait()

				select {
				case err := <-done:
					assert.NoError(t, err)
				default:
					t.Errorf("Start() did not return after context cancellation")
				}
			})
		})
	}
}
