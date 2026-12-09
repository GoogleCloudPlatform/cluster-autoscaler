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

package fleetefficiency

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

func TestIsFleetEfficiencyEnabled(t *testing.T) {
	tests := []struct {
		name                                    string
		gceFlexAdvisorEnabled                   bool
		flexAdvisorProcessingEnabled            bool
		fleetEfficiencyStrategyEnabledFlag      bool
		fleetEfficiencyStrategyMinCAVersionFlag bool
		expected                                bool
	}{
		{
			name:                                    "all enabled/true",
			gceFlexAdvisorEnabled:                   true,
			flexAdvisorProcessingEnabled:            true,
			fleetEfficiencyStrategyEnabledFlag:      true,
			fleetEfficiencyStrategyMinCAVersionFlag: true,
			expected:                                true,
		},
		{
			name:                                    "gceFlexAdvisorEnabled false",
			gceFlexAdvisorEnabled:                   false,
			flexAdvisorProcessingEnabled:            true,
			fleetEfficiencyStrategyEnabledFlag:      true,
			fleetEfficiencyStrategyMinCAVersionFlag: true,
			expected:                                false,
		},
		{
			name:                                    "flexAdvisorProcessingEnabled false",
			gceFlexAdvisorEnabled:                   true,
			flexAdvisorProcessingEnabled:            false,
			fleetEfficiencyStrategyEnabledFlag:      true,
			fleetEfficiencyStrategyMinCAVersionFlag: true,
			expected:                                false,
		},
		{
			name:                                    "fleetEfficiencyStrategyEnabledFlag false",
			gceFlexAdvisorEnabled:                   true,
			flexAdvisorProcessingEnabled:            true,
			fleetEfficiencyStrategyEnabledFlag:      false,
			fleetEfficiencyStrategyMinCAVersionFlag: true,
			expected:                                false,
		},
		{
			name:                                    "fleetEfficiencyStrategyMinCAVersionFlag false",
			gceFlexAdvisorEnabled:                   true,
			flexAdvisorProcessingEnabled:            true,
			fleetEfficiencyStrategyEnabledFlag:      true,
			fleetEfficiencyStrategyMinCAVersionFlag: false,
			expected:                                false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			boolFlags := map[string]bool{
				experiments.FleetEfficiencyStrategyEnabledFlag:      tc.fleetEfficiencyStrategyEnabledFlag,
				experiments.FleetEfficiencyStrategyMinCAVersionFlag: tc.fleetEfficiencyStrategyMinCAVersionFlag,
				experiments.FlexAdvisorProcessingEnabledFlag:        tc.flexAdvisorProcessingEnabled,
			}
			manager := experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, nil)

			assert.Equal(t, tc.expected, IsFleetEfficiencyEnabled(tc.gceFlexAdvisorEnabled, manager))
		})
	}

	t.Run("nil manager", func(t *testing.T) {
		assert.False(t, IsFleetEfficiencyEnabled(true, nil))
	})

	t.Run("default manager", func(t *testing.T) {
		manager := experiments.NewMockManager()
		assert.True(t, IsFleetEfficiencyEnabled(true, manager))
	})
}

func TestIsDefaultAllocationStrategyEnabled(t *testing.T) {
	tests := []struct {
		name      string
		boolFlags map[string]bool
		expected  bool
	}{
		{
			name:     "flags not set - enabled by default",
			expected: true,
		},
		{
			name: "both flags true",
			boolFlags: map[string]bool{
				experiments.DefaultAllocationStrategyEnabledFlag:      true,
				experiments.DefaultAllocationStrategyMinCAVersionFlag: true,
			},
			expected: true,
		},
		{
			name:      "Enabled flag false",
			boolFlags: map[string]bool{experiments.DefaultAllocationStrategyEnabledFlag: false},
			expected:  false,
		},
		{
			name:      "MinCAVersion flag false",
			boolFlags: map[string]bool{experiments.DefaultAllocationStrategyMinCAVersionFlag: false},
			expected:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, nil)
			assert.Equal(t, tc.expected, IsDefaultAllocationStrategyEnabled(manager))
		})
	}

	t.Run("nil manager", func(t *testing.T) {
		assert.True(t, IsDefaultAllocationStrategyEnabled(nil))
	})
}

func TestScoreTolerance(t *testing.T) {
	tests := []struct {
		name        string
		stringFlags map[string]string
		want        float64
	}{
		{
			name: "flag not set uses default",
			want: 1e-6,
		},
		{
			name:        "valid lower bound",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.000001"},
			want:        1e-6,
		},
		{
			name:        "valid fractional tolerance",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.05"},
			want:        0.05,
		},
		{
			name:        "valid upper bound",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.1"},
			want:        0.1,
		},
		{
			name:        "zero below lower bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0"},
			want:        1e-6,
		},
		{
			name:        "positive below lower bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.0000005"},
			want:        1e-6,
		},
		{
			name:        "negative value uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "-0.01"},
			want:        1e-6,
		},
		{
			name:        "above upper bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "0.100001"},
			want:        1e-6,
		},
		{
			name:        "value 1 above upper bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "1"},
			want:        1e-6,
		},
		{
			name:        "invalid string uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyScoreToleranceFlag: "invalid"},
			want:        1e-6,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
			assert.Equal(t, tc.want, scoreTolerance(manager))
		})
	}
}

func TestScoreToleranceNilManager(t *testing.T) {
	assert.Equal(t, 1e-6, scoreTolerance(nil))
}

func TestExistingNodeGroupScoreBonus(t *testing.T) {
	tests := []struct {
		name        string
		stringFlags map[string]string
		want        float64
	}{
		{
			name: "flag not set uses default",
			want: 0.0,
		},
		{
			name:        "valid lower bound",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "0"},
			want:        0.0,
		},
		{
			name:        "valid fractional bonus",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "0.05"},
			want:        0.05,
		},
		{
			name:        "valid upper bound",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "1"},
			want:        1.0,
		},
		{
			name:        "negative value uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "-0.01"},
			want:        0.0,
		},
		{
			name:        "above upper bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "1.000001"},
			want:        0.0,
		},
		{
			name:        "value 2 above upper bound uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "2"},
			want:        0.0,
		},
		{
			name:        "invalid string uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "invalid"},
			want:        0.0,
		},
		{
			name:        "NaN string uses default",
			stringFlags: map[string]string{experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag: "NaN"},
			want:        0.0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.stringFlags)
			assert.Equal(t, tc.want, existingNodeGroupScoreBonus(manager))
		})
	}
}

func TestExistingNodeGroupScoreBonusNilManager(t *testing.T) {
	assert.Equal(t, 0.0, existingNodeGroupScoreBonus(nil))
}
