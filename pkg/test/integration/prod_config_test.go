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

package integration

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments/fake"
)

func mustProdCaVersion(t *testing.T) version.Version {
	t.Helper()
	caVer, err := version.FromString(ProdDefaultCaVersion)
	require.NoError(t, err)
	return caVer
}

func TestExperimentConfig_NewTestConfigPreservesNoopEvaluator(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewTestConfig()
	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.False(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, false))
	assert.True(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, true))
	assert.False(t, em.EvaluateMinimumVersionFlagOrFailsafe(experiments.FleetEfficiencyStrategyMinCAVersionFlag, false))
}

func TestExperimentConfig_WithExperimentsMerges(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewProdStandardTestConfig().
		WithExperiments("CustomFeatureA::Enabled").
		WithExperiments("CustomFeatureB::MinCAVersion")

	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	// Both newly merged flags are active.
	assert.True(t, em.EvaluateBoolFlagOrFailsafe("CustomFeatureA::Enabled", false))
	assert.True(t, em.EvaluateMinimumVersionFlagOrFailsafe("CustomFeatureB::MinCAVersion", false))

	// Enabled MinCAVersion flags use "0.0.0", so they evaluate true even on an older CA version.
	oldCaVer, err := version.FromString("1.0.0")
	require.NoError(t, err)
	oldEM := experiments.NewManager(oldCaVer, cfg.ResolveExperimentEvaluator())
	assert.True(t, oldEM.EvaluateMinimumVersionFlagOrFailsafe("CustomFeatureB::MinCAVersion", false))
}

func TestExperimentConfig_WithExperimentOverridesMerges(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewProdStandardTestConfig().
		WithExperimentOverrides(
			map[string]bool{"OverrideBool::Enabled": true},
			map[string]string{experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag: "15"},
		)

	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.True(t, em.EvaluateBoolFlagOrFailsafe("OverrideBool::Enabled", false))
	assert.Equal(t, "15", em.EvaluateStringFlagOrFailsafe(experiments.FlexAdvisorScopeRefreshIntervalSecondsFlag, "10"))
}

func TestExperimentConfig_WithoutExperimentsDisablesSpecific(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewProdStandardTestConfig().
		WithoutExperiments(
			experiments.ConsumableReservationExperimentName,
			experiments.FleetEfficiencyStrategyMinCAVersionFlag,
		)

	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.False(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, true))
	assert.False(t, em.EvaluateMinimumVersionFlagOrFailsafe(experiments.FleetEfficiencyStrategyMinCAVersionFlag, true))
}

func TestExperimentConfig_WithNoExperimentsResetsToNoop(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewProdStandardTestConfig().WithNoExperiments()
	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.False(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, false))
	assert.True(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, true))
	assert.False(t, em.EvaluateMinimumVersionFlagOrFailsafe(experiments.FleetEfficiencyStrategyMinCAVersionFlag, false))

	// Subsequent WithExperiments calls still work after WithNoExperiments.
	cfg.WithExperiments("ReEnabled::Enabled")
	em2 := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.True(t, em2.EvaluateBoolFlagOrFailsafe("ReEnabled::Enabled", false))
}

func TestExperimentConfig_ExplicitEvaluatorPrecedence(t *testing.T) {
	caVer := mustProdCaVersion(t)
	cfg := NewProdStandardTestConfig()
	cfg.ExperimentEvaluator = fake.NewEvaluator(
		map[string]bool{"CustomOnly::Enabled": true},
		nil,
	)

	em := experiments.NewManager(caVer, cfg.ResolveExperimentEvaluator())
	assert.True(t, em.EvaluateBoolFlagOrFailsafe("CustomOnly::Enabled", false))
	assert.False(t, em.EvaluateBoolFlagOrFailsafe(experiments.ConsumableReservationExperimentName, false))
}

func TestProdPresetsIsolation(t *testing.T) {
	// Mutating returned maps/slices must not affect subsequent calls.
	opts1 := prodInternalOptions()
	opts1.MaxCompactPlacementNodes["a2"] = 1
	opts1.SystemNamespaces[0] = "mutated"

	opts2 := prodInternalOptions()
	assert.NotEqual(t, int64(1), opts2.MaxCompactPlacementNodes["a2"])
	assert.NotEqual(t, "mutated", opts2.SystemNamespaces[0])

	// ResolveCluster preserves Autopilot DatapathProvider while populating default Network.
	resolvedAP := NewProdAutopilotTestConfig().ResolveCluster()
	wantNetCfg := &gke_api_beta.NetworkConfig{
		DatapathProvider: "ADVANCED_DATAPATH",
		Network:          "projects/" + defaultProject + "/global/networks/default",
	}
	assert.Equal(t, wantNetCfg, resolvedAP.NetworkConfig)
}
