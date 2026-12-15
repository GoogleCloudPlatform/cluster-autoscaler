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

package tracking

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"sigs.k8s.io/cluster-autoscaler/pkg/config"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

func TestOptionsTrackerFieldsIntegration(t *testing.T) {
	// This is an integration test validating that each tracked field is properly plumbed into OptionsTracker:
	// - The field value is correctly reflected in Options() after calling RecomputeOptions().
	// - The field value changing correctly affects OptionChangesRequireRestart().
	//
	// The full logic for field values is tested in field-specific tests.
	for _, tc := range []struct {
		testName string

		setFlagValue           func(*internalopts.AutoscalingOptions)
		experimentValues       map[string]bool
		stringExperimentValues map[string]string
		clusterProto           gkeclient.Cluster

		setExpectedValue func(*internalopts.AutoscalingOptions)
		wantRestart      bool
	}{
		{
			testName: "untracked_fields_are_properly_initialized_with_CLI_Values",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EstimatorName = "xyz" // Arbitrary field that isn't tracked by OptionsTracker, and is unlikely to be in the future.
			},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EstimatorName = "xyz" // Assert that fields that aren't tracked by OptionsTracker are correctly initialized to their CLI-based values.
			},
			wantRestart: false,
		},
		{
			testName: "DynamicResourceAllocationEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.DynamicResourceAllocationEnabled = true
			},
			experimentValues: map[string]bool{"DRA::Enabled": false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.DynamicResourceAllocationEnabled = false // Assert that the field value is modified.
			},
			wantRestart: true,
		},
		{
			testName: "AsyncNodeGroupsEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AsyncNodeGroupsEnabled = true
			},
			experimentValues: map[string]bool{experiments.HtnapEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AsyncNodeGroupsEnabled = false // Assert that the field value is modified.
			},
			wantRestart: true,
		},
		{
			testName: "CapacityBuffersControllerPrivatePreviewEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacitybufferControllerEnabled = false
			},
			experimentValues: map[string]bool{experiments.CapacityBuffersPrivatePreviewMinCAVersion: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacitybufferPodInjectionEnabled = true
				opts.CapacitybufferControllerEnabled = true
			},
			wantRestart: true,
		},
		{
			testName: "CapacityBuffersPodInjectionPrivatePreviewEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacitybufferPodInjectionEnabled = false
			},
			experimentValues: map[string]bool{experiments.CapacityBuffersPrivatePreviewMinCAVersion: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacitybufferPodInjectionEnabled = true
				opts.CapacitybufferControllerEnabled = true
			},
			wantRestart: true,
		},
		{
			testName: "FastpathBinpackingEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.FastpathBinpackingEnabled = true
			},
			experimentValues: map[string]bool{experiments.FastpathBinpackingEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.FastpathBinpackingEnabled = false // Assert that the field value is modified.
			},
			wantRestart: true,
		},
		{
			testName: "MaxNodesPerScaleUp_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxNodesPerScaleUp = 1000
			},
			experimentValues: map[string]bool{experiments.IncreasedMaxNodesPerScaleUpEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxNodesPerScaleUp = 500
			},
			wantRestart: true,
		},
		{
			testName: "NapMaxNodes_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.NapMaxNodes = 2000
			},
			experimentValues: map[string]bool{experiments.IncreasedNapMaxNodesEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.NapMaxNodes = 1000
			},
			wantRestart: true,
		},
		{
			testName: "CSNEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AutopilotEnabled = false
				opts.CSNCAFlag = internalopts.CSNUnspecified
			},
			experimentValues: map[string]bool{
				experiments.ColdStandbyNodesMinCAVersionFlag: true,
			},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AutopilotEnabled = false
				opts.CSNEnabled = true
				opts.CSNCAFlag = internalopts.CSNUnspecified
			},
			wantRestart: true,
		},
		{
			testName: "SalvoScaleUp_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SalvoScaleUp = true
			},
			experimentValues: map[string]bool{experiments.SalvoScaleUpEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SalvoScaleUp = false
			},
			wantRestart: true,
		},
		{
			testName: "SalvoScaleUpBudget_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SalvoScaleUpBudget = 5 * time.Minute
			},
			stringExperimentValues: map[string]string{experiments.SalvoScaleUpBudgetSecondsFlag: "600"},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SalvoScaleUpBudget = 10 * time.Minute
			},
			wantRestart: true,
		},
		{
			testName: "ScaleUpSimulationForSkippedNodeGroupsEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ScaleUpSimulationForSkippedNodeGroupsEnabled = false
			},
			experimentValues: map[string]bool{experiments.ScaleUpSimulationForSkippedNodeGroupsMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ScaleUpSimulationForSkippedNodeGroupsEnabled = true
			},
			wantRestart: true,
		},
		{
			testName: "GracefulDegradationEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.GracefulDegradationEnabled = true
			},
			experimentValues: map[string]bool{experiments.GracefulDegradationEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.GracefulDegradationEnabled = false // Assert that the field value is modified.
			},
			wantRestart: true,
		},
		{
			testName: "DefaultReservedResourcesV2Enabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.DefaultReservedResourcesV2Enabled = false
			},
			experimentValues: map[string]bool{experiments.DefaultReservedResourcesMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.DefaultReservedResourcesV2Enabled = true
			},
			wantRestart: true,
		},
		{
			testName: "BalloonPodIpprResizeEnabled_defaults_to_disabled_when_no_experiment_is_defined",
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.BalloonPodIpprResizeEnabled = false
			},
			wantRestart: false,
		},
		{
			testName: "BalloonPodIpprResizeEnabled_is_tracked_when_MinCAVersion_enables_it",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.BalloonPodIpprResizeEnabled = false
			},
			experimentValues: map[string]bool{experiments.BalloonPodIpprResizeMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.BalloonPodIpprResizeEnabled = true
			},
			wantRestart: false,
		},
		{
			testName: "LookaheadDaemonSetClampingEnabled_defaults_to_disabled_when_no_experiment_is_defined",
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.LookaheadDaemonSetClampingEnabled = false
			},
			wantRestart: false,
		},
		{
			testName: "LookaheadDaemonSetClampingEnabled_is_tracked_when_MinCAVersion_enables_it",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.LookaheadDaemonSetClampingEnabled = false
			},
			experimentValues: map[string]bool{experiments.ResizableVmLookaheadDaemonSetClampingMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.LookaheadDaemonSetClampingEnabled = true
			},
			wantRestart: false,
		},
		{
			testName: "ResizableVmUpsizeBeforeIpprPreemptionEnabled_defaults_to_disabled_when_no_experiment_is_defined",
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmUpsizeBeforeIpprPreemptionEnabled = false
			},
			wantRestart: false,
		},
		{
			testName: "ResizableVmUpsizeBeforeIpprPreemptionEnabled_is_tracked_when_MinCAVersion_enables_it_on_alpha_cluster",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EkvmsFixerEnabled = true
			},
			experimentValues: map[string]bool{experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true},
			clusterProto:     gkeclient.Cluster{KubernetesAlphaEnabled: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmUpsizeBeforeIpprPreemptionEnabled = true
			},
			wantRestart: false,
		},
		{
			testName: "ResizableVmUpsizeBeforeIpprPreemptionEnabled_stays_disabled_on_non_alpha_cluster",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EkvmsFixerEnabled = true
			},
			experimentValues: map[string]bool{experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmUpsizeBeforeIpprPreemptionEnabled = false
			},
			wantRestart: false,
		},
		{
			testName: "ResizableVmUpsizeBeforeIpprPreemptionEnabled_is_tracked_when_Enabled_disables_it",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EkvmsFixerEnabled = true
			},
			experimentValues: map[string]bool{
				experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag: true,
				experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag:      false,
			},
			clusterProto: gkeclient.Cluster{KubernetesAlphaEnabled: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmUpsizeBeforeIpprPreemptionEnabled = false
			},
			wantRestart: false,
		},
		{
			testName: "CapacityBuffersMetricsEndpointEnabled_defaults_to_enabled_when_no_experiment_is_defined",
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacityBuffersMetricsEndpointEnabled = true
			},
			wantRestart: false,
		},
		{
			testName: "CapacityBuffersMetricsEndpointEnabled_is_tracked_when_experiment_disables_it",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacityBuffersMetricsEndpointEnabled = true
			},
			experimentValues: map[string]bool{experiments.CapacityBuffersMetricsEndpoint: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.CapacityBuffersMetricsEndpointEnabled = false
			},
			wantRestart: true,
		},
		{
			testName: "EkvmsIncrementStep_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EkvmsIncrementStep = apiv1.ResourceList{
					apiv1.ResourceCPU:    resource.MustParse("2"),
					apiv1.ResourceMemory: resource.MustParse("1Mi"),
				}
			},
			experimentValues:       map[string]bool{experiments.EkFineGrainedResizeMinCAVersionFlag: true},
			stringExperimentValues: map[string]string{experiments.EkFineGrainedResizeIncrementStepFlag: "1"},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.EkvmsIncrementStep = apiv1.ResourceList{
					apiv1.ResourceCPU:    resource.MustParse("1"),
					apiv1.ResourceMemory: resource.MustParse("1Mi"),
				}
			},
			wantRestart: true,
		},
		{
			testName: "SpecificTypeReservationMatchEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SpecificTypeReservationMatchEnabled = false
			},
			experimentValues: map[string]bool{
				experiments.SpecificTypeReservationMatchEnabledFlag:      true,
				experiments.SpecificTypeReservationMatchMinCAVersionFlag: true,
			},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SpecificTypeReservationMatchEnabled = true
			},
		},
		{
			testName: "SpecificTypeReservationWithoutMatchEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SpecificTypeReservationWithoutMatchEnabled = false
			},
			experimentValues: map[string]bool{
				experiments.SpecificTypeReservationWithoutMatchEnabledFlag:      true,
				experiments.SpecificTypeReservationWithoutMatchMinCAVersionFlag: true,
			},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.SpecificTypeReservationWithoutMatchEnabled = true
			},
		},
		{
			testName: "ReservationsAnyLocationPolicyOverride_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ReservationsAnyLocationPolicyOverride = false
			},
			experimentValues: map[string]bool{
				experiments.ReservationsAnyLocationPolicyOverrideEnabledFlag:      true,
				experiments.ReservationsAnyLocationPolicyOverrideMinCAVersionFlag: true,
			},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ReservationsAnyLocationPolicyOverride = true
			},
		},
		{
			testName: "ResizableVmEdpEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmEdpEnabled = false
			},
			stringExperimentValues: map[string]string{experiments.EnableResizableVmEdpMinGKEVersionFlag: "1.26.0-gke.0"},
			clusterProto:           gkeclient.Cluster{ClusterVersion: "1.30.0-gke.0"},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ResizableVmEdpEnabled = true
			},
			wantRestart: false,
		},
		{
			testName:         "ComputeClassCapacityBuffersEnabled_field_is_tracked",
			experimentValues: map[string]bool{experiments.ComputeClassCapacityBuffersMinCAVersionFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ComputeClassCapacityBuffersEnabled = true
			},
			wantRestart: true,
		},
		{
			testName: "KubeClientOpts_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.KubeClientOpts = config.KubeClientOptions{
					KubeClientQPS:   200,
					KubeClientBurst: 400,
				}
			},
			experimentValues: map[string]bool{experiments.HighThroughputScaledownEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.KubeClientOpts = config.KubeClientOptions{
					KubeClientQPS:   BaselineKubeClientQPS,
					KubeClientBurst: BaselineKubeClientBurst,
				}
			},
			wantRestart: true,
		},
		{
			testName:         "ComputeClassCapacityBuffersCleanup_field_is_tracked",
			experimentValues: map[string]bool{experiments.ComputeClassCapacityBuffersCleanupFlag: true},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.ComputeClassCapacityBuffersCleanup = true
			},
			wantRestart: true,
		},
		{
			testName: "MaxScaleDownParallelism_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxScaleDownParallelism = 250
			},
			experimentValues: map[string]bool{experiments.HighThroughputScaledownEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxScaleDownParallelism = BaselineMaxScaleDownParallelism
			},
			wantRestart: true,
		},
		{
			testName: "MaxConcurrentNodesTainting_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxConcurrentNodesTainting = 50
			},
			experimentValues: map[string]bool{experiments.HighThroughputScaledownEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.MaxConcurrentNodesTainting = BaselineMaxConcurrentNodesTainting
			},
			wantRestart: true,
		},
		{
			testName: "AuthoritativeMachinesCacheEnabled_defaults_to_enabled_when_no_experiment_is_defined",
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AuthoritativeMachinesCacheEnabled = true
			},
			wantRestart: false,
		},
		{
			testName: "AuthoritativeMachinesCacheEnabled_is_tracked_when_experiment_disables_it",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AuthoritativeMachinesCacheEnabled = true
			},
			experimentValues: map[string]bool{experiments.AuthoritativeMachinesCacheEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.AuthoritativeMachinesCacheEnabled = false
			},
			wantRestart: true,
		},
		{
			testName: "LockWaitWatchdogEnabled_field_is_tracked",
			setFlagValue: func(opts *internalopts.AutoscalingOptions) {
				opts.LockWaitWatchdogEnabled = true
			},
			experimentValues: map[string]bool{experiments.LockWaitWatchdogEnabledFlag: false},
			setExpectedValue: func(opts *internalopts.AutoscalingOptions) {
				opts.LockWaitWatchdogEnabled = false
			},
			wantRestart: false,
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			wantOpts := EmptyTestOptionsTracker().Options()
			if tc.setFlagValue != nil {
				tc.setFlagValue(&wantOpts)
			}

			// Make sure the same init logic used by the public NewOptionsTracker constructor gets tested here - it's crucial for OptionsTracker correctly
			// handling the fields that aren't tracked.
			tracker := NewOptionsTracker(wantOpts, experiments.NewMockManager())
			tracker.StoreCluster(tc.clusterProto)

			// Compute the options for the first time with no experiments defined.
			// Since this is the first call to RecomputeOptions(), the resulting values should be saved as the startup options.
			assert.NoError(t, tracker.RecomputeOptions())
			assert.Equal(t, wantOpts, tracker.Options())
			// Last computed options are trivially the same as startup options, so no need for restart.
			assert.False(t, tracker.OptionChangesRequireRestart())

			// Simulate experiments being defined over time by swapping the experiment manager to one which has them defined. If the tested field should
			// change value based on the experiments, the new value should be reflected after the next RecomputeOptions() call.
			tracker.experimentsManager = experiments.NewMockManagerWithOptions(version.Version{}, tc.experimentValues, tc.stringExperimentValues)
			assert.NoError(t, tracker.RecomputeOptions())

			tc.setExpectedValue(&wantOpts)
			assert.Equal(t, wantOpts, tracker.Options())
			assert.Equal(t, tc.wantRestart, tracker.OptionChangesRequireRestart())
		})
	}
}

func TestOptionsTrackerRequireRestart(t *testing.T) {
	const (
		nonRestartingExp = "NonRestartingExp"
		restartingExp    = "RestartingExp"
	)

	nonRestartingField := trackedField{
		name:        "NonRestartingField",
		valueEqual:  func(optsA, optsB internalopts.AutoscalingOptions) bool { return optsA.Profile == optsB.Profile },
		getValueStr: func(opts internalopts.AutoscalingOptions) string { return opts.Profile },
		setValue: func(optsFromFlags internalopts.AutoscalingOptions, em experiments.Manager, optsToModify *internalopts.AutoscalingOptions) error {
			if em.EvaluateBoolFlagOrFailsafe(nonRestartingExp, false) {
				optsToModify.Profile = "modified"
			} else {
				optsToModify.Profile = "initial"
			}
			return nil
		},
		caRestartNeededOnValueChange: false,
	}

	restartingField := trackedField{
		name:        "RestartingField",
		valueEqual:  func(optsA, optsB internalopts.AutoscalingOptions) bool { return optsA.Location == optsB.Location },
		getValueStr: func(opts internalopts.AutoscalingOptions) string { return opts.Location },
		setValue: func(optsFromFlags internalopts.AutoscalingOptions, em experiments.Manager, optsToModify *internalopts.AutoscalingOptions) error {
			if em.EvaluateBoolFlagOrFailsafe(restartingExp, false) {
				optsToModify.Location = "modified"
			} else {
				optsToModify.Location = "initial"
			}
			return nil
		},
		caRestartNeededOnValueChange: true,
	}

	for _, tc := range []struct {
		testName         string
		experimentValues map[string]bool
		wantRestart      bool
	}{
		{
			testName:         "no_fields_changed",
			experimentValues: map[string]bool{},
			wantRestart:      false,
		},
		{
			testName:         "only_non_restarting_field_changed",
			experimentValues: map[string]bool{nonRestartingExp: true},
			wantRestart:      false,
		},
		{
			testName:         "only_restarting_field_changed",
			experimentValues: map[string]bool{restartingExp: true},
			wantRestart:      true,
		},
		{
			testName:         "both_fields_changed",
			experimentValues: map[string]bool{nonRestartingExp: true, restartingExp: true},
			wantRestart:      true,
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			tracker := NewOptionsTracker(internalopts.AutoscalingOptions{}, experiments.NewMockManager())
			tracker.trackedFields = []trackedField{nonRestartingField, restartingField}
			tracker.StoreCluster(gkeclient.Cluster{})
			err := tracker.RecomputeOptions()
			assert.NoError(t, err)

			tracker.experimentsManager = experiments.NewMockManagerWithOptions(version.Version{}, tc.experimentValues, nil)
			err = tracker.RecomputeOptions()
			assert.NoError(t, err)

			assert.Equal(t, tc.wantRestart, tracker.OptionChangesRequireRestart())
		})
	}
}

func TestValidateTrackedFields(t *testing.T) {
	for _, field := range allTrackedFields {
		t.Run(field.name, func(t *testing.T) {
			assert.NotNil(t, field.getValueStr, "getValueStr must not be nil")
			assert.NotNil(t, field.valueEqual, "valueEqual must not be nil")

			hasSetValue := field.setValue != nil
			hasSetValueFromClusterProto := field.setValueFromClusterProto != nil
			assert.True(t, hasSetValue != hasSetValueFromClusterProto, "setValue or setValueFromClusterProto must be set, never both")

			_, isOSS := reflect.TypeFor[config.AutoscalingOptions]().FieldByName(field.name)
			_, isInternal := reflect.TypeFor[internalopts.InternalOptions]().FieldByName(field.name)

			assert.True(t, isOSS != isInternal, "field name must match option in config.AutoscalingOptions or internalopts.InternalOptions, never both")

			if isInternal {
				assert.Nil(t, field.propagateChangesToAutoscalingContext,
					"internal field must not define propagateChangesToAutoscalingContext")
			} else if field.caRestartNeededOnValueChange {
				assert.Nil(t, field.propagateChangesToAutoscalingContext,
					"restarting OSS field must not define propagateChangesToAutoscalingContext")
			} else {
				assert.NotNil(t, field.propagateChangesToAutoscalingContext,
					"dynamic OSS field must define propagateChangesToAutoscalingContext")
			}
		})
	}
}

func TestOptionsTrackerStoreClusterAndRecompute(t *testing.T) {
	clusterField := trackedField{
		name: "ClusterField",
		valueEqual: func(optsA, optsB internalopts.AutoscalingOptions) bool {
			return optsA.Profile == optsB.Profile
		},
		getValueStr: func(opts internalopts.AutoscalingOptions) string {
			return opts.Profile
		},
		setValueFromClusterProto: func(optsFromFlags internalopts.AutoscalingOptions, em experiments.Manager, cluster gkeclient.Cluster, optsToModify *internalopts.AutoscalingOptions) error {
			optsToModify.Profile = cluster.ClusterVersion
			return nil
		},
		caRestartNeededOnValueChange: true,
	}

	t.Run("Recompute before StoreCluster returns error", func(t *testing.T) {
		manager := experiments.NewMockManager()
		tracker := NewOptionsTracker(internalopts.AutoscalingOptions{}, manager)
		tracker.trackedFields = []trackedField{clusterField}
		err := tracker.RecomputeOptions()
		assert.Error(t, err)
		assert.False(t, tracker.startupOptsFinalized)
		assert.False(t, tracker.OptionChangesRequireRestart())
	})

	t.Run("Lifecycle: store cluster, recompute, and detect restart requirement", func(t *testing.T) {
		manager := experiments.NewMockManager()
		tracker := NewOptionsTracker(internalopts.AutoscalingOptions{}, manager)
		tracker.trackedFields = []trackedField{clusterField}

		// Storing a cluster enables RecomputeOptions() to initialize startup options.
		tracker.StoreCluster(gkeclient.Cluster{ClusterVersion: "1.30.0"})
		err := tracker.RecomputeOptions()
		assert.NoError(t, err)
		assert.Equal(t, "1.30.0", tracker.Options().Profile)
		assert.False(t, tracker.OptionChangesRequireRestart())

		// Options should not change until RecomputeOptions() is explicitly called.
		tracker.StoreCluster(gkeclient.Cluster{ClusterVersion: "1.31.0"})
		assert.Equal(t, "1.30.0", tracker.Options().Profile)

		// Calling StoreCluster again before recomputing overwrites the previous cluster.
		// RecomputeOptions() should apply only the latest stored cluster proto.
		tracker.StoreCluster(gkeclient.Cluster{ClusterVersion: "1.32.0"})
		err = tracker.RecomputeOptions()
		assert.NoError(t, err)
		assert.Equal(t, "1.32.0", tracker.Options().Profile)
		assert.True(t, tracker.OptionChangesRequireRestart())
	})
}

func TestOptionsTrackerThreadSafety(t *testing.T) {
	manager := experiments.NewMockManager()
	tracker := NewOptionsTracker(internalopts.AutoscalingOptions{}, manager)
	tracker.StoreCluster(gkeclient.Cluster{})
	if err := tracker.RecomputeOptions(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var wg sync.WaitGroup
	stopCh := make(chan struct{})

	// Start concurrent readers
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
					_ = tracker.Options()
					_ = tracker.OptionChangesRequireRestart()
				}
			}
		}()
	}

	// Start concurrent writer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			tracker.StoreCluster(gkeclient.Cluster{})
			_ = tracker.RecomputeOptions()
		}
		close(stopCh)
	}()

	wg.Wait()
}

func TestPropagateDynamicOptions(t *testing.T) {
	tracker := &OptionsTracker{
		lastOpts: internalopts.AutoscalingOptions{
			AutoscalingOptions: config.AutoscalingOptions{
				MaxNodesTotal: 100,
				ScanInterval:  10 * time.Second,
			},
		},
		trackedFields: []trackedField{
			{
				name: "MaxNodesTotal",
				propagateChangesToAutoscalingContext: func(src config.AutoscalingOptions, dst *config.AutoscalingOptions) {
					dst.MaxNodesTotal = src.MaxNodesTotal
				},
			},
			{
				name: "ScanInterval",
				// propagateChangesToAutoscalingContext is nil
			},
		},
	}
	dst := config.AutoscalingOptions{
		MaxNodesTotal: 50,
		ScanInterval:  5 * time.Second,
	}
	tracker.PropagateDynamicOptions(&dst)
	// Dynamically propagated field was updated
	assert.Equal(t, 100, dst.MaxNodesTotal)
	// Field without propagation was left untouched
	assert.Equal(t, 5*time.Second, dst.ScanInterval)
}
