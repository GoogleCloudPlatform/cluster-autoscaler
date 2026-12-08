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

package metrics

import (
	"k8s.io/component-base/metrics/testutil"
)

// GetFlexAdvisorGenerationErrorsCountForTest returns the current count for a given reason (only for tests).
func GetFlexAdvisorGenerationErrorsCountForTest(reason FAGenerationErrorReason) (float64, error) {
	gauge := flexAdvisorGenerationErrors.WithLabelValues(string(reason))
	return testutil.GetCounterMetricValue(gauge)
}

// GetFlexAdvisorResponseErrorsCountForTest returns the current count for a given reason (only for tests).
func GetFlexAdvisorResponseErrorsCountForTest(reason FAResponseErrorReason) (float64, error) {
	gauge := flexAdvisorResponseErrors.WithLabelValues(string(reason))
	return testutil.GetCounterMetricValue(gauge)
}

// GetFlexAdvisorRecommendationsBypassCountForTest returns the current count of Flex Advisor recommendations bypass attempts (only for tests).
func GetFlexAdvisorRecommendationsBypassCountForTest() (float64, error) {
	return testutil.GetCounterMetricValue(flexAdvisorRecommendationsBypassCount)
}

// GetMachineConfigSourceInfoValueForTest returns the current value for a given family and source (only for tests).
func GetMachineConfigSourceInfoValueForTest(machineFamily, configSource string) (float64, error) {
	gauge := machineConfigSourceInfo.WithLabelValues(machineFamily, configSource)
	return testutil.GetGaugeMetricValue(gauge)
}

// GetNodesWithAllocationStrategyCountForTest returns the current count for given labels (only for tests).
func GetNodesWithAllocationStrategyCountForTest(requestedStrategy string, fallbackReason AllocationStrategyFallbackReason, machineType string) (float64, error) {
	counter := nodesWithAllocationStrategy.WithLabelValues(requestedStrategy, string(fallbackReason), machineType)
	return testutil.GetCounterMetricValue(counter)
}

// GetScaleupsWithAllocationStrategyCountForTest returns the current count for given labels (only for tests).
func GetScaleupsWithAllocationStrategyCountForTest(requestedStrategy string, fallbackReason AllocationStrategyFallbackReason, source AllocationStrategySource) (float64, error) {
	counter := scaleupsWithAllocationStrategy.WithLabelValues(requestedStrategy, string(fallbackReason), string(source))
	return testutil.GetCounterMetricValue(counter)
}

// GetFleetEfficiencyExistingNodeGroupScoreGapForTest returns the sample count and sum for given labels (only for tests).
func GetFleetEfficiencyExistingNodeGroupScoreGapForTest(selectedNodeGroupType FleetEfficiencyNodeGroupType, provisioningMode FleetEfficiencyProvisioningMode) (uint64, float64, error) {
	observer := fleetEfficiencyExistingNodeGroupScoreGaps.WithLabelValues(string(selectedNodeGroupType), string(provisioningMode))
	count, err := testutil.GetHistogramMetricCount(observer)
	if err != nil {
		return 0, 0, err
	}
	sum, err := testutil.GetHistogramMetricValue(observer)
	if err != nil {
		return 0, 0, err
	}
	return count, sum, nil
}

// GetFleetEfficiencySelectedScoreGapForTest returns the sample count and sum for given labels (only for tests).
func GetFleetEfficiencySelectedScoreGapForTest(selectedNodeGroupType FleetEfficiencyNodeGroupType, provisioningMode FleetEfficiencyProvisioningMode) (uint64, float64, error) {
	observer := fleetEfficiencySelectedScoreGaps.WithLabelValues(string(selectedNodeGroupType), string(provisioningMode))
	count, err := testutil.GetHistogramMetricCount(observer)
	if err != nil {
		return 0, 0, err
	}
	sum, err := testutil.GetHistogramMetricValue(observer)
	if err != nil {
		return 0, 0, err
	}
	return count, sum, nil
}

// GetCCStatusUpdatesCountForTest returns the current count for a given status (only for tests).
func GetCCStatusUpdatesCountForTest(status string) (float64, error) {
	counter := ccStatusUpdatesTotal.WithLabelValues(status)
	return testutil.GetCounterMetricValue(counter)
}

// GetCCStatusApiPatchRequestsCountForTest returns the current count for a given code (only for tests).
func GetCCStatusApiPatchRequestsCountForTest(code string) (float64, error) {
	counter := ccStatusApiPatchRequestsTotal.WithLabelValues(code)
	return testutil.GetCounterMetricValue(counter)
}

// GetCCStatusApiPatchDurationCountForTest returns the current sample count for a given code (only for tests).
func GetCCStatusApiPatchDurationCountForTest(code string) (uint64, error) {
	histogram := ccStatusApiPatchDuration.WithLabelValues(code)
	return testutil.GetHistogramMetricCount(histogram)
}

// GetFilteredFalsePositiveSchedulablePodsEventsForTest returns the current value for a given reason (only for tests).
func GetFilteredFalsePositiveSchedulablePodsEventsForTest(reason FilteredFalsePositiveReason) (float64, error) {
	counter := filteredFalsePositiveSchedulablePodsEvents.WithLabelValues(string(reason))
	return testutil.GetCounterMetricValue(counter)
}

// ResetAllForTest resets all metrics that support it, preventing cross-test
// state contamination. It iterates the same allMetrics and capacityBuffersMetrics
// slices used for registration, so any newly added metric is automatically handled.
func ResetAllForTest() {
	for _, m := range allMetrics {
		if r, ok := m.(interface{ Reset() }); ok {
			r.Reset()
		}
	}
	for _, m := range capacityBuffersMetrics {
		if r, ok := m.(interface{ Reset() }); ok {
			r.Reset()
		}
	}
}

// GetDaemonSetMutationResolutionsCountForTest returns the current count for a given status and reason (only for tests).
func GetDaemonSetMutationResolutionsCountForTest(status, reason string) (float64, error) {
	counter := dsMutationResolutionsTotal.WithLabelValues(status, reason)
	return testutil.GetCounterMetricValue(counter)
}

// GetDaemonSetMutationResolutionDurationSumForTest returns the sum of observed durations for a status and reason (only for tests).
func GetDaemonSetMutationResolutionDurationSumForTest(status, reason string) (float64, error) {
	observer := dsMutationResolutionDuration.WithLabelValues(status, reason)
	return testutil.GetHistogramMetricValue(observer)
}

// GetDemandFungibilityExtractedCountForTest returns the current count for a given source (only for tests).
func GetDemandFungibilityExtractedCountForTest(source DemandFungibilitySource) (float64, error) {
	counter := demandFungibilityExtractedTotal.WithLabelValues(string(source))
	return testutil.GetCounterMetricValue(counter)
}

// GetDemandFungibilityInjectedCountForTest returns the current count for a given source (only for tests).
func GetDemandFungibilityInjectedCountForTest(source DemandFungibilitySource) (float64, error) {
	counter := demandFungibilityInjectedTotal.WithLabelValues(string(source))
	return testutil.GetCounterMetricValue(counter)
}

// GetDemandFungibilityMissingIdCountForTest returns the current count for a given source and reason (only for tests).
func GetDemandFungibilityMissingIdCountForTest(source DemandFungibilitySource, reason string) (float64, error) {
	counter := demandFungibilityMissingIdTotal.WithLabelValues(string(source), reason)
	return testutil.GetCounterMetricValue(counter)
}

// GetResizableVmIpprPreemptionEnabledCountForTest returns the current count for
// a given machine family and reason (only for tests).
func GetResizableVmIpprPreemptionEnabledCountForTest(machineFamily string, reason IpprPreemptionReason) (float64, error) {
	counter := resizableVmIpprPreemptionEnabledTotal.WithLabelValues(machineFamily, string(reason))
	return testutil.GetCounterMetricValue(counter)
}
