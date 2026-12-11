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

package conditions

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
)

// machineTypeConfigChecker checks if machine type configuration is valid.
type machineTypeConfigChecker struct {
	provider CloudProvider
}

func (ch *machineTypeConfigChecker) checkRule(rule rules.Rule) *metav1.Condition {
	zones := ch.candidateZones(rule)
	if len(zones) == 0 {
		return nil
	}

	machineType := rule.MachineType()

	// Skipping for undefined machine types.
	if machineType == "" {
		return nil
	}

	var lastError error
	for _, zone := range zones {
		err := ch.provider.ValidateMachineTypeConfig(machineType, zone)
		if err == nil {
			return nil
		}
		lastError = err
	}

	return UnavailableMachineTypeCondition(machineType, lastError)
}

// candidateZones returns the zones where NAP can provision nodes for the rule:
// each reservation's explicit zones, falling back to defaultZones when omitted.
func (ch *machineTypeConfigChecker) candidateZones(rule rules.Rule) []string {
	if len(rule.Reservations()) == 0 {
		return ch.defaultZones(rule)
	}

	zones := sets.New[string]()
	for _, r := range rule.Reservations() {
		rz := r.Zones()
		if len(rz) == 0 {
			rz = ch.defaultZones(rule)
		}
		zones.Insert(rz...)
	}
	return sets.List(zones)
}

func (ch *machineTypeConfigChecker) defaultZones(rule rules.Rule) []string {
	if len(rule.Zones()) > 0 {
		return rule.Zones()
	}
	return ch.provider.GetAutoprovisioningLocations()
}

func (ch *machineTypeConfigChecker) conditionType() string {
	return CrdMisconfiguredCondition
}
