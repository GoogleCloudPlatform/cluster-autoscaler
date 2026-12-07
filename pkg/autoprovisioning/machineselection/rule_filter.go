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

package machineselection

import (
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

const overcommitSysctlMachineMemoryLowerBound int64 = 15 * units.GiB

// RuleFilter filters machine types against ComputeClass rule constraints.
// The zero value (or a filter constructed from a nil rule) matches all machine types.
type RuleFilter struct {
	minCores                     int64
	minMemoryBytes               int64
	hugepage1g                   int64
	totalHugepageSizeInMB        int64
	evictionMemoryAvailable      int64
	overcommitSysctlSet          bool
	numaAlignmentNeeded          bool
	requiresNestedVirtualization bool
}

// NewRuleFilter returns a RuleFilter derived from rule.
func NewRuleFilter(rule rules.Rule) RuleFilter {
	if rule == nil {
		return RuleFilter{}
	}
	var hugepage1g, hugepage2m int64
	if v := rule.HugepageSize1g(); v != nil {
		hugepage1g = *v
	}
	if v := rule.HugepageSize2m(); v != nil {
		hugepage2m = *v
	}
	var evictionMemoryAvailable int64
	if s := rule.EvictionSoftMemoryAvailable(); s != nil && *s != "" {
		if q, err := resource.ParseQuantity(*s); err != nil {
			klog.Errorf("Failed to parse EvictionSoft.MemoryAvailable: %v", err)
		} else {
			evictionMemoryAvailable = q.Value()
		}
	}
	return RuleFilter{
		minCores:                     rule.MinCores(),
		minMemoryBytes:               rule.MinMemoryGb() * units.GiB,
		hugepage1g:                   hugepage1g,
		totalHugepageSizeInMB:        hugepage2m*2 + hugepage1g*1024,
		evictionMemoryAvailable:      evictionMemoryAvailable,
		overcommitSysctlSet:          rule.Sysctls()["vm.overcommit_memory"] == "2",
		numaAlignmentNeeded:          rule.MemoryManagerPolicy() != nil || rule.TopologyManagerPolicy() != nil || rule.TopologyManagerScope() != nil,
		requiresNestedVirtualization: rule.SelfServiceMetadata()[selfservice.NestedVirtualizationMetadataKey] == "true",
	}
}

// Matches reports whether machine (belonging to family) satisfies all rule constraints.
func (f RuleFilter) Matches(machine machinetypes.MachineType, family machinetypes.MachineFamily) bool {
	if machine.CPU < f.minCores || machine.Memory < f.minMemoryBytes {
		return false
	}
	if f.hugepage1g > 0 && !family.IsHugepageSize1gSupported() {
		return false
	}
	if f.totalHugepageSizeInMB > machine.MaximumAllocatableHugepageCapacityInMB() {
		return false
	}
	if f.numaAlignmentNeeded && !family.IsNumaAlignmentSupported() {
		return false
	}
	if f.evictionMemoryAvailable > 0 && f.evictionMemoryAvailable >= machine.MaximumAllowedEvictionMemory() {
		return false
	}
	if f.overcommitSysctlSet && machine.Memory < overcommitSysctlMachineMemoryLowerBound {
		return false
	}
	if f.requiresNestedVirtualization && (!family.IsNestedVirtualizationSupported() || machinetypes.IsBareMetal(machine.Name)) {
		klog.V(5).Infof("Skipping machine type %s: machine type or family %s does not support nested virtualization", machine.Name, family.Name())
		return false
	}
	return true
}

// FilterFamilies returns the families from spec that have at least one
// autoprovisioned machine type matching both spec and rule constraints.
func (f RuleFilter) FilterFamilies(spec machinetypes.MachineSpec) []machinetypes.MachineFamily {
	constraints := spec.Constraints()
	var filtered []machinetypes.MachineFamily
	for _, family := range spec.Families {
		for _, machine := range family.AutoprovisionedMachineTypes(constraints) {
			if f.Matches(machine, family) {
				filtered = append(filtered, family)
				break
			}
		}
	}
	return filtered
}
