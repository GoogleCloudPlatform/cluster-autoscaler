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
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/utils/ptr"
)

func TestRuleFilterMatches(t *testing.T) {
	mustMachine := func(family machinetypes.MachineFamily, name string) machinetypes.MachineType {
		t.Helper()
		m, ok := family.AllMachineTypes(machinetypes.NoConstraints)[name]
		if !ok {
			t.Fatalf("machine type %q not found in family %q", name, family.Name())
		}
		return m
	}

	for _, tc := range []struct {
		name    string
		rule    rules.Rule
		family  machinetypes.MachineFamily
		machine machinetypes.MachineType
		want    bool
	}{
		{
			name:    "nil_rule",
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    true,
		},
		{
			name:    "min_cores_satisfied",
			rule:    rules.NewRule(rules.WithMinCoresRule(ptr.To(8))),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-8"),
			want:    true,
		},
		{
			name:    "min_cores_not_satisfied",
			rule:    rules.NewRule(rules.WithMinCoresRule(ptr.To(8))),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-4"),
			want:    false,
		},
		{
			name:    "min_memory_satisfied",
			rule:    rules.NewRule(rules.WithMinMemoryGbRule(ptr.To(32))),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-8"),
			want:    true,
		},
		{
			name:    "min_memory_not_satisfied",
			rule:    rules.NewRule(rules.WithMinMemoryGbRule(ptr.To(32))),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-4"),
			want:    false,
		},
		{
			name:    "hugepage_1g_unsupported_family",
			rule:    rules.NewRule(rules.WithHugepageSize1gRule(1)),
			family:  machinetypes.M1,
			machine: mustMachine(machinetypes.M1, "m1-ultramem-40"),
			want:    false,
		},
		{
			name:    "hugepage_1g_supported_family",
			rule:    rules.NewRule(rules.WithHugepageSize1gRule(1)),
			family:  machinetypes.M3,
			machine: mustMachine(machinetypes.M3, "m3-ultramem-32"),
			want:    true,
		},
		{
			name:    "hugepage_total_exceeds_capacity",
			rule:    rules.NewRule(rules.WithHugepageSize2mRule(5000)),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    false,
		},
		{
			name:    "hugepage_total_within_capacity",
			rule:    rules.NewRule(rules.WithHugepageSize2mRule(2000)),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    true,
		},
		{
			name:    "numa_memory_manager_unsupported",
			rule:    rules.NewRule(rules.WithMemoryManagerPolicyRule("Static")),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-8"),
			want:    false,
		},
		{
			name:    "numa_topology_policy_supported",
			rule:    rules.NewRule(rules.WithTopologyManagerPolicyRule("best-effort")),
			family:  machinetypes.E4,
			machine: mustMachine(machinetypes.E4, "e4-standard-8"),
			want:    true,
		},
		{
			name:    "numa_topology_scope_unsupported",
			rule:    rules.NewRule(rules.WithTopologyManagerScopeRule("pod")),
			family:  machinetypes.E2,
			machine: mustMachine(machinetypes.E2, "e2-standard-8"),
			want:    false,
		},
		{
			name:    "eviction_memory_rejected",
			rule:    rules.NewRule(rules.WithEvictionSoftMemoryAvailableRule("4Gi")),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    false,
		},
		{
			name:    "eviction_memory_satisfied",
			rule:    rules.NewRule(rules.WithEvictionSoftMemoryAvailableRule("4Gi")),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-4"),
			want:    true,
		},
		{
			name:    "eviction_memory_invalid_ignored",
			rule:    rules.NewRule(rules.WithEvictionSoftMemoryAvailableRule("10%")),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    true,
		},
		{
			name:    "overcommit_sysctl_below_lower_bound",
			rule:    rules.NewRule(rules.WithSysctlsRule(map[string]string{"vm.overcommit_memory": "2"})),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    false,
		},
		{
			name:    "overcommit_sysctl_above_lower_bound",
			rule:    rules.NewRule(rules.WithSysctlsRule(map[string]string{"vm.overcommit_memory": "2"})),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-4"),
			want:    true,
		},
		{
			name:    "overcommit_sysctl_other_value_ignored",
			rule:    rules.NewRule(rules.WithSysctlsRule(map[string]string{"vm.overcommit_memory": "1"})),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-2"),
			want:    true,
		},
		{
			name:    "nested_virtualization_unsupported_family",
			rule:    rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"})),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-8"),
			want:    false,
		},
		{
			name:    "nested_virtualization_supported_family",
			rule:    rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"})),
			family:  machinetypes.C3,
			machine: mustMachine(machinetypes.C3, "c3-standard-4"),
			want:    true,
		},
		{
			name:    "nested_virtualization_bare_metal_rejected",
			rule:    rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"})),
			family:  machinetypes.C3,
			machine: mustMachine(machinetypes.C3, "c3-standard-192-metal"),
			want:    false,
		},
		{
			name:    "nested_virtualization_false_ignored",
			rule:    rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "false"})),
			family:  machinetypes.EK,
			machine: mustMachine(machinetypes.EK, "ek-standard-8"),
			want:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := NewRuleFilter(tc.rule)
			if got := filter.Matches(tc.machine, tc.family); got != tc.want {
				t.Errorf("Matches(%s: %s, %s) = %v, want %v", tc.name, tc.machine.Name, tc.family.Name(), got, tc.want)
			}
		})
	}
}

func TestRuleFilterFilterFamilies(t *testing.T) {
	familyNames := func(families []machinetypes.MachineFamily) []string {
		names := make([]string, 0, len(families))
		for _, f := range families {
			names = append(names, f.Name())
		}
		return names
	}

	for _, tc := range []struct {
		name         string
		rule         rules.Rule
		spec         machinetypes.MachineSpec
		wantFamilies []string
	}{
		{
			name:         "nil_rule_keeps_all",
			spec:         machinetypes.NewMachineSpec([]machinetypes.MachineFamily{machinetypes.EK, machinetypes.E2}, machinetypes.AnyPlatform, "", ""),
			wantFamilies: []string{"ek", "e2"},
		},
		{
			name:         "drops_families_unsupported_by_nested_virtualization",
			rule:         rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"})),
			spec:         machinetypes.NewMachineSpec([]machinetypes.MachineFamily{machinetypes.EK, machinetypes.E4, machinetypes.E2}, machinetypes.AnyPlatform, "", ""),
			wantFamilies: []string{"e4"},
		},
		{
			name:         "keeps_family_when_some_machine_types_survive",
			rule:         rules.NewRule(rules.WithMinCoresRule(ptr.To(8))),
			spec:         machinetypes.NewMachineSpec([]machinetypes.MachineFamily{machinetypes.EK}, machinetypes.AnyPlatform, "", ""),
			wantFamilies: []string{"ek"},
		},
		{
			name:         "drops_family_when_no_machine_type_meets_min_cores",
			rule:         rules.NewRule(rules.WithMinCoresRule(ptr.To(64))),
			spec:         machinetypes.NewMachineSpec([]machinetypes.MachineFamily{machinetypes.EK, machinetypes.N2}, machinetypes.AnyPlatform, "", ""),
			wantFamilies: []string{"n2"},
		},
		{
			name:         "respects_spec_explicit_machine_types",
			rule:         rules.NewRule(rules.WithSelfServiceRule(map[string]string{selfservice.NestedVirtualizationMetadataKey: "true"})),
			spec:         machinetypes.NewExplicitMachineSpec([]machinetypes.MachineFamily{machinetypes.C3}, machinetypes.AnyPlatform, "", "", []string{"c3-standard-192-metal"}),
			wantFamilies: []string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := NewRuleFilter(tc.rule).FilterFamilies(tc.spec)
			if diff := cmp.Diff(tc.wantFamilies, familyNames(got)); diff != "" {
				t.Errorf("FilterFamilies(%s) diff (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}
