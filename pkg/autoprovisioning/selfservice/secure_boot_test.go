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

package selfservice

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/api/container/v1beta1"
)

func TestShieldedInstanceConfig(t *testing.T) {
	testCases := []struct {
		name     string
		base     *container.ShieldedInstanceConfig
		metadata Metadata
		want     *container.ShieldedInstanceConfig
	}{
		{
			name: "no_base_no_metadata",
		},
		{
			name:     "no_base_unrelated_metadata",
			metadata: Metadata{"other": "true"},
		},
		{
			name: "base_without_metadata_kept",
			base: &container.ShieldedInstanceConfig{EnableSecureBoot: true, EnableIntegrityMonitoring: true},
			want: &container.ShieldedInstanceConfig{EnableSecureBoot: true, EnableIntegrityMonitoring: true},
		},
		{
			name:     "metadata_overrides_base",
			base:     &container.ShieldedInstanceConfig{EnableSecureBoot: false, EnableIntegrityMonitoring: true},
			metadata: Metadata{secureBootMetadataKey: "true", integrityMonitoringMetadataKey: "false"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          true,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
		},
		{
			name:     "secure_boot_metadata_without_base",
			metadata: Metadata{secureBootMetadataKey: "true"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot: true,
				ForceSendFields:  []string{"EnableSecureBoot"},
			},
		},
		{
			name:     "integrity_monitoring_metadata_keeps_base_secure_boot",
			base:     &container.ShieldedInstanceConfig{EnableSecureBoot: true, EnableIntegrityMonitoring: true},
			metadata: Metadata{integrityMonitoringMetadataKey: "false"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          true,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableIntegrityMonitoring"},
			},
		},
		{
			name: "secure_boot_metadata_preserves_base_force_send_fields",
			base: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          false,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableIntegrityMonitoring"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          true,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableIntegrityMonitoring", "EnableSecureBoot"},
			},
		},
		{
			name: "integrity_monitoring_metadata_preserves_base_force_send_fields",
			base: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          false,
				EnableIntegrityMonitoring: true,
				ForceSendFields:           []string{"EnableSecureBoot"},
			},
			metadata: Metadata{integrityMonitoringMetadataKey: "false"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          false,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
		},
		{
			name: "metadata_override_deduplicates_base_force_send_fields",
			base: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          false,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          true,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
		},
		{
			name: "metadata_override_clears_overridden_null_fields",
			base: &container.ShieldedInstanceConfig{
				NullFields: []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot: true,
				ForceSendFields:  []string{"EnableSecureBoot"},
				NullFields:       []string{"EnableIntegrityMonitoring"},
			},
		},
		{
			name: "integrity_monitoring_metadata_clears_overridden_null_fields",
			base: &container.ShieldedInstanceConfig{
				NullFields: []string{"EnableSecureBoot", "EnableIntegrityMonitoring"},
			},
			metadata: Metadata{integrityMonitoringMetadataKey: "false"},
			want: &container.ShieldedInstanceConfig{
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableIntegrityMonitoring"},
				NullFields:                []string{"EnableSecureBoot"},
			},
		},
		{
			name: "metadata_override_clears_all_null_fields_to_nil",
			base: &container.ShieldedInstanceConfig{
				NullFields: []string{"EnableSecureBoot"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want: &container.ShieldedInstanceConfig{
				EnableSecureBoot: true,
				ForceSendFields:  []string{"EnableSecureBoot"},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var wantBase *container.ShieldedInstanceConfig
			if tc.base != nil {
				baseCopy := *tc.base
				baseCopy.ForceSendFields = slices.Clone(tc.base.ForceSendFields)
				baseCopy.NullFields = slices.Clone(tc.base.NullFields)
				wantBase = &baseCopy
			}

			got := ShieldedInstanceConfig(tc.base, tc.metadata)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("ShieldedInstanceConfig(%+v, %v) returned diff (-want +got):\n%s", wantBase, tc.metadata, diff)
			}
			if diff := cmp.Diff(wantBase, tc.base); diff != "" {
				t.Errorf("ShieldedInstanceConfig(%+v, %v) modified base (-want +got):\n%s", wantBase, tc.metadata, diff)
			}
		})
	}
}

func TestShieldedInstanceConfigJSON(t *testing.T) {
	testCases := []struct {
		name     string
		base     *container.ShieldedInstanceConfig
		metadata Metadata
		want     string
	}{
		{
			name: "preserves_inherited_false_force_send_field",
			base: &container.ShieldedInstanceConfig{
				EnableSecureBoot:          false,
				EnableIntegrityMonitoring: false,
				ForceSendFields:           []string{"EnableIntegrityMonitoring"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want:     `{"enableIntegrityMonitoring":false,"enableSecureBoot":true}`,
		},
		{
			name: "null_field_overridden_to_true",
			base: &container.ShieldedInstanceConfig{
				NullFields: []string{"EnableSecureBoot"},
			},
			metadata: Metadata{secureBootMetadataKey: "true"},
			want:     `{"enableSecureBoot":true}`,
		},
		{
			name: "null_field_overridden_to_false",
			base: &container.ShieldedInstanceConfig{
				NullFields: []string{"EnableIntegrityMonitoring"},
			},
			metadata: Metadata{integrityMonitoringMetadataKey: "false"},
			want:     `{"enableIntegrityMonitoring":false}`,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := ShieldedInstanceConfig(tc.base, tc.metadata)
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("json.Marshal(%+v) failed: %v", got, err)
			}
			if string(raw) != tc.want {
				t.Errorf("json.Marshal(%+v) = %s, want %s", got, string(raw), tc.want)
			}
		})
	}
}
