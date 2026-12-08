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

package machinetypes

import (
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/utils/ptr"
)

// Define "raw" type to omit the (f MachineFamily) Equal() function
type rawMF MachineFamily
type rawMT MachineType

var (
	testAmdTurinPlatform     = newCpuPlatformInfo(AmdTurin, amd, []CpuPlatform{"Amd Turin", "amd-turin"})
	testAmdGenoaPlatform     = newCpuPlatformInfo(AmdGenoa, amd, []CpuPlatform{"Amd Genoa", "amd-genoa"})
	testIntelSkylakePlatform = newCpuPlatformInfo(IntelSkylake, intel, []CpuPlatform{"skylake", "intel-skylake"})

	cpSource = newCpuPlatformsSource().
			register(testAmdTurinPlatform).
			register(testAmdGenoaPlatform).
			register(testIntelSkylakePlatform)

	crdAmdTurinPlatform = mcv1.CPUPlatform{
		Name:        AmdTurin,
		Aliases:     []string{"Amd Turin", "amd-turin"},
		Vendor:      ptr.To(amd),
		VendorOrder: ptr.To(int64(1)),
	}

	crdAmdGenoaPlatform = mcv1.CPUPlatform{
		Name:        AmdGenoa,
		Aliases:     []string{"Amd Genoa", "amd-genoa"},
		Vendor:      ptr.To(amd),
		VendorOrder: ptr.To(int64(2)),
	}

	crdIntelSkylakePlatform = mcv1.CPUPlatform{
		Name:        IntelSkylake,
		Aliases:     []string{"skylake", "intel-skylake"},
		Vendor:      ptr.To(intel),
		VendorOrder: ptr.To(int64(1)),
	}
)

func newTestMachineTypeInfo(name string, cpus int64, mem int64) MachineType {
	return MachineType{
		MachineType: gce.MachineType{
			Name:   name,
			CPU:    cpus,
			Memory: mem * bytesPerMiB,
		},
	}

}

func TestToMachineFamilyObject_NilInput(t *testing.T) {
	want := MachineFamily{}
	got, gradedErr := ToMachineFamilyObject(nil, newCpuPlatformsSource(), false)

	if gradedErr.Warning != nil {
		t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
	}
	if gradedErr.Err != nil {
		t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}
	if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_AllProperties(t *testing.T) {
	input := &mcv1.MachineFamily{
		Name: "e2",
		DefaultProperties: mcv1.MachineProperties{
			SystemArchitecture: ptr.To("arm64"),
			ThreadsPerCore:     ptr.To(int64(16)),
			BootDiskConfig: &mcv1.BootDiskConfig{
				DefaultType: "pd-standard",
				Types:       []string{"pd-standard", "pd-ssd"},
			},
			CompactPlacementConfig: &mcv1.CompactPlacementConfig{
				Supported: true,
				MaxCount:  ptr.To(int64(125)),
			},
			CPUPlatforms: []mcv1.CPUPlatform{
				crdAmdTurinPlatform,
				crdAmdGenoaPlatform,
			},
			PersistentDiskTypeConfigs: []mcv1.PersistentDiskTypeConfig{
				{
					Name:             "hyperdisk-balanced",
					ConfidentialMode: ptr.To("CONFIDENTIAL_ONLY"),
				},
				{
					Name:             "pd-balanced",
					ConfidentialMode: ptr.To("CONFIDENTIAL_MODE_UNSPECIFIED"),
				},
			},
			NumaAlignmentUnsupported:     true,
			SupportsNestedVirtualization: ptr.To(true),
		},
		Weights: &mcv1.MachineFamilyWeights{
			Predefined: mcv1.ResourceWeights{
				CPU:      "0.123",
				Memory:   "0.456",
				LocalSSD: "0.78",
			},
		},
	}
	want := MachineFamily{
		name:                     "e2",
		systemArchitecture:       gce.Arm64,
		nonDefaultThreadsPerCore: ptr.To(int64(16)),
		supportedBootDiskTypes: map[string]bool{
			"pd-standard": true,
			"pd-ssd":      true,
		},
		defaultDiskType:          "pd-standard",
		supportCompactPlacement:  true,
		maxCompactPlacementNodes: 125,
		pricingInfo: MachineFamilyPricingInfo{
			CpuPricePerHour:           0.123,
			MemoryPricePerHourPerGb:   0.456,
			LocalSsdPricePerHourPerGb: 0.78,
		},
		supportedCpuPlatforms: CpuPlatformRequirements{
			lowerBound: AmdTurin,
			upperBound: AmdGenoa,
		},
		supportedAttachDiskTypes: map[string]ConfidentialMode{
			"hyperdisk-balanced": ConfidentialOnlyMode,
			"pd-balanced":        UnspecifiedMode,
		},
		numaAlignmentUnsupported:    true,
		supportNestedVirtualization: true,
	}

	got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

	if gradedErr.Warning != nil {
		t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
	}
	if gradedErr.Err != nil {
		t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}

	if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_Name(t *testing.T) {
	input := &mcv1.MachineFamily{
		Name: "e2",
	}
	want := MachineFamily{
		name:                  "e2",
		supportedCpuPlatforms: noPlatformSupported,
	}

	got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

	if gradedErr.Warning != nil {
		t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
	}
	if gradedErr.Err != nil {
		t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}

	if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_SystemArchitecture(t *testing.T) {
	testCases := []struct {
		name         string
		arch         *string
		expectedArch gce.SystemArchitecture
	}{
		{
			name:         "arm64",
			arch:         ptr.To("arm64"),
			expectedArch: gce.Arm64,
		},
		{
			name:         "unknown",
			arch:         ptr.To("noexist"),
			expectedArch: gce.UnknownArch,
		},
		{
			name:         "nil",
			arch:         nil,
			expectedArch: gce.UnknownArch,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "test-family",
				DefaultProperties: mcv1.MachineProperties{
					SystemArchitecture: tc.arch,
				},
			}

			want := MachineFamily{
				name:                  "test-family",
				systemArchitecture:    tc.expectedArch,
				supportedCpuPlatforms: noPlatformSupported,
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if gradedErr.Err != nil {
				t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}
			if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_ThreadsPerCore(t *testing.T) {
	input := &mcv1.MachineFamily{
		Name: "e2",
		DefaultProperties: mcv1.MachineProperties{
			ThreadsPerCore: ptr.To(int64(16)),
		},
	}
	want := MachineFamily{
		name:                     "e2",
		nonDefaultThreadsPerCore: ptr.To(int64(16)),
		supportedCpuPlatforms:    noPlatformSupported,
	}

	got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

	if gradedErr.Warning != nil {
		t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
	}
	if gradedErr.Err != nil {
		t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}

	if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_PageType(t *testing.T) {
	testCases := []struct {
		name              string
		pageType          *string
		expectedHugepages bool
		expectedErr       bool
	}{
		{
			name:              "unspecified",
			pageType:          ptr.To("PAGE_TYPE_UNSPECIFIED"),
			expectedHugepages: false,
		},
		{
			name:              "hugepages 2m tmpfs",
			pageType:          ptr.To("HUGETMPFS_SIZE2M"),
			expectedHugepages: false,
		},
		{
			name:              "hugepages 2m tlb",
			pageType:          ptr.To("HUGETLBFS_SIZE2M"),
			expectedHugepages: false,
		},
		{
			name:              "hugepages 1g",
			pageType:          ptr.To("HUGETLBFS_SIZE1G"),
			expectedHugepages: true,
		},
		{
			name:        "invalid page type",
			pageType:    ptr.To("INVALID_SIZE"),
			expectedErr: true,
		},
		{
			name:              "nil",
			pageType:          nil,
			expectedHugepages: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:     "test-family",
				PageType: tc.pageType,
			}

			want := MachineFamily{
				name:                  "test-family",
				supportHugepageSize1g: tc.expectedHugepages,
				supportedCpuPlatforms: noPlatformSupported,
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if tc.expectedErr {
				if gradedErr.Err == nil {
					t.Errorf("ToMachineFamilyObject() expected error, got nil")
				}
				return
			}

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if gradedErr.Err != nil {
				t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}
			if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_NestedVirtualization(t *testing.T) {
	testCases := []struct {
		name                         string
		supportsNestedVirtualization *bool
		expectedSupported            bool
	}{
		{
			name:                         "supports nested virtualization",
			supportsNestedVirtualization: ptr.To(true),
			expectedSupported:            true,
		},
		{
			name:                         "does not support nested virtualization",
			supportsNestedVirtualization: ptr.To(false),
			expectedSupported:            false,
		},
		{
			name:                         "nil defaults to false",
			supportsNestedVirtualization: nil,
			expectedSupported:            false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "test-family",
				DefaultProperties: mcv1.MachineProperties{
					SupportsNestedVirtualization: tc.supportsNestedVirtualization,
				},
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}
			if got.supportNestedVirtualization != tc.expectedSupported {
				t.Errorf("ToMachineFamilyObject() supportNestedVirtualization = %v, want %v", got.supportNestedVirtualization, tc.expectedSupported)
			}
		})
	}
}

func TestToMachineFamilyObject_BootDiskConfig(t *testing.T) {
	testCases := []struct {
		name           string
		bootDiskConfig *mcv1.BootDiskConfig
		wantErr        bool
		want           MachineFamily
	}{
		{
			name: "valid config",
			bootDiskConfig: &mcv1.BootDiskConfig{
				DefaultType: "pd-standard",
				Types:       []string{"pd-standard", "pd-ssd"},
			},
			wantErr: false,
			want: MachineFamily{
				name: "e2",
				supportedBootDiskTypes: map[string]bool{
					"pd-standard": true,
					"pd-ssd":      true,
				},
				defaultDiskType:       "pd-standard",
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "default disk not in supported list",
			bootDiskConfig: &mcv1.BootDiskConfig{
				DefaultType: "pd-standard",
				Types:       []string{"pd-ssd"},
			},
			wantErr: true,
		},
		{
			name: "only supported disk types with no default type",
			bootDiskConfig: &mcv1.BootDiskConfig{
				Types: []string{"pd-ssd"},
			},
			wantErr: false,
			want: MachineFamily{
				name: "e2",
				supportedBootDiskTypes: map[string]bool{
					"pd-ssd": true,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name:           "nil boot disk config",
			bootDiskConfig: nil,
			wantErr:        false,
			want: MachineFamily{
				name:                  "e2",
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					BootDiskConfig: tc.bootDiskConfig,
				},
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_CompactPlacementConfig(t *testing.T) {
	testCases := []struct {
		name                   string
		compactPlacementConfig *mcv1.CompactPlacementConfig
		wantErr                bool
		want                   MachineFamily
	}{
		{
			name: "valid config",
			compactPlacementConfig: &mcv1.CompactPlacementConfig{
				Supported: true,
				MaxCount:  ptr.To(int64(125)),
			},
			want: MachineFamily{
				name:                     "e2",
				supportCompactPlacement:  true,
				maxCompactPlacementNodes: 125,
				supportedCpuPlatforms:    noPlatformSupported,
			},
		},
		{
			name: "Compact placement unsupported explicitly for machine family",
			compactPlacementConfig: &mcv1.CompactPlacementConfig{
				Supported: false,
			},
			want: MachineFamily{
				name:                     "e2",
				supportCompactPlacement:  false,
				maxCompactPlacementNodes: 0,
				supportedCpuPlatforms:    noPlatformSupported,
			},
		},
		{
			name: "Compact placement valid config - disabled with max count set",
			compactPlacementConfig: &mcv1.CompactPlacementConfig{
				Supported: false,
				MaxCount:  ptr.To(int64(125)),
			},
			want: MachineFamily{
				name:                     "e2",
				supportCompactPlacement:  false,
				maxCompactPlacementNodes: 125,
				supportedCpuPlatforms:    noPlatformSupported,
			},
		},
		{
			name: "Compact placement wrong config - enabled with negative max count",
			compactPlacementConfig: &mcv1.CompactPlacementConfig{
				Supported: true,
				MaxCount:  ptr.To(int64(-5)),
			},
			wantErr: true,
		},
		{
			name:                   "nil compact placement config",
			compactPlacementConfig: nil,
			wantErr:                false,
			want: MachineFamily{
				name:                  "e2",
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					CompactPlacementConfig: tc.compactPlacementConfig,
				},
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_Weights(t *testing.T) {
	testCases := []struct {
		name    string
		weights *mcv1.MachineFamilyWeights
		wantErr bool
		want    MachineFamily
	}{
		// Test cases for weights values being missing.
		{
			name:    "nil weights",
			weights: nil,
			want: MachineFamily{
				name:                  "e2",
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "missing weights",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{},
			},
			wantErr: false,
			want: MachineFamily{
				name: "e2",
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour:         0.0,
					MemoryPricePerHourPerGb: 0.0,
					PreemptibleDiscount:     0.0,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "empty string as a CPU weight in Predefined field",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU:      "",
					Memory:   "0.456",
					LocalSSD: "0.78",
				},
			},
			want: MachineFamily{
				name: "e2",
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour:           0.0,
					MemoryPricePerHourPerGb:   0.456,
					LocalSsdPricePerHourPerGb: 0.78,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "empty string as a CPU weight in Custom field",
			weights: &mcv1.MachineFamilyWeights{
				Custom: &mcv1.ResourceWeights{
					CPU:      "",
					Memory:   "0.456",
					LocalSSD: "0.78",
				},
			},
			want: MachineFamily{
				name: "e2",
				customPricingInfo: &MachineFamilyPricingInfo{
					CpuPricePerHour:           0.0,
					MemoryPricePerHourPerGb:   0.456,
					LocalSsdPricePerHourPerGb: 0.78,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "missing preemptible discount",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU: "0.04",
				},
				Custom: &mcv1.ResourceWeights{
					CPU: "0.05",
				},
			},
			want: MachineFamily{
				name: "e2",
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour: 0.04,
				},
				customPricingInfo: &MachineFamilyPricingInfo{
					CpuPricePerHour: 0.05,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "preemptible discount zero if predefined CPU is zero",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU: "0",
				},
				Preemptible: &mcv1.ResourceWeights{
					CPU: "0.01",
				},
				Custom: &mcv1.ResourceWeights{
					CPU: "0.05",
				},
			},
			want: MachineFamily{
				name: "e2",
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour:     0.0,
					PreemptibleDiscount: 0.0,
				},
				customPricingInfo: &MachineFamilyPricingInfo{
					CpuPricePerHour:     0.05,
					PreemptibleDiscount: 0.0,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		// Test cases for weights values that cannot be parsed.
		{
			name: "invalid CPU price format in Predefined field",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU:      "INVALID",
					Memory:   "0.456",
					LocalSSD: "0.78",
				},
			},
			wantErr: true,
		},
		{
			name: "invalid Memory price format in Predefined field",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU:      "0.123",
					Memory:   "INVALID",
					LocalSSD: "0.78",
				},
			},
			wantErr: true,
		},
		{
			name: "invalid LocalSSD price format in Predefined field",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU:      "0.123",
					Memory:   "0.456",
					LocalSSD: "INVALID",
				},
			},
			wantErr: true,
		},
		{
			name: "invalid CPU price format in Preemptible field",
			weights: &mcv1.MachineFamilyWeights{
				Preemptible: &mcv1.ResourceWeights{
					CPU:      "INVALID",
					Memory:   "0.456",
					LocalSSD: "0.78",
				},
			},
			wantErr: true,
		},
		{
			name: "invalid CPU price format in Custom field",
			weights: &mcv1.MachineFamilyWeights{
				Custom: &mcv1.ResourceWeights{
					CPU:      "INVALID",
					Memory:   "0.456",
					LocalSSD: "0.78",
				},
			},
			wantErr: true,
		},
		// --- Parsing / Converting ---
		{
			name: "valid weights for all fields",
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{
					CPU:      "0.1",
					Memory:   "0.2",
					LocalSSD: "0.3",
				},
				Custom: &mcv1.ResourceWeights{
					CPU:      "0.4",
					Memory:   "0.5",
					LocalSSD: "0.6",
				},
				Preemptible: &mcv1.ResourceWeights{
					CPU:      "0.05",
					Memory:   "0.06",
					LocalSSD: "0.07",
				},
			},
			want: MachineFamily{
				name: "e2",
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour:           0.1,
					MemoryPricePerHourPerGb:   0.2,
					LocalSsdPricePerHourPerGb: 0.3,
					PreemptibleDiscount:       0.05 / 0.1,
				},
				customPricingInfo: &MachineFamilyPricingInfo{
					CpuPricePerHour:           0.4,
					MemoryPricePerHourPerGb:   0.5,
					LocalSsdPricePerHourPerGb: 0.6,
					PreemptibleDiscount:       0.05 / 0.1,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:    "e2",
				Weights: tc.weights,
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_PersistentDiskTypeConfigs(t *testing.T) {
	testCases := []struct {
		name    string
		configs []mcv1.PersistentDiskTypeConfig
		wantErr bool
		want    map[string]ConfidentialMode
	}{
		{
			name:    "nil configs",
			configs: nil,
			want:    nil,
		},
		{
			name:    "empty configs",
			configs: []mcv1.PersistentDiskTypeConfig{},
			want:    nil,
		},
		{
			name: "missing name",
			configs: []mcv1.PersistentDiskTypeConfig{
				{
					Name:             "",
					ConfidentialMode: ptr.To("CONFIDENTIAL_ONLY"),
				},
			},
			wantErr: true,
		},
		{
			name: "invalid confidential mode",
			configs: []mcv1.PersistentDiskTypeConfig{
				{
					Name:             "pd-standard",
					ConfidentialMode: ptr.To("INVALID_MODE"),
				},
			},
			wantErr: true,
		},
		{
			name: "valid configs - all mode types",
			configs: []mcv1.PersistentDiskTypeConfig{
				{
					Name:             "pd-ssd",
					ConfidentialMode: ptr.To("CONFIDENTIAL_ONLY"),
				},
				{
					Name:             "pd-standard",
					ConfidentialMode: ptr.To("NON_CONFIDENTIAL_ONLY"),
				},
				{
					Name:             "pd-balanced",
					ConfidentialMode: ptr.To("CONFIDENTIAL_MODE_UNSPECIFIED"),
				},
				{
					Name:             "hyperdisk-balanced",
					ConfidentialMode: nil,
				},
				{
					Name:             "pd-extreme",
					ConfidentialMode: ptr.To("UNSPECIFIED"),
				},
				{
					Name:             "hyperdisk-extreme",
					ConfidentialMode: ptr.To(""),
				},
			},
			want: map[string]ConfidentialMode{
				"pd-ssd":             ConfidentialOnlyMode,
				"pd-standard":        NonConfidentialOnlyMode,
				"pd-balanced":        UnspecifiedMode,
				"hyperdisk-balanced": UnspecifiedMode,
				"pd-extreme":         UnspecifiedMode,
				"hyperdisk-extreme":  UnspecifiedMode,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					PersistentDiskTypeConfigs: tc.configs,
				},
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(tc.want, got.supportedAttachDiskTypes, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("supportedAttachDiskTypes mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_UsagePolicy(t *testing.T) {
	testCases := []struct {
		name              string
		usagePolicy       *mcv1.UsagePolicy
		defaultProperties mcv1.MachineProperties
		weights           *mcv1.MachineFamilyWeights
		machineTypes      []mcv1.MachineType
		wantErr           bool
		want              MachineFamily
	}{
		{
			name: "No usage policy - full extraction",
			defaultProperties: mcv1.MachineProperties{
				SystemArchitecture: ptr.To("arm64"),
			},
			machineTypes: []mcv1.MachineType{
				{
					Name:      "e2-micro",
					Resources: mcv1.MachineResources{CPUs: 2, Memory: 1024},
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{CPU: "1.0"},
			},
			want: MachineFamily{
				name:                  "e2",
				supportedCpuPlatforms: noPlatformSupported,
				systemArchitecture:    gce.Arm64,
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour: 1.0,
				},
				autoprovisionedMachineTypes: map[string]MachineType{
					"e2-micro": {
						MachineType: gce.MachineType{
							Name:   "e2-micro",
							CPU:    2,
							Memory: 1024 * bytesPerMiB,
						},
						priceInfo: &MachinePriceInfo{
							instancePrice: ptr.To(0.5),
						},
					},
				},
			},
		},
		{
			name: "Legacy - ignores all CRD data",
			usagePolicy: &mcv1.UsagePolicy{
				Mode: ptr.To(mcv1.UsagePolicyModeLegacy),
			},
			defaultProperties: mcv1.MachineProperties{
				SystemArchitecture: ptr.To("arm64"),
			},
			machineTypes: []mcv1.MachineType{
				{
					Name:      "e2-micro",
					Resources: mcv1.MachineResources{CPUs: 2, Memory: 1024},
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{CPU: "1.0"},
			},
			want: MachineFamily{
				name: "e2",
				usagePolicy: &UsagePolicy{
					MachineProperties: false,
					Weights:           false,
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "Weights only - extracts weights, ignores rest of CRD",
			usagePolicy: &mcv1.UsagePolicy{
				Mode: ptr.To(mcv1.UsagePolicyModeWeightsOnly),
			},
			defaultProperties: mcv1.MachineProperties{
				SystemArchitecture: ptr.To("arm64"),
			},
			machineTypes: []mcv1.MachineType{
				{
					Name:      "e2-micro",
					Resources: mcv1.MachineResources{CPUs: 2, Memory: 1024},
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{CPU: "1.0"},
			},
			want: MachineFamily{
				name: "e2",
				usagePolicy: &UsagePolicy{
					MachineProperties: false,
					Weights:           true,
				},
				supportedCpuPlatforms: noPlatformSupported,
				pricingInfo: MachineFamilyPricingInfo{
					CpuPricePerHour: 1.0,
				},
				otherMachineTypes: map[string]MachineType{
					"e2-micro": {
						MachineType: gce.MachineType{
							Name: "e2-micro",
						},
						priceInfo: &MachinePriceInfo{
							instancePrice: ptr.To(0.5),
						},
					},
				},
			},
		},
		{
			name: "Weights only bypasses properties validation",
			usagePolicy: &mcv1.UsagePolicy{
				Mode: ptr.To(mcv1.UsagePolicyModeWeightsOnly),
			},
			machineTypes: []mcv1.MachineType{
				{
					Name: "e2-micro",
					// Missing CPUs and Memory
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			want: MachineFamily{
				name: "e2",
				usagePolicy: &UsagePolicy{
					MachineProperties: false,
					Weights:           true,
				},
				supportedCpuPlatforms: noPlatformSupported,
				otherMachineTypes: map[string]MachineType{
					"e2-micro": {
						MachineType: gce.MachineType{
							Name: "e2-micro",
						},
						priceInfo: &MachinePriceInfo{
							instancePrice: ptr.To(0.5),
						},
					},
				},
			},
		},
		{
			name: "PropertiesOnly - extracts properties, ignores weights",
			usagePolicy: &mcv1.UsagePolicy{
				Mode: ptr.To(mcv1.UsagePolicyModePropertiesOnly),
			},
			defaultProperties: mcv1.MachineProperties{
				SystemArchitecture: ptr.To("arm64"),
			},
			machineTypes: []mcv1.MachineType{
				{
					Name:      "e2-micro",
					Resources: mcv1.MachineResources{CPUs: 2, Memory: 1024},
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{CPU: "1.0"},
			},
			want: MachineFamily{
				name: "e2",
				usagePolicy: &UsagePolicy{
					MachineProperties: true,
					Weights:           false,
				},
				supportedCpuPlatforms: noPlatformSupported,
				systemArchitecture:    gce.Arm64,
				autoprovisionedMachineTypes: map[string]MachineType{
					"e2-micro": {
						MachineType: gce.MachineType{
							Name:   "e2-micro",
							CPU:    2,
							Memory: 1024 * bytesPerMiB,
						},
					},
				},
			},
		},
		{
			name: "PropertiesOnly bypasses weights validation",
			usagePolicy: &mcv1.UsagePolicy{
				Mode: ptr.To(mcv1.UsagePolicyModePropertiesOnly),
			},
			defaultProperties: mcv1.MachineProperties{
				SystemArchitecture: ptr.To("arm64"),
			},
			weights: &mcv1.MachineFamilyWeights{
				Predefined: mcv1.ResourceWeights{CPU: "INVALID"},
			},
			want: MachineFamily{
				name: "e2",
				usagePolicy: &UsagePolicy{
					MachineProperties: true,
					Weights:           false,
				},
				supportedCpuPlatforms: noPlatformSupported,
				systemArchitecture:    gce.Arm64,
			},
		},
		{
			name: "Full extraction enforces properties validation",
			machineTypes: []mcv1.MachineType{
				{
					Name: "e2-micro",
					// Missing CPUs and Memory
					Weights: &mcv1.MachineTypeWeights{
						InstanceWeight: ptr.To("0.5"),
					},
				},
			},
			wantErr: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:              "e2",
				UsagePolicy:       tc.usagePolicy,
				DefaultProperties: tc.defaultProperties,
				Weights:           tc.weights,
				MachineTypes:      tc.machineTypes,
			}
			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Warning != nil {
				t.Errorf("ToMachineFamilyObject() unexpected warning = %v", gradedErr.Warning)
			}
			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			backfillAndPrecomputeIfRequired(&tc.want, got.usagePolicy)

			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}, MachinePriceInfo{}, MachineType{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_Accelerators(t *testing.T) {
	tpuAccelerator := mcv1.Accelerator{Name: "tpu-v5-lite-podslice", ProviderType: ptr.To("tpu")}
	gpuAccelerator := mcv1.Accelerator{Name: "nvidia-l4", ProviderType: ptr.To("nvidia")}
	tpuMachineType := mcv1.MachineType{
		Name:      "ct5lp-hightpu-4t",
		Resources: mcv1.MachineResources{CPUs: 112, Memory: 196608, Accelerator: &mcv1.AcceleratorSpec{Name: tpuAccelerator.Name, FixedCount: 4}},
	}
	gpuMachineType := mcv1.MachineType{
		Name:      "g2-standard-4",
		Resources: mcv1.MachineResources{CPUs: 4, Memory: 16384, Accelerator: &mcv1.AcceleratorSpec{Name: gpuAccelerator.Name, FixedCount: 1}},
	}
	cpuMachineType := mcv1.MachineType{
		Name:      "g2-cpu-only",
		Resources: mcv1.MachineResources{CPUs: 4, Memory: 16384},
	}
	testCases := []struct {
		name         string
		usagePolicy  *mcv1.UsagePolicy
		accelerators []mcv1.Accelerator
		machineTypes []mcv1.MachineType
		wantErr      error
	}{
		{
			name:         "no accelerators",
			machineTypes: []mcv1.MachineType{cpuMachineType},
		},
		{
			name:         "tpu_family",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{tpuMachineType},
		},
		{
			name:         "gpu_family",
			accelerators: []mcv1.Accelerator{gpuAccelerator},
			machineTypes: []mcv1.MachineType{gpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "family_gpu_accelerator_only",
			accelerators: []mcv1.Accelerator{gpuAccelerator},
			machineTypes: []mcv1.MachineType{cpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "tpu_and_gpu_accelerators",
			accelerators: []mcv1.Accelerator{tpuAccelerator, gpuAccelerator},
			machineTypes: []mcv1.MachineType{tpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "unset_provider_type",
			accelerators: []mcv1.Accelerator{{Name: tpuAccelerator.Name}},
			machineTypes: []mcv1.MachineType{tpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "unspecified_provider_type",
			accelerators: []mcv1.Accelerator{{Name: tpuAccelerator.Name, ProviderType: ptr.To("unspecified")}},
			machineTypes: []mcv1.MachineType{tpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "machine_type_accelerator_not_listed",
			machineTypes: []mcv1.MachineType{tpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "properties_only_with_gpu",
			usagePolicy:  &mcv1.UsagePolicy{Mode: ptr.To(mcv1.UsagePolicyModePropertiesOnly)},
			accelerators: []mcv1.Accelerator{gpuAccelerator},
			machineTypes: []mcv1.MachineType{gpuMachineType},
			wantErr:      errAcceleratorsNotSupported,
		},
		{
			name:         "weights_only_ignores_gpu",
			usagePolicy:  &mcv1.UsagePolicy{Mode: ptr.To(mcv1.UsagePolicyModeWeightsOnly)},
			accelerators: []mcv1.Accelerator{gpuAccelerator},
			machineTypes: []mcv1.MachineType{gpuMachineType},
		},
		{
			name:         "legacy_ignores_gpu",
			usagePolicy:  &mcv1.UsagePolicy{Mode: ptr.To(mcv1.UsagePolicyModeLegacy)},
			accelerators: []mcv1.Accelerator{gpuAccelerator},
			machineTypes: []mcv1.MachineType{gpuMachineType},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:         "test-family",
				UsagePolicy:  tc.usagePolicy,
				Accelerators: tc.accelerators,
				MachineTypes: tc.machineTypes,
			}

			_, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if !errors.Is(gradedErr.Err, tc.wantErr) {
				t.Errorf("ToMachineFamilyObject(%q) error = %v, want %v", tc.name, gradedErr.Err, tc.wantErr)
			}
		})
	}
}

func TestToMachineFamilyObject_TPUValidation(t *testing.T) {
	tpuAccelerator := mcv1.Accelerator{Name: "tpu7x", ProviderType: ptr.To("tpu")}
	tpuMachineType := func(name string, spec mcv1.AcceleratorSpec) mcv1.MachineType {
		return mcv1.MachineType{
			Name:      name,
			Resources: mcv1.MachineResources{CPUs: 224, Memory: 1015808, Accelerator: &spec},
		}
	}
	testCases := []struct {
		name         string
		accelerators []mcv1.Accelerator
		machineTypes []mcv1.MachineType
		wantErr      bool
	}{
		{
			name:         "valid",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{
				tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x", FixedCount: 4, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("2x2x1")}}),
			},
		},
		{
			name:         "valid_without_single_host_topology",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x", FixedCount: 4})},
		},
		{
			name:         "empty_accelerator_name",
			accelerators: []mcv1.Accelerator{{ProviderType: ptr.To("tpu")}},
			wantErr:      true,
		},
		{
			name:         "multiple_tpu_types",
			accelerators: []mcv1.Accelerator{tpuAccelerator, {Name: "tpu7", ProviderType: ptr.To("tpu")}},
			wantErr:      true,
		},
		{
			name:         "empty_machine_type_accelerator_name",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{FixedCount: 4})},
			wantErr:      true,
		},
		{
			name:         "zero_fixed_count",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x"})},
			wantErr:      true,
		},
		{
			name:         "unparsable_single_host_topology",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{
				tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x", FixedCount: 4, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("2by2")}}),
			},
			wantErr: true,
		},
		{
			name:         "negative_topology_dimensions",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{
				tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x", FixedCount: 4, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("-2x-2")}}),
			},
			wantErr: true,
		},
		{
			name:         "topology_count_mismatch",
			accelerators: []mcv1.Accelerator{tpuAccelerator},
			machineTypes: []mcv1.MachineType{
				tpuMachineType("tpu7x-standard-4t", mcv1.AcceleratorSpec{Name: "tpu7x", FixedCount: 4, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("2x2x2")}}),
			},
			wantErr: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:         "tpu7x",
				Accelerators: tc.accelerators,
				MachineTypes: tc.machineTypes,
			}

			_, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gotErr := gradedErr.Err != nil; gotErr != tc.wantErr {
				t.Errorf("ToMachineFamilyObject(%q) error = %v, want error: %t", tc.name, gradedErr.Err, tc.wantErr)
			}
			if tc.wantErr && errors.Is(gradedErr.Err, errAcceleratorsNotSupported) {
				t.Errorf("ToMachineFamilyObject(%q) error = %v, want validation error instead of %v", tc.name, gradedErr.Err, errAcceleratorsNotSupported)
			}
		})
	}
}

func TestToMachineFamilyObject_TPU(t *testing.T) {
	input := &mcv1.MachineFamily{
		Name:                   "ct5lp",
		AcceleratorSliceConfig: &mcv1.AcceleratorSliceConfig{Supported: ptr.To(true)},
		// The SoT can list the same TPU twice under different GCE aliases.
		Accelerators: []mcv1.Accelerator{
			{Name: "tpu-v5-lite-podslice", ProviderType: ptr.To("tpu"), Configurations: []mcv1.AcceleratorConfig{{Count: 16}}},
			{Name: "tpu-v5-lite-podslice", ProviderType: ptr.To("tpu")},
		},
		MachineTypes: []mcv1.MachineType{
			{
				Name: "ct5lp-hightpu-1t",
				Resources: mcv1.MachineResources{
					CPUs:        24,
					Memory:      49152,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu-v5-lite-podslice", FixedCount: 1, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("1x1")}},
				},
			},
			{
				Name: "ct5lp-hightpu-8t",
				Resources: mcv1.MachineResources{
					CPUs:   224,
					Memory: 393216,
					// No single-host topology, like ct3p-hightpu-4t.
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu-v5-lite-podslice", FixedCount: 8},
				},
				Properties: &mcv1.MachineProperties{DWSDisabled: ptr.To(true)},
			},
		},
	}
	want := MachineFamily{
		name:                  "ct5lp",
		supportedCpuPlatforms: noPlatformSupported,
		// maxChipsPerNode comes from the largest fixed count (8t), not from the accelerator configurations.
		supportedTPU:             &TPU{name: "tpu-v5-lite-podslice", isNAPSupported: true, maxChipsPerNode: 8},
		supportsAcceleratorSlice: true,
		autoprovisionedMachineTypes: map[string]MachineType{
			"ct5lp-hightpu-1t": newTestMachineTypeInfo("ct5lp-hightpu-1t", 24, 49152).withTPU("tpu-v5-lite-podslice", 1, "1x1"),
			"ct5lp-hightpu-8t": newTestMachineTypeInfo("ct5lp-hightpu-8t", 224, 393216).withTPU("tpu-v5-lite-podslice", 8, "").withDwsDisabled(),
		},
	}
	backfillAndPrecomputeIfRequired(&want, nil)

	got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

	if gradedErr.Err != nil {
		t.Fatalf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}
	if diff := cmp.Diff(rawMF(want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}, MachineType{}, TPU{}, tpuSpec{}), cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_TPUMaxChipsPerNodeFromConfigurations(t *testing.T) {
	input := &mcv1.MachineFamily{
		Name: "ct5lp",
		Accelerators: []mcv1.Accelerator{
			{Name: "tpu-v5-lite-podslice", ProviderType: ptr.To("tpu"), Configurations: []mcv1.AcceleratorConfig{{Count: 4}, {Count: 8}}},
		},
	}
	want := &TPU{name: "tpu-v5-lite-podslice", isNAPSupported: true, maxChipsPerNode: 8}

	got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

	if gradedErr.Err != nil {
		t.Fatalf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
	}
	if diff := cmp.Diff(want, got.supportedTPU, cmp.AllowUnexported(TPU{})); diff != "" {
		t.Errorf("ToMachineFamilyObject() supportedTPU mismatch (-want +got):\n%s", diff)
	}
}

func TestToMachineFamilyObject_TPUNAPSupport(t *testing.T) {
	const tpuName = "tpu7x"
	testCases := []struct {
		name        string
		napDisabled []*bool
		want        bool
	}{
		{name: "unset_supported", napDisabled: []*bool{nil}, want: true},
		{name: "disabled_not_supported", napDisabled: []*bool{ptr.To(true)}, want: false},
		// A TPU is NAP-supported if any of its entries is not NAPDisabled.
		{name: "duplicates_unset_and_disabled_supported", napDisabled: []*bool{nil, ptr.To(true)}, want: true},
		{name: "duplicates_disabled_and_enabled_supported", napDisabled: []*bool{ptr.To(true), ptr.To(false)}, want: true},
		{name: "duplicates_all_disabled_not_supported", napDisabled: []*bool{ptr.To(true), ptr.To(true)}, want: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{Name: tpuName}
			for _, napDisabled := range tc.napDisabled {
				input.Accelerators = append(input.Accelerators, mcv1.Accelerator{Name: tpuName, ProviderType: ptr.To("tpu"), NAPDisabled: napDisabled})
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject(%q) unexpected error = %v", tc.name, gradedErr.Err)
			}

			if got.supportedTPU == nil || got.supportedTPU.name != tpuName {
				t.Fatalf("ToMachineFamilyObject(%q).supportedTPU = %+v, want TPU named %q", tc.name, got.supportedTPU, tpuName)
			}
			if got.supportedTPU.isNAPSupported != tc.want {
				t.Errorf("ToMachineFamilyObject(%q).supportedTPU.isNAPSupported = %v, want %v", tc.name, got.supportedTPU.isNAPSupported, tc.want)
			}
		})
	}
}

func TestToMachineFamilyObject_HardcodedTPUFamilyParity(t *testing.T) {
	for _, family := range []MachineFamily{CT3, CT3P, CT4L, CT4P, CT5L, CT5LP, CT5P, CT6E, TPU7X, TPU7, TPU8I} {
		t.Run(family.Name(), func(t *testing.T) {
			input := toMachineConfigFamily(t, family)
			want := family
			if family.dwsDisabled {
				// Machine types inherit DWSDisabled from DefaultProperties, while the
				// hard-coded families set it only on the family.
				want = withMachineTypesNotInDWS(family)
			}

			// The hard-coded families use real CPU platform names, so convert with the production platforms.
			got, gradedErr := ToMachineFamilyObject(input, cpuPlatforms, false)

			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject(%q) unexpected error = %v", family.Name(), gradedErr.Err)
			}
			// toMachineConfigFamily emits no weights (pricing is out of scope), so pricing fields are ignored.
			opts := []cmp.Option{
				cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}, MachineType{}, TPU{}, tpuSpec{}),
				cmpopts.IgnoreFields(rawMF{}, "pricingInfo", "customPricingInfo"),
				cmpopts.IgnoreFields(MachineType{}, "priceInfo"),
				cmpopts.EquateEmpty(),
			}
			if diff := cmp.Diff(rawMF(want), rawMF(got), opts...); diff != "" {
				t.Errorf("ToMachineFamilyObject(%q) mismatch with the hard-coded family (-want +got):\n%s", family.Name(), diff)
			}
		})
	}
}

// withMachineTypesNotInDWS returns a copy of family with every machine type marked as not in DWS.
func withMachineTypesNotInDWS(family MachineFamily) MachineFamily {
	family.autoprovisionedMachineTypes = withNotInDWS(family.autoprovisionedMachineTypes)
	family.otherMachineTypes = withNotInDWS(family.otherMachineTypes)
	family.precomputeAllMachineTypes()
	return family
}

func withNotInDWS(machineTypes map[string]MachineType) map[string]MachineType {
	result := make(map[string]MachineType, len(machineTypes))
	for name, mt := range machineTypes {
		result[name] = mt.withDwsDisabled()
	}
	return result
}

// toMachineConfigFamily builds the MachineConfig CRD representation of a hard-coded TPU family.
//
// It supports only the fields used by the hard-coded TPU families, and fails the test for any other.
func toMachineConfigFamily(t *testing.T, family MachineFamily) *mcv1.MachineFamily {
	t.Helper()
	hasConfidentialNodes := family.supportConfidentialNodes || len(family.supportConfidentialNodeTypes) > 0
	hasOtherUnsupportedFields := family.resizableConfig != nil || family.maxCompactPlacementNodes > 0 || len(family.supportedGpuTypes) > 0
	if hasConfidentialNodes || hasOtherUnsupportedFields {
		t.Fatalf("family %q has fields not supported by toMachineConfigFamily", family.Name())
	}
	result := &mcv1.MachineFamily{
		Name: family.Name(),
		DefaultProperties: mcv1.MachineProperties{
			SystemArchitecture:           ptr.To(string(family.systemArchitecture)),
			CPUPlatforms:                 toMachineConfigCPUPlatforms(family.supportedCpuPlatforms),
			ThreadsPerCore:               family.nonDefaultThreadsPerCore,
			BootDiskConfig:               &mcv1.BootDiskConfig{Types: slices.Sorted(maps.Keys(family.supportedBootDiskTypes)), DefaultType: family.defaultDiskType},
			NumaAlignmentUnsupported:     family.numaAlignmentUnsupported,
			DWSDisabled:                  ptr.To(family.dwsDisabled),
			SupportsNestedVirtualization: ptr.To(family.supportNestedVirtualization),
		},
		AcceleratorSliceConfig: &mcv1.AcceleratorSliceConfig{Supported: ptr.To(family.supportsAcceleratorSlice)},
	}
	for name, mode := range family.supportedAttachDiskTypes {
		config := mcv1.PersistentDiskTypeConfig{Name: name}
		switch mode {
		case ConfidentialOnlyMode:
			config.ConfidentialMode = ptr.To("CONFIDENTIAL_ONLY")
		case NonConfidentialOnlyMode:
			config.ConfidentialMode = ptr.To("NON_CONFIDENTIAL_ONLY")
		}
		result.DefaultProperties.PersistentDiskTypeConfigs = append(result.DefaultProperties.PersistentDiskTypeConfigs, config)
	}
	if family.supportHugepageSize1g {
		result.PageType = ptr.To("HUGETLBFS_SIZE1G")
	}
	if family.supportedTPU != nil {
		result.Accelerators = append(result.Accelerators, mcv1.Accelerator{Name: family.supportedTPU.name, ProviderType: ptr.To("tpu"), NAPDisabled: ptr.To(!family.supportedTPU.isNAPSupported)})
	}
	for _, mt := range family.autoprovisionedMachineTypes {
		result.MachineTypes = append(result.MachineTypes, toMachineConfigType(t, mt, false))
	}
	for _, mt := range family.otherMachineTypes {
		result.MachineTypes = append(result.MachineTypes, toMachineConfigType(t, mt, true))
	}
	return result
}

// toMachineConfigType builds the MachineConfig CRD representation of a hard-coded TPU machine type.
func toMachineConfigType(t *testing.T, mt MachineType, napDisabled bool) mcv1.MachineType {
	t.Helper()
	hasUnsupportedConfig := mt.gpuOverridden != nil || mt.ephemeralLocalSsdCfg != nil || mt.confidentialNodeCfg != nil || mt.resizableConfig != nil || mt.cpuPlatformRequirements != nil || mt.supportedDisksOverride != nil
	memoryNotWholeMiB := mt.Memory%bytesPerMiB != 0
	if hasUnsupportedConfig || memoryNotWholeMiB {
		t.Fatalf("machine type %q has fields not supported by toMachineConfigType", mt.Name)
	}
	result := mcv1.MachineType{
		Name:      mt.Name,
		Resources: mcv1.MachineResources{CPUs: mt.CPU, Memory: mt.Memory / bytesPerMiB},
		Properties: &mcv1.MachineProperties{
			NAPDisabled:         ptr.To(napDisabled),
			ExplicitRequestOnly: ptr.To(mt.explicitReqOnly),
		},
	}
	// An explicit false would override DWSDisabled of the family.
	if mt.notInDWS {
		result.Properties.DWSDisabled = ptr.To(true)
	}
	if mt.threadsPerCore > 0 {
		result.Properties.ThreadsPerCore = ptr.To(mt.threadsPerCore)
	}
	if mt.tpu != nil {
		result.Resources.Accelerator = &mcv1.AcceleratorSpec{Name: mt.tpu.tpuType, FixedCount: mt.tpu.fixedChipCount}
		if mt.tpu.singleHostTopology != "" {
			result.Resources.Accelerator.TpuConfig = &mcv1.TpuConfig{SingleHostTopology: ptr.To(mt.tpu.singleHostTopology)}
		}
	}
	return result
}

// toMachineConfigCPUPlatforms returns the CPU platforms of the MachineConfig CRD that convert to requirements.
func toMachineConfigCPUPlatforms(requirements CpuPlatformRequirements) []mcv1.CPUPlatform {
	if requirements == noPlatformSupported {
		return nil
	}
	return []mcv1.CPUPlatform{{Name: string(requirements.lowerBound)}, {Name: string(requirements.upperBound)}}
}

func TestToMachineFamilyObject_NAPDisabled(t *testing.T) {
	testCases := []struct {
		name              string
		familyNAPDisabled *bool
		types             []mcv1.MachineType
		wantAuto          []string
		wantOther         []string
	}{
		{
			name:              "Family disabled by default",
			familyNAPDisabled: ptr.To(true),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(false)}},
			},
			wantAuto:  []string{"t2"},
			wantOther: []string{"t1"},
		},
		{
			name:              "Family disabled by default, non-override set in machine types",
			familyNAPDisabled: ptr.To(true),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(false)}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(true)}},
			},
			wantAuto:  []string{"t1"},
			wantOther: []string{"t2"},
		},
		{
			name:              "Family enabled by default",
			familyNAPDisabled: ptr.To(false),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(true)}},
			},
			wantAuto:  []string{"t1"},
			wantOther: []string{"t2"},
		},
		{
			name:              "Family enabled by default, non-override set in machine types",
			familyNAPDisabled: ptr.To(false),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(false)}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(true)}},
			},
			wantAuto:  []string{"t1"},
			wantOther: []string{"t2"},
		},
		{
			name:              "Family nil (defaults to enabled)",
			familyNAPDisabled: nil,
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{NAPDisabled: ptr.To(true)}},
			},
			wantAuto:  []string{"t1"},
			wantOther: []string{"t2"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "test-family",
				DefaultProperties: mcv1.MachineProperties{
					NAPDisabled: tc.familyNAPDisabled,
				},
				MachineTypes: tc.types,
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			if gradedErr.Err != nil {
				t.Errorf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}

			// Check autoprovisioned
			for _, name := range tc.wantAuto {
				if _, ok := got.autoprovisionedMachineTypes[name]; !ok {
					t.Errorf("Expected %q to be in autoprovisionedMachineTypes", name)
				}
			}
			if len(got.autoprovisionedMachineTypes) != len(tc.wantAuto) {
				t.Errorf("autoprovisionedMachineTypes length mismatch: got %d, want %d", len(got.autoprovisionedMachineTypes), len(tc.wantAuto))
			}

			// Check other
			for _, name := range tc.wantOther {
				if _, ok := got.otherMachineTypes[name]; !ok {
					t.Errorf("Expected %q to be in otherMachineTypes", name)
				}
			}
			if len(got.otherMachineTypes) != len(tc.wantOther) {
				t.Errorf("otherMachineTypes length mismatch: got %d, want %d", len(got.otherMachineTypes), len(tc.wantOther))
			}
		})
	}
}

func TestToMachineFamilyObject_ExplicitRequestOnly(t *testing.T) {
	testCases := []struct {
		name                       string
		defaultExplicitRequestOnly *bool
		types                      []mcv1.MachineType
		wantExplicitReqOnly        map[string]bool
	}{
		{
			name:                       "Family explicit request only by default",
			defaultExplicitRequestOnly: ptr.To(true),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{ExplicitRequestOnly: ptr.To(false)}},
				{Name: "t3", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{}},
			},
			wantExplicitReqOnly: map[string]bool{
				"t1": true,
				"t2": false,
				"t3": true,
			},
		},
		{
			name:                       "Family not explicit request only by default",
			defaultExplicitRequestOnly: ptr.To(false),
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{ExplicitRequestOnly: ptr.To(true)}},
			},
			wantExplicitReqOnly: map[string]bool{
				"t1": false,
				"t2": true,
			},
		},
		{
			name:                       "Family nil (defaults to not explicit request only)",
			defaultExplicitRequestOnly: nil,
			types: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{ExplicitRequestOnly: ptr.To(true)}},
			},
			wantExplicitReqOnly: map[string]bool{
				"t1": false,
				"t2": true,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "test-family",
				DefaultProperties: mcv1.MachineProperties{
					ExplicitRequestOnly: tc.defaultExplicitRequestOnly,
				},
				MachineTypes: tc.types,
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}

			if len(got.otherMachineTypes) != 0 {
				t.Errorf("otherMachineTypes length = %d, want 0", len(got.otherMachineTypes))
			}
			if len(got.autoprovisionedMachineTypes) != len(tc.wantExplicitReqOnly) {
				t.Fatalf("autoprovisionedMachineTypes length = %d, want %d", len(got.autoprovisionedMachineTypes), len(tc.wantExplicitReqOnly))
			}
			for name, wantExplicit := range tc.wantExplicitReqOnly {
				mt, ok := got.autoprovisionedMachineTypes[name]
				if !ok {
					t.Errorf("Expected %q to be in autoprovisionedMachineTypes", name)
					continue
				}
				if mt.explicitReqOnly != wantExplicit {
					t.Errorf("autoprovisionedMachineTypes[%q].explicitReqOnly = %v, want %v", name, mt.explicitReqOnly, wantExplicit)
				}
			}
		})
	}
}

func TestToMachineFamilyObject_AcceleratorSliceConfig(t *testing.T) {
	testCases := []struct {
		name                   string
		acceleratorSliceConfig *mcv1.AcceleratorSliceConfig
		want                   bool
	}{
		{name: "config unset", acceleratorSliceConfig: nil, want: false},
		{name: "supported unset", acceleratorSliceConfig: &mcv1.AcceleratorSliceConfig{}, want: false},
		{name: "not supported", acceleratorSliceConfig: &mcv1.AcceleratorSliceConfig{Supported: ptr.To(false)}, want: false},
		{name: "supported", acceleratorSliceConfig: &mcv1.AcceleratorSliceConfig{Supported: ptr.To(true)}, want: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name:                   "test-family",
				AcceleratorSliceConfig: tc.acceleratorSliceConfig,
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject(%q) unexpected error = %v", tc.name, gradedErr.Err)
			}

			if got.IsAcceleratorSliceSupported() != tc.want {
				t.Errorf("ToMachineFamilyObject(%q).IsAcceleratorSliceSupported() = %v, want %v", tc.name, got.IsAcceleratorSliceSupported(), tc.want)
			}
		})
	}
}

func TestToMachineFamilyObject_DWSDisabled(t *testing.T) {
	testCases := []struct {
		name               string
		defaultDWSDisabled *bool
		machineTypes       []mcv1.MachineType
		wantFamilyDisabled bool
		wantNotInDWS       map[string]bool
	}{
		{
			name:               "family disabled by default",
			defaultDWSDisabled: ptr.To(true),
			machineTypes: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{}},
			},
			wantFamilyDisabled: true,
			wantNotInDWS:       map[string]bool{"t1": true, "t2": true},
		},
		{
			name:               "machine type overrides family disabled by default",
			defaultDWSDisabled: ptr.To(true),
			machineTypes: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{DWSDisabled: ptr.To(false)}},
			},
			wantFamilyDisabled: false,
			wantNotInDWS:       map[string]bool{"t1": true, "t2": false},
		},
		{
			name:               "single machine type disabled",
			defaultDWSDisabled: nil,
			machineTypes: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{DWSDisabled: ptr.To(true)}},
			},
			wantFamilyDisabled: false,
			wantNotInDWS:       map[string]bool{"t1": false, "t2": true},
		},
		{
			name:               "every machine type disabled",
			defaultDWSDisabled: ptr.To(false),
			machineTypes: []mcv1.MachineType{
				{Name: "t1", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{DWSDisabled: ptr.To(true)}},
				{Name: "t2", Resources: mcv1.MachineResources{CPUs: 1, Memory: 1024}, Properties: &mcv1.MachineProperties{DWSDisabled: ptr.To(true)}},
			},
			wantFamilyDisabled: true,
			wantNotInDWS:       map[string]bool{"t1": true, "t2": true},
		},
		{
			name:               "family disabled by default without machine types",
			defaultDWSDisabled: ptr.To(true),
			wantFamilyDisabled: true,
		},
		{
			name:               "family enabled by default without machine types",
			defaultDWSDisabled: nil,
			wantFamilyDisabled: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "test-family",
				DefaultProperties: mcv1.MachineProperties{
					DWSDisabled: tc.defaultDWSDisabled,
				},
				MachineTypes: tc.machineTypes,
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject(%q) unexpected error = %v", tc.name, gradedErr.Err)
			}

			if got.IsDwsDisabled() != tc.wantFamilyDisabled {
				t.Errorf("ToMachineFamilyObject(%q).IsDwsDisabled() = %v, want %v", tc.name, got.IsDwsDisabled(), tc.wantFamilyDisabled)
			}
			gotNotInDWS := make(map[string]bool)
			for name, mt := range got.allMachineTypes {
				gotNotInDWS[name] = mt.notInDWS
			}
			if diff := cmp.Diff(tc.wantNotInDWS, gotNotInDWS, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject(%q) notInDWS of machine types mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestToMachineFamilyObject_MachineTypeWeights(t *testing.T) {
	testCases := []struct {
		name    string
		weights *mcv1.MachineTypeWeights
		wantErr bool
		want    *MachinePriceInfo
	}{
		{
			name:    "nil weights",
			weights: nil,
			want:    nil,
		},
		{
			name: "valid weights",
			weights: &mcv1.MachineTypeWeights{
				InstanceWeight:            ptr.To("0.0475"),
				PreemptibleInstanceWeight: ptr.To("0.0100"),
			},
			want: &MachinePriceInfo{
				instancePrice:           ptr.To(0.0475),
				preemtibleInstancePrice: ptr.To(0.0100),
			},
		},
		{
			name: "missing data - both fields nil",
			weights: &mcv1.MachineTypeWeights{
				InstanceWeight:            nil,
				PreemptibleInstanceWeight: nil,
			},
			want: nil,
		},
		{
			name: "missing data - instance weight nil",
			weights: &mcv1.MachineTypeWeights{
				InstanceWeight:            nil,
				PreemptibleInstanceWeight: ptr.To("0.0100"),
			},
			want: &MachinePriceInfo{
				preemtibleInstancePrice: ptr.To(0.0100),
			},
		},
		{
			name: "missing data - preemptible weight nil",
			weights: &mcv1.MachineTypeWeights{
				InstanceWeight:            ptr.To("0.0475"),
				PreemptibleInstanceWeight: nil,
			},
			want: &MachinePriceInfo{
				instancePrice: ptr.To(0.0475),
			},
		},
		{
			name: "invalid InstanceWeight",
			weights: &mcv1.MachineTypeWeights{
				InstanceWeight: ptr.To("INVALID"),
			},
			wantErr: true,
		},
		{
			name: "invalid PreemptibleInstanceWeight",
			weights: &mcv1.MachineTypeWeights{
				PreemptibleInstanceWeight: ptr.To("INVALID"),
			},
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "e2",
				MachineTypes: []mcv1.MachineType{
					{
						Name: "e2-standard-4",
						Resources: mcv1.MachineResources{
							CPUs:   4,
							Memory: 16384,
						},
						Weights: tc.weights,
					},
				},
			}

			got, gradedErr := ToMachineFamilyObject(input, cpSource, false)

			t.Logf("warn: %v", gradedErr.Warning)

			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			mt, ok := got.autoprovisionedMachineTypes["e2-standard-4"]
			if !ok {
				t.Fatalf("Expected e2-standard-4 to be in autoprovisionedMachineTypes")
			}

			if diff := cmp.Diff(tc.want, mt.priceInfo, cmp.AllowUnexported(MachinePriceInfo{})); diff != "" {
				t.Errorf("MachineType.priceInfo mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_CPUPlatforms(t *testing.T) {
	type testCase struct {
		name     string
		input    *mcv1.MachineFamily
		want     MachineFamily
		wantErr  bool
		wantWarn bool
	}

	tests := []testCase{
		{
			name: "Empty CPU platform list returns noPlatformSupported platforms and no error",
			input: &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{},
				},
			},
			want: MachineFamily{
				name:                  "e2",
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "Singleton CPU platform list returns same lower and upper bounds",
			input: &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdTurinPlatform,
					},
				},
			},
			want: MachineFamily{
				name: "e2",
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: AmdTurin,
					upperBound: AmdTurin,
				},
			},
		},
		{
			name: "Valid input with 2 CPU platforms",
			input: &mcv1.MachineFamily{
				Name: "e2",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdGenoaPlatform,
						crdAmdTurinPlatform,
					},
				},
			},
			want: MachineFamily{
				name: "e2",
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: AmdTurin,
					upperBound: AmdGenoa,
				},
			},
		},
		{
			name: "Invalid input: 1 existing and 2 unexistent CPU platforms, warning expected",
			input: &mcv1.MachineFamily{
				Name: "bad-family",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdTurinPlatform,
						{Name: "A"},
						{Name: "B"},
					},
				},
			},
			want: MachineFamily{
				name: "bad-family",
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: AmdTurin,
					upperBound: AmdTurin,
				},
			},
			wantWarn: true,
		},
		{
			name: "Invalid input: 3 unexistent CPU platforms, warning expected",
			input: &mcv1.MachineFamily{
				Name: "bad-family",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						{Name: "A"},
						{Name: "B"},
						{Name: "C"},
					},
				},
			},
			want: MachineFamily{
				name: "bad-family",
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: UnknownPlatform,
					upperBound: UnknownPlatform,
				},
			},
			wantWarn: true,
		},
		{
			name: "Invalid input: 3 CPU platforms that belong to different orders, warning expected",
			input: &mcv1.MachineFamily{
				Name: "multiorder-family",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdTurinPlatform,
						crdAmdGenoaPlatform,
						{Name: IntelSkylake, Vendor: ptr.To(intel), VendorOrder: ptr.To(int64(1))},
					},
				},
			},
			want: MachineFamily{
				name: "multiorder-family",
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: UnknownPlatform,
					upperBound: UnknownPlatform,
				},
			},
			wantWarn: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, gradedErr := ToMachineFamilyObject(tc.input, cpSource, false)

			if (gradedErr.Warning != nil) != tc.wantWarn {
				t.Errorf("ToMachineFamilyObject() warning = %v, wantWarn %v", gradedErr.Warning, tc.wantWarn)
				return
			}
			if (gradedErr.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", gradedErr.Err, tc.wantErr)
				return
			}

			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_MachineTypes(t *testing.T) {
	cpuReqsAmdTurin := CpuPlatformRequirements{lowerBound: AmdTurin, upperBound: AmdTurin}

	type testCase struct {
		name     string
		input    *mcv1.MachineFamily
		want     MachineFamily
		wantErr  bool
		wantWarn bool
	}

	tests := []testCase{
		{
			name: "Machine types extracted without properties",
			input: &mcv1.MachineFamily{
				Name: "e2",
				MachineTypes: []mcv1.MachineType{
					{
						Name: "e2-standard-4",
						Resources: mcv1.MachineResources{
							CPUs:   4,
							Memory: 16,
						},
					},
				},
			},
			want: MachineFamily{
				name: "e2",
				autoprovisionedMachineTypes: map[string]MachineType{
					"e2-standard-4": newTestMachineTypeInfo("e2-standard-4", 4, 16),
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "Machine types with LocalSSDConfig extracted without per-type properties",
			input: &mcv1.MachineFamily{
				Name: "c3d",
				MachineTypes: []mcv1.MachineType{
					{
						Name: "c3d-standard-8",
						Resources: mcv1.MachineResources{
							CPUs:   8,
							Memory: 32,
						},
					},
					{
						Name: "c3d-standard-8-lssd",
						Resources: mcv1.MachineResources{
							CPUs:   8,
							Memory: 32,
							LocalSSDConfig: &mcv1.LocalSSDConfig{
								DefaultCount:    1,
								AvailableCounts: []int64{1},
								DiskSize:        375,
							},
						},
					},
				},
			},
			want: MachineFamily{
				name: "c3d",
				autoprovisionedMachineTypes: map[string]MachineType{
					"c3d-standard-8": newTestMachineTypeInfo("c3d-standard-8", 8, 32),
					"c3d-standard-8-lssd": func() MachineType {
						mt := newTestMachineTypeInfo("c3d-standard-8-lssd", 8, 32).
							withAutomaticEphemeralLocalSsdCount(1)
						mt.ephemeralLocalSsdCfg.diskSize = 375
						return mt
					}(),
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "Machine type with optional local SSD gets only the non-zero count",
			input: &mcv1.MachineFamily{
				Name: "g2",
				MachineTypes: []mcv1.MachineType{
					{
						Name: "g2-standard-8",
						Resources: mcv1.MachineResources{
							CPUs:   8,
							Memory: 32,
							LocalSSDConfig: &mcv1.LocalSSDConfig{
								DefaultCount:    0,
								AvailableCounts: []int64{0, 1},
								DiskSize:        375,
							},
						},
					},
				},
			},
			want: MachineFamily{
				name: "g2",
				autoprovisionedMachineTypes: map[string]MachineType{
					"g2-standard-8": func() MachineType {
						mt := newTestMachineTypeInfo("g2-standard-8", 8, 32).
							withAllowedEphemeralLocalSsdCounts(1)
						mt.ephemeralLocalSsdCfg.diskSize = 375
						return mt
					}(),
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
		{
			name: "Machine types with properties assigned to other types due to NAP disabled",
			input: &mcv1.MachineFamily{
				Name: "c3",
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdGenoaPlatform,
					},
				},
				MachineTypes: []mcv1.MachineType{
					{
						Name:      "c3-standard-4",
						Resources: mcv1.MachineResources{CPUs: 4, Memory: 16},
						Properties: &mcv1.MachineProperties{
							NAPDisabled: ptr.To(true),
							CPUPlatforms: []mcv1.CPUPlatform{
								crdAmdTurinPlatform,
							},
						},
					},
				},
			},
			want: MachineFamily{
				name: "c3",
				otherMachineTypes: map[string]MachineType{
					"c3-standard-4": newTestMachineTypeInfo("c3-standard-4", 4, 16).withCpuPlatformRequirements(cpuReqsAmdTurin),
				},
				supportedCpuPlatforms: CpuPlatformRequirements{
					lowerBound: AmdGenoa,
					upperBound: AmdGenoa,
				},
			},
		},
		{
			name: "Machine type with invalid PersistentDiskTypeConfigs",
			input: &mcv1.MachineFamily{
				Name: "c3",
				MachineTypes: []mcv1.MachineType{
					{
						Name:      "c3-standard-4",
						Resources: mcv1.MachineResources{CPUs: 4, Memory: 16},
						Properties: &mcv1.MachineProperties{
							PersistentDiskTypeConfigs: []mcv1.PersistentDiskTypeConfig{
								{
									Name:             "pd-standard",
									ConfidentialMode: ptr.To("INVALID_MODE"),
								},
							},
						},
					},
				},
			},
			wantErr: true,
		},

		{
			name: "Machine type with empty persistent disk type name",
			input: &mcv1.MachineFamily{
				Name: "c3",
				MachineTypes: []mcv1.MachineType{
					{
						Name:      "c3-standard-4",
						Resources: mcv1.MachineResources{CPUs: 4, Memory: 16},
						Properties: &mcv1.MachineProperties{
							PersistentDiskTypeConfigs: []mcv1.PersistentDiskTypeConfig{
								{
									Name:             "",
									ConfidentialMode: ptr.To("CONFIDENTIAL_ONLY"),
								},
							},
						},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "Machine type with empty persistent disk type confidential mode",
			input: &mcv1.MachineFamily{
				Name: "c3",
				MachineTypes: []mcv1.MachineType{
					{
						Name:      "c3-standard-4",
						Resources: mcv1.MachineResources{CPUs: 4, Memory: 16},
						Properties: &mcv1.MachineProperties{
							PersistentDiskTypeConfigs: []mcv1.PersistentDiskTypeConfig{
								{
									Name:             "pd-standard",
									ConfidentialMode: ptr.To(""),
								},
							},
						},
					},
				},
			},
			want: MachineFamily{
				name: "c3",
				autoprovisionedMachineTypes: map[string]MachineType{
					"c3-standard-4": newTestMachineTypeInfo("c3-standard-4", 4, 16),
				},
				supportedCpuPlatforms: noPlatformSupported,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, warnsAndErrs := ToMachineFamilyObject(tc.input, cpSource, false)

			if (warnsAndErrs.Warning != nil) != tc.wantWarn {
				t.Errorf("ToMachineFamilyObject() warning = %v, wantWarn %v", warnsAndErrs.Warning, tc.wantWarn)
				return
			}
			if (warnsAndErrs.Err != nil) != tc.wantErr {
				t.Errorf("ToMachineFamilyObject() error = %v, wantErr %v", warnsAndErrs.Err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}

			backfillAndPrecomputeIfRequired(&tc.want, got.usagePolicy)
			// Use cmp.AllowUnexported to compare private fields in the structs.
			if diff := cmp.Diff(rawMF(tc.want), rawMF(got), cmp.AllowUnexported(rawMF{}, CpuPlatformRequirements{}, MachineType{}, ephemeralLocalSsdConfig{})); diff != "" {
				t.Errorf("ToMachineFamilyObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineTypeObject(t *testing.T) {
	defaultCpuReqs := CpuPlatformRequirements{lowerBound: AmdTurin, upperBound: AmdTurin}

	testCases := []struct {
		name    string
		input   *mcv1.MachineType
		want    MachineType
		wantErr bool
	}{
		{
			name:  "nil input",
			input: nil,
			want:  MachineType{},
		},
		{
			name: "Machine type with no properties",
			input: &mcv1.MachineType{
				Name: "mt-1",
				Resources: mcv1.MachineResources{
					CPUs:   4,
					Memory: 16,
				},
			},
			want: newTestMachineTypeInfo("mt-1", 4, 16),
		},
		{
			name: "Machine type with no properties and LocalSSDConfig",
			input: &mcv1.MachineType{
				Name: "mt-lssd",
				Resources: mcv1.MachineResources{
					CPUs:   8,
					Memory: 32,
					LocalSSDConfig: &mcv1.LocalSSDConfig{
						DefaultCount:    1,
						AvailableCounts: []int64{1},
						DiskSize:        375,
					},
				},
			},
			want: func() MachineType {
				mt := newTestMachineTypeInfo("mt-lssd", 8, 32).
					withAutomaticEphemeralLocalSsdCount(1)
				mt.ephemeralLocalSsdCfg.diskSize = 375
				return mt
			}(),
		},
		{
			name: "Machine type with all properties",
			input: &mcv1.MachineType{
				Name: "mt-1",
				Resources: mcv1.MachineResources{
					CPUs:   8,
					Memory: 32,
					LocalSSDConfig: &mcv1.LocalSSDConfig{
						DefaultCount:    2,
						AvailableCounts: []int64{1, 2, 4},
						DiskSize:        375,
					},
				},
				Properties: &mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdGenoaPlatform,
					},
					ThreadsPerCore:      ptr.To(int64(1)),
					ExplicitRequestOnly: ptr.To(true),
					NAPDisabled:         ptr.To(true),    // will be neglected
					SystemArchitecture:  ptr.To("arm64"), // will be neglected
					BootDiskConfig: &mcv1.BootDiskConfig{
						DefaultType: "pd-standard",
						Types:       []string{"pd-standard", "pd-ssd"},
					},
					CompactPlacementConfig: &mcv1.CompactPlacementConfig{ // will be neglected
						Supported: true,
						MaxCount:  ptr.To(int64(125)),
					},
				},
			},
			want: func() MachineType {
				mt := newTestMachineTypeInfo("mt-1", 8, 32).
					withCpuPlatformRequirements(NewCpuPlatformRequirements(AmdGenoa, AmdGenoa)).
					withThreadsPerCoreOverride(1).
					withExplicitReqOnly().
					withSupportedDisksOverride([]string{"pd-standard", "pd-ssd"}).
					withDefaultDiskOverride("pd-standard").
					withAllowedEphemeralLocalSsdCounts(1, 2, 4)
				mt.ephemeralLocalSsdCfg.diskSize = 375
				return mt
			}(),
		},
		{
			name: "Machine type with empty BootDiskConfig types and empty LocalSSDConfig AvailableCounts",
			input: &mcv1.MachineType{
				Name: "mt-1",
				Resources: mcv1.MachineResources{
					CPUs:   4,
					Memory: 16,
					LocalSSDConfig: &mcv1.LocalSSDConfig{
						DefaultCount:    2,
						AvailableCounts: nil,
						DiskSize:        375,
					},
				},
				Properties: &mcv1.MachineProperties{
					BootDiskConfig: &mcv1.BootDiskConfig{
						DefaultType: "pd-standard",
						Types:       []string{},
					},
				},
			},
			want: func() MachineType {
				mt := newTestMachineTypeInfo("mt-1", 4, 16).
					withDefaultDiskOverride("pd-standard")
				mt.ephemeralLocalSsdCfg = &ephemeralLocalSsdConfig{
					allowedDiskCounts: nil,
					diskSize:          375,
				}
				return mt
			}(),
		},
		{
			name: "Machine type with the same CPU platforms as the one in the Machine Family DefaultProperties",
			input: &mcv1.MachineType{
				Name: "mt-1",
				Resources: mcv1.MachineResources{
					CPUs:   8,
					Memory: 32,
				},
				Properties: &mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						crdAmdTurinPlatform,
					},
				},
			},
			want: newTestMachineTypeInfo("mt-1", 8, 32),
		},
		{
			name: "Machine type with ExplicitRequestOnly enabled",
			input: &mcv1.MachineType{
				Name: "mt-1",
				Resources: mcv1.MachineResources{
					CPUs:   4,
					Memory: 16,
				},
				Properties: &mcv1.MachineProperties{
					ExplicitRequestOnly: ptr.To(true),
				},
			},
			want: newTestMachineTypeInfo("mt-1", 4, 16).withExplicitReqOnly(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ToMachineTypeObject(nil, tc.input, cpSource, defaultCpuReqs, false)
			if (err != nil) != tc.wantErr {
				t.Errorf("ToMachineTypeObject() error = %v, wantErr %v", err, tc.wantErr)
				return
			}
			if diff := cmp.Diff(tc.want, got, cmp.AllowUnexported(CpuPlatformRequirements{}, MachineType{}, ephemeralLocalSsdConfig{})); diff != "" {
				t.Errorf("ToMachineTypeObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineTypeObject_ConfidentialNodeConfigs(t *testing.T) {
	mf := &mcv1.MachineFamily{Name: "n2d"}
	defaultCpuReqs := CpuPlatformRequirements{lowerBound: AmdTurin, upperBound: AmdTurin}

	testCases := []struct {
		name            string
		enableCvmSot    bool
		familyCvmEnable bool // whether the parent family mock has supportConfidentialNodes = true
		input           *mcv1.MachineType
		wantSupport     map[string]bool
		wantIsSupported bool // expected value of got.IsConfidentialNodesSupported()
	}{
		{
			name:            "dynamic config explicitly disables cvm",
			enableCvmSot:    true,
			familyCvmEnable: true, // parent family supports CVM
			input: &mcv1.MachineType{
				Name:      "n2d-standard-2",
				Resources: mcv1.MachineResources{CPUs: 2, Memory: 8192},
				Properties: &mcv1.MachineProperties{
					SupportsConfidentialNodes: ptr.To(true), // legacy true
					ConfidentialNodeConfig: &mcv1.ConfidentialNodeConfig{
						Supported: ptr.To(false), // dynamic explicitly false
					},
				},
			},
			wantSupport:     nil,
			wantIsSupported: false, // must be false because type explicitly disabled CVM!
		},
		{
			name:            "dynamic config overrides to true with types",
			enableCvmSot:    true,
			familyCvmEnable: false,
			input: &mcv1.MachineType{
				Name:      "n2d-standard-2",
				Resources: mcv1.MachineResources{CPUs: 2, Memory: 8192},
				Properties: &mcv1.MachineProperties{
					ConfidentialNodeConfig: &mcv1.ConfidentialNodeConfig{
						Supported: ptr.To(true),
						Types: []mcv1.ConfidentialNodeType{
							{Type: "SEV"},
						},
					},
				},
			},
			wantSupport:     map[string]bool{"SEV": true},
			wantIsSupported: true,
		},
		{
			name:            "fallback to hardcoded list when crd is empty",
			enableCvmSot:    false,
			familyCvmEnable: true,
			input: &mcv1.MachineType{
				Name:      "n2d-standard-2",
				Resources: mcv1.MachineResources{CPUs: 2, Memory: 8192},
				Properties: &mcv1.MachineProperties{
					SupportsConfidentialNodes: ptr.To(true),
				},
			},
			wantSupport:     nil,
			wantIsSupported: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ToMachineTypeObject(mf, tc.input, cpSource, defaultCpuReqs, tc.enableCvmSot)
			if err != nil {
				t.Fatalf("ToMachineTypeObject() unexpected error = %v", err)
			}

			parentFamily := MachineFamily{
				name:                     "n2d",
				supportConfidentialNodes: tc.familyCvmEnable,
			}
			got.family = &parentFamily

			var gotSupport map[string]bool
			if got.confidentialNodeCfg != nil {
				gotSupport = got.confidentialNodeCfg.supportConfidentialNodeTypes
			}
			if diff := cmp.Diff(tc.wantSupport, gotSupport); diff != "" {
				t.Errorf("confidentialNodeCfg.supportConfidentialNodeTypes mismatch (-want +got):\n%s", diff)
			}

			if got.IsConfidentialNodesSupported() != tc.wantIsSupported {
				t.Errorf("got.IsConfidentialNodesSupported() = %t, want %t", got.IsConfidentialNodesSupported(), tc.wantIsSupported)
			}
		})
	}
}

func TestToCpuPlatformInfoObject(t *testing.T) {
	testCases := []struct {
		name    string
		input   mcv1.CPUPlatform
		want    cpuPlatformInfo
		wantErr bool
	}{
		{
			name: "valid CPU Platform with aliases",
			input: mcv1.CPUPlatform{
				Name:        "Intel Ice Lake",
				Aliases:     []string{"icelake", "intel-icelake"},
				Vendor:      ptr.To("Intel"),
				VendorOrder: ptr.To(int64(6)),
			},
			want: cpuPlatformInfo{
				name:    "Intel Ice Lake",
				aliases: []CpuPlatform{"icelake", "intel-icelake"},
				vendor:  "Intel",
				order:   6,
			},
			wantErr: false,
		},
		{
			name: "CPU Platform with missing vendor info",
			input: mcv1.CPUPlatform{
				Name: "AMD Rome",
			},
			want: cpuPlatformInfo{
				name:    "AMD Rome",
				aliases: nil,
				vendor:  "",
				order:   0,
			},
			wantErr: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ToCpuPlatformInfoObject(tc.input)
			if (err != nil) != tc.wantErr {
				t.Errorf("ToCpuPlatformInfoObject() unexpected error = %v, wantErr = %v", err, tc.wantErr)
				return
			}
			if tc.wantErr {
				return
			}
			if diff := cmp.Diff(tc.want, got, cmp.AllowUnexported(cpuPlatformInfo{})); diff != "" {
				t.Errorf("ToCpuPlatformInfoObject() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCollectCPUPlatforms(t *testing.T) {
	testCases := []struct {
		name  string
		input *mcv1.MachineFamily
		want  map[string]mcv1.CPUPlatform
	}{
		{
			name:  "nil input",
			input: nil,
			want:  nil,
		},
		{
			name:  "empty machine family",
			input: &mcv1.MachineFamily{},
			want:  map[string]mcv1.CPUPlatform{},
		},
		{
			name: "only default properties CPU platforms",
			input: &mcv1.MachineFamily{
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						{Name: "Intel Ice Lake"},
						{Name: "Intel Sapphire Rapids"},
					},
				},
			},
			want: map[string]mcv1.CPUPlatform{
				"Intel Ice Lake":        {Name: "Intel Ice Lake"},
				"Intel Sapphire Rapids": {Name: "Intel Sapphire Rapids"},
			},
		},
		{
			name: "default and machine type CPU platforms",
			input: &mcv1.MachineFamily{
				DefaultProperties: mcv1.MachineProperties{
					CPUPlatforms: []mcv1.CPUPlatform{
						{Name: "Intel Ice Lake"},
					},
				},
				MachineTypes: []mcv1.MachineType{
					{
						Name: "n2-standard-4",
						Properties: &mcv1.MachineProperties{
							CPUPlatforms: []mcv1.CPUPlatform{
								{Name: "Intel Cascade Lake"},
							},
						},
					},
					{
						Name: "n2-standard-8",
						Properties: &mcv1.MachineProperties{
							CPUPlatforms: []mcv1.CPUPlatform{
								{Name: "Intel Ice Lake"}, // duplicate
							},
						},
					},
					{
						Name:       "n2-standard-16",
						Properties: nil,
					},
				},
			},
			want: map[string]mcv1.CPUPlatform{
				"Intel Ice Lake":     {Name: "Intel Ice Lake"},
				"Intel Cascade Lake": {Name: "Intel Cascade Lake"},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := CollectCPUPlatforms(tc.input)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("CollectCPUPlatforms() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestToMachineFamilyObject_ConfidentialVMConfigs(t *testing.T) {
	testCases := []struct {
		name                  string
		enableCvmSot          bool
		familyConfigs         *mcv1.ConfidentialNodeConfig
		typeConfigs           *mcv1.ConfidentialNodeConfig
		expectedFamilySupport map[string]bool
		expectedTypeSupport   map[string]bool
	}{
		{
			name:         "family level configs (AMD)",
			enableCvmSot: true,
			familyConfigs: &mcv1.ConfidentialNodeConfig{
				Supported: ptr.To(true),
				Types: []mcv1.ConfidentialNodeType{
					{Type: "SEV"},
					{Type: "SEV_SNP"},
				},
			},
			expectedFamilySupport: map[string]bool{"SEV": true, "SEV_SNP": true},
			expectedTypeSupport:   nil,
		},
		{
			name:         "type level overrides (AMD)",
			enableCvmSot: true,
			familyConfigs: &mcv1.ConfidentialNodeConfig{
				Supported: ptr.To(true),
				Types: []mcv1.ConfidentialNodeType{
					{Type: "SEV"},
				},
			},
			typeConfigs: &mcv1.ConfidentialNodeConfig{
				Supported: ptr.To(true),
				Types: []mcv1.ConfidentialNodeType{
					{Type: "SEV_SNP"},
				},
			},
			expectedFamilySupport: map[string]bool{"SEV": true},
			expectedTypeSupport:   map[string]bool{"SEV_SNP": true},
		},
		{
			name:                  "fallback to hardcoded list when crd is empty but sot is disabled",
			enableCvmSot:          false,
			familyConfigs:         nil,
			typeConfigs:           nil,
			expectedFamilySupport: map[string]bool{"SEV": true, "SEV_SNP": true},
			expectedTypeSupport:   nil,
		},
		{
			name:                  "fallback to hardcoded list when crd is empty and sot is enabled",
			enableCvmSot:          true,
			familyConfigs:         nil,
			typeConfigs:           nil,
			expectedFamilySupport: map[string]bool{"SEV": true, "SEV_SNP": true},
			expectedTypeSupport:   nil,
		},
		{
			name:         "dynamic config explicitly unsupported overrides legacy field",
			enableCvmSot: true,
			familyConfigs: &mcv1.ConfidentialNodeConfig{
				Supported: ptr.To(false),
			},
			expectedFamilySupport: nil,
			expectedTypeSupport:   nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			input := &mcv1.MachineFamily{
				Name: "n2d",
				DefaultProperties: mcv1.MachineProperties{
					SupportsConfidentialNodes: ptr.To(true),
					ConfidentialNodeConfig:    tc.familyConfigs,
				},
				MachineTypes: []mcv1.MachineType{
					{
						Name: "n2d-standard-2",
						Resources: mcv1.MachineResources{
							CPUs:   2,
							Memory: 8192,
						},
						Properties: &mcv1.MachineProperties{
							SupportsConfidentialNodes: ptr.To(true),
							ConfidentialNodeConfig:    tc.typeConfigs,
						},
					},
				},
			}

			got, gradedErr := ToMachineFamilyObject(input, newCpuPlatformsSource(), tc.enableCvmSot)
			if gradedErr.Err != nil {
				t.Fatalf("ToMachineFamilyObject() unexpected error = %v", gradedErr.Err)
			}

			if diff := cmp.Diff(tc.expectedFamilySupport, got.supportConfidentialNodeTypes); diff != "" {
				t.Errorf("MachineFamily.supportConfidentialNodeTypes mismatch (-want +got):\n%s", diff)
			}

			mt, ok := got.autoprovisionedMachineTypes["n2d-standard-2"]
			if !ok {
				t.Fatalf("Expected n2d-standard-2 to be in autoprovisionedMachineTypes")
			}

			var typeSupport map[string]bool
			if mt.confidentialNodeCfg != nil {
				typeSupport = mt.confidentialNodeCfg.supportConfidentialNodeTypes
			}
			if diff := cmp.Diff(tc.expectedTypeSupport, typeSupport); diff != "" {
				t.Errorf("MachineType.supportConfidentialNodeTypes mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestExtractBootDiskTypesOrNil(t *testing.T) {
	testCases := []struct {
		name  string
		input *mcv1.BootDiskConfig
		want  *[]string
	}{
		{
			name:  "nil input",
			input: nil,
			want:  nil,
		},
		{
			name: "empty types",
			input: &mcv1.BootDiskConfig{
				DefaultType: "pd-standard",
				Types:       []string{},
			},
			want: nil,
		},
		{
			name: "valid types",
			input: &mcv1.BootDiskConfig{
				DefaultType: "pd-standard",
				Types:       []string{"pd-standard", "pd-ssd", "pd-balanced"},
			},
			want: &[]string{"pd-standard", "pd-ssd", "pd-balanced"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractBootDiskTypesOrNil(tc.input)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("extractBootDiskTypesOrNil() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestExtractSsdConfig(t *testing.T) {
	testCases := []struct {
		name  string
		input *mcv1.LocalSSDConfig
		want  *ephemeralLocalSsdConfig
	}{
		{
			name:  "nil input",
			input: nil,
			want:  nil,
		},
		{
			name:  "zero default with allowed counts is not fixed",
			input: &mcv1.LocalSSDConfig{DefaultCount: 0, AvailableCounts: []int64{1, 2, 4}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{allowedDiskCounts: map[int]bool{1: true, 2: true, 4: true}, diskSize: 375},
		},
		{
			name:  "single allowed count equal to default is fixed",
			input: &mcv1.LocalSSDConfig{DefaultCount: 2, AvailableCounts: []int64{2}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{automaticDiskCount: ptr.To[int64](2), allowedDiskCounts: map[int]bool{2: true}, diskSize: 375},
		},
		{
			name:  "default with multiple allowed counts is not fixed",
			input: &mcv1.LocalSSDConfig{DefaultCount: 2, AvailableCounts: []int64{1, 2, 4}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{allowedDiskCounts: map[int]bool{1: true, 2: true, 4: true}, diskSize: 375},
		},
		{
			name:  "default with no allowed counts is not fixed",
			input: &mcv1.LocalSSDConfig{DefaultCount: 2, AvailableCounts: nil, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{diskSize: 375},
		},
		{
			name:  "zero count is skipped",
			input: &mcv1.LocalSSDConfig{DefaultCount: 0, AvailableCounts: []int64{0, 2}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{allowedDiskCounts: map[int]bool{2: true}, diskSize: 375},
		},
		{
			name:  "only zero count leaves no allowed counts",
			input: &mcv1.LocalSSDConfig{DefaultCount: 0, AvailableCounts: []int64{0}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{diskSize: 375},
		},
		{
			name:  "default with zero and one more allowed count is not fixed",
			input: &mcv1.LocalSSDConfig{DefaultCount: 2, AvailableCounts: []int64{0, 2}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{allowedDiskCounts: map[int]bool{2: true}, diskSize: 375},
		},
		{
			// A negative count is not a valid value. This case only pins that
			// nothing other than 0 is filtered.
			name:  "values other than zero are not filtered",
			input: &mcv1.LocalSSDConfig{DefaultCount: 0, AvailableCounts: []int64{-1, 2}, DiskSize: 375},
			want:  &ephemeralLocalSsdConfig{allowedDiskCounts: map[int]bool{-1: true, 2: true}, diskSize: 375},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractSsdConfig(tc.input)
			if diff := cmp.Diff(tc.want, got, cmp.AllowUnexported(ephemeralLocalSsdConfig{})); diff != "" {
				t.Errorf("extractSsdConfig() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
