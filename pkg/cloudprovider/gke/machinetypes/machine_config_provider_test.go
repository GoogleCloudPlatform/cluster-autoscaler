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
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments/fake"
	"k8s.io/utils/ptr"
)

func TestLocalSSDDiskSizes(t *testing.T) {
	cache := newMixedMachineConfigurationCache()

	// Override the disk size for a machine family that doesn't have
	// a hard-coded override to validate the new path.
	a3 := cache.machineFamilies()["a3"].Clone()
	for mtName, mt := range a3.autoprovisionedMachineTypes {
		if mt.ephemeralLocalSsdCfg != nil {
			mt.ephemeralLocalSsdCfg.diskSize = 1000
			a3.autoprovisionedMachineTypes[mtName] = mt
		}
	}

	cache.update(map[string]MachineFamily{
		"a3": a3,
	})

	mcp := &MachineConfigProvider{
		cache: cache,
	}

	for tn, tc := range map[string]struct {
		machineType  string
		wantDiskSize uint64
	}{
		"unset value": {
			machineType: "n1-standard-1",
		},
		"hard-coded override": {
			machineType:  "z3",
			wantDiskSize: 3000,
		},
		"machine type object override (MachineConfig CRD path)": {
			machineType:  "a3-ultragpu-8g",
			wantDiskSize: 1000,
		},
		"z3-highmem-192-metal disk size override": {
			machineType:  "z3-highmem-192-metal",
			wantDiskSize: 6000,
		},
		"z3-highmem-192-highlssd-metal disk size override": {
			machineType:  "z3-highmem-192-highlssd-metal",
			wantDiskSize: 6000,
		},
	} {
		t.Run(tn, func(t *testing.T) {
			got := mcp.LocalSSDDiskSizes()[tc.machineType]
			assert.Equalf(t, tc.wantDiskSize, got, "Unexpected disk size for %s, got: %v, want: %v", tc.machineType, got, tc.wantDiskSize)
		})
	}
}

func TestNumNodesFromTopology_doesntThrowForTPUMachines(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)
	for _, mf := range mcp.AllMachineFamilies() {
		if !mf.IsTpuSupported() {
			continue
		}
		// Verify all machines have corresponding `fixedTPUCount` entry
		for _, mt := range mf.AllMachineTypes(NoConstraints) {
			_, err := mcp.NumNodesFromTopology(mt.Name, "100x100x100")
			assert.NoError(t, err)
		}
	}
}

func TestNumNodesFromTopology_throwsForAnyNonGPUNonTPUMachine(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)
	for _, mf := range mcp.AllMachineFamilies() {
		if mf.IsTpuSupported() || mf.SupportedGpuTypes() != nil {
			continue
		}
		// Should throw for any machines with neither TPU nor GPU
		for _, mt := range mf.AllMachineTypes(NoConstraints) {
			_, err := mcp.NumNodesFromTopology(mt.Name, "100x100x100")
			assert.Error(t, err)
		}
	}
}

func TestNumNodesFromTopology(t *testing.T) {
	tpu4chipMachine := "ct4p-hightpu-4t"
	tpu8chipMachine := "ct5lp-hightpu-8t"
	for tn, tc := range map[string]struct {
		machineType  string
		topology     string
		wantNumNodes int64
		wantErr      bool
	}{
		"empty topology": {
			machineType: tpu4chipMachine,
			topology:    "",
			wantErr:     true,
		},
		"malformed topology 'NxxNxN'": {
			machineType: tpu4chipMachine,
			topology:    "2xx2x1",
			wantErr:     true,
		},
		"malformed topology 'xNxN'": {
			machineType: tpu4chipMachine,
			topology:    "x2x1",
			wantErr:     true,
		},
		"malformed topology 'NxNxNx'": {
			machineType: tpu4chipMachine,
			topology:    "2x2x1x",
			wantErr:     true,
		},
		"malformed topology 'xxx'": {
			machineType: tpu4chipMachine,
			topology:    "xxx",
			wantErr:     true,
		},
		"zero dimension in topology '2x0'": {
			machineType: tpu4chipMachine,
			topology:    "2x0",
			wantErr:     true,
		},
		"negative dimensions in topology '-2x-2'": {
			machineType: tpu4chipMachine,
			topology:    "-2x-2",
			wantErr:     true,
		},
		"Valid 2d topology '2x4'": {
			machineType:  tpu4chipMachine,
			topology:     "2x4",
			wantNumNodes: 2,
			wantErr:      false,
		},
		"Valid 2d topology '4x4'": {
			machineType:  tpu4chipMachine,
			topology:     "4x4",
			wantNumNodes: 4,
			wantErr:      false,
		},
		"Valid 3d topology '2x2x1'": {
			machineType:  tpu4chipMachine,
			topology:     "2x2x1",
			wantNumNodes: 1,
		},
		"Valid 3d topology '2x2x2'": {
			machineType:  tpu4chipMachine,
			topology:     "2x2x2",
			wantNumNodes: 2,
			wantErr:      false,
		},
		"Valid 3d topology '8x8x16'": {
			machineType:  tpu4chipMachine,
			topology:     "8x8x16",
			wantNumNodes: 256,
			wantErr:      false,
		},
		"Number of chips is not divisible by 'chips per node'": {
			machineType: tpu4chipMachine,
			topology:    "2x3x5",
			wantErr:     true,
		},
		"Number of chips larger than topology": {
			machineType: tpu8chipMachine,
			topology:    "2x2",
			wantErr:     true,
		},
		"tpu8i smallest slice '4x1x1' (one board, 2 chips per node)": {
			machineType:  "tpu8i-standard-2t-metal",
			topology:     "4x1x1",
			wantNumNodes: 2,
		},
		"tpu8i one group '4x8x1'": {
			machineType:  "tpu8i-standard-2t-metal",
			topology:     "4x8x1",
			wantNumNodes: 16,
		},
		"tpu8i max slice '4x8x32'": {
			machineType:  "tpu8i-standard-2t-metal",
			topology:     "4x8x32",
			wantNumNodes: 512,
		},
		"gpu_not_found_for_cpu_machine_type": {
			machineType: "n1-standard-1",
			topology:    "1x1",
			wantErr:     true,
		},
		"topology_error_a2_doesnt_support_topology": {
			machineType: "a2-highgpu-1g",
			topology:    "invalid",
			wantErr:     true,
		},
		"valid_1gpu_1x1": {
			machineType:  "a2-highgpu-1g",
			topology:     "1x1",
			wantNumNodes: 1,
		},
		"valid_2gpu_1x2": {
			machineType:  "a2-highgpu-2g",
			topology:     "1x2",
			wantNumNodes: 1,
		},
		"valid_2gpu_1x4": {
			machineType:  "a2-highgpu-2g",
			topology:     "1x4",
			wantNumNodes: 2,
		},
		"indivisible": {
			machineType: "a2-highgpu-2g",
			topology:    "1x1",
			wantErr:     true,
		},
		"valid_2gpu_2x36": {
			machineType:  "a2-highgpu-2g",
			topology:     "2x36",
			wantNumNodes: 36,
		},
		"valid_4gpu_2x36": {
			machineType:  "a2-highgpu-4g",
			topology:     "2x36",
			wantNumNodes: 18,
		},
		"a5x_single_host_1x4": {
			machineType:  "a5x-highgpu-4g-metal",
			topology:     "1x4",
			wantNumNodes: 1,
		},
		"a5x_nvl72_subblock_1x72": {
			machineType:  "a5x-highgpu-4g-metal",
			topology:     "1x72",
			wantNumNodes: 18,
		},
		"non_tpu_non_gpu_machine_throws": {
			machineType: "e2-standard-1",
			topology:    "2x36",
			wantErr:     true,
		},
	} {
		t.Run(tn, func(t *testing.T) {
			mcp := NewMachineConfigProvider(nil)
			nodeCount, err := mcp.NumNodesFromTopology(tc.machineType, tc.topology)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantNumNodes, nodeCount)
			}
		})
	}
}

func TestMachineConfigProvider_ToMachineType_FamilyBackfill(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)

	for _, tc := range []struct {
		machineTypeName string
		wantFamilyName  string
		wantCvmSupport  bool
	}{
		{
			machineTypeName: "n2d-standard-2",
			wantFamilyName:  "n2d",
			wantCvmSupport:  true,
		},
		{
			machineTypeName: "c3-standard-4",
			wantFamilyName:  "c3",
			wantCvmSupport:  true,
		},
		{
			machineTypeName: "e2-standard-2",
			wantFamilyName:  "e2",
			wantCvmSupport:  false,
		},
	} {
		t.Run(tc.machineTypeName, func(t *testing.T) {
			mt, err := mcp.ToMachineType(tc.machineTypeName)
			assert.NoError(t, err)
			assert.NotNil(t, mt)

			// Verify the parent family pointer is backfilled correctly.
			assert.NotNil(t, mt.family, "mt.family should be backfilled and non-nil")
			assert.Equal(t, tc.wantFamilyName, mt.family.Name())

			// Verify IsConfidentialNodesSupported executes safely without any nil panics.
			assert.Equal(t, tc.wantCvmSupport, mt.IsConfidentialNodesSupported())
		})
	}
}

func TestMachineConfigProvider_Refresh_ToggleDynamicConfig(t *testing.T) {
	testCases := []struct {
		name                            string
		initialSimshipAutomationEnabled bool
		simshipExperimentEnabled        bool
		wantRefreshResult               bool
		wantSimshipAutomationEnabled    bool
	}{
		{
			name:                            "Set manager, flag false -> should remain disabled",
			initialSimshipAutomationEnabled: false,
			simshipExperimentEnabled:        false,
			wantRefreshResult:               false,
			wantSimshipAutomationEnabled:    false,
		},
		{
			name:                            "Flag changes to true -> Refresh should enable it and return true",
			initialSimshipAutomationEnabled: false,
			simshipExperimentEnabled:        true,
			wantRefreshResult:               true,
			wantSimshipAutomationEnabled:    true,
		},
		{
			name:                            "Flag remains true -> Refresh should return false (no change)",
			initialSimshipAutomationEnabled: true,
			simshipExperimentEnabled:        true,
			wantRefreshResult:               false,
			wantSimshipAutomationEnabled:    true,
		},
		{
			name:                            "Flag changes to false -> Refresh should disable it and return true",
			initialSimshipAutomationEnabled: true,
			simshipExperimentEnabled:        false,
			wantRefreshResult:               true,
			wantSimshipAutomationEnabled:    false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			source := &Source{
				mfCache: make(map[string]MachineFamily),
			}
			stringFlags := make(map[string]string)
			if tc.simshipExperimentEnabled {
				stringFlags[experiments.SimshipAutomationApplyCRDMinCAVersionFlag] = "0.0.0"
			} else {
				stringFlags[experiments.SimshipAutomationApplyCRDMinCAVersionFlag] = "9.9.9"
			}
			fakeEvaluator := fake.NewEvaluator(nil, stringFlags)
			v, _ := version.FromString("1.26.0")
			fm := experiments.NewManager(v, fakeEvaluator)
			mcp := &MachineConfigProvider{
				source:                            source,
				cache:                             newMixedMachineConfigurationCache(),
				experimentsManager:                fm,
				simshipAutomationCurrentlyEnabled: tc.initialSimshipAutomationEnabled,
			}

			assert.Equal(t, tc.wantRefreshResult, mcp.Refresh())
			assert.Equal(t, tc.wantSimshipAutomationEnabled, mcp.simshipAutomationCurrentlyEnabled)
		})
	}
}

func TestMachineConfigProvider_Refresh(t *testing.T) {
	s := &Source{
		mfCache:     make(map[string]MachineFamily),
		updateCount: 0,
	}
	stringFlags := make(map[string]string)
	stringFlags[experiments.SimshipAutomationApplyCRDMinCAVersionFlag] = "0.0.0"
	fakeEvaluator := fake.NewEvaluator(nil, stringFlags)
	v, _ := version.FromString("1.26.0")
	fm := experiments.NewManager(v, fakeEvaluator)

	mcp := &MachineConfigProvider{
		source:                            s,
		cache:                             newMixedMachineConfigurationCache(),
		experimentsManager:                fm,
		simshipAutomationCurrentlyEnabled: true,
	}

	familyA := NewTestMachineFamily("familyA", nil, UnknownPlatform, UnknownPlatform, nil, nil)
	s.updateCache(familyA, "v1")

	// Refresh 1: Initial cache population should return true
	assert.True(t, mcp.Refresh(), "Refresh after initial cache population should return true")

	// Refresh 2: Refresh without changes should return false
	assert.False(t, mcp.Refresh(), "Refresh without cache mutations should return false")

	// Refresh 3: Refresh after identical update should return false
	s.updateCache(familyA, "v1")
	assert.False(t, mcp.Refresh(), "Refresh after identical informer resync should return false")

	// Refresh 4: Refresh after actual mutation should return true
	mutatedFamilyA := NewTestMachineFamily("familyA", nil, UnknownPlatform, UnknownPlatform, nil, []string{"pd-ssd"})
	s.updateCache(mutatedFamilyA, "v2")
	assert.True(t, mcp.Refresh(), "Refresh after structural mutation should return true")

	// Refresh 5: Refresh after removing non-existent family should return false
	s.removeFromCache("familyB", "v1")
	assert.False(t, mcp.Refresh(), "Refresh after non-existent family removal should return false")

	// Refresh 6: Refresh after removing existing family should return true
	s.removeFromCache("familyA", "v2")
	assert.True(t, mcp.Refresh(), "Refresh after existing family removal should return true")

}

func TestResizableFamilyNames(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)
	names := mcp.ResizableFamilyNames()

	// Verify all resizable families are included.
	assert.Contains(t, names, "ek")
	assert.Contains(t, names, "e4a")
	assert.Contains(t, names, "e4")

	// Verify non-resizable machine families are not included.
	assert.NotContains(t, names, "e2")
	assert.NotContains(t, names, "n1")
	assert.NotContains(t, names, "n2")
	assert.NotContains(t, names, "c2")
}

func TestIsResizableMachineType(t *testing.T) {
	testCases := []struct {
		desc        string
		machineType string
		wantResult  bool
		wantErr     bool
	}{
		{
			desc:        "EK standard 32 is resizable",
			machineType: "ek-standard-32",
			wantResult:  true,
		},
		{
			desc:        "E4A standard 8 is resizable",
			machineType: "e4a-standard-8",
			wantResult:  true,
		},
		{
			desc:        "E4 standard 16 is resizable",
			machineType: "e4-standard-16",
			wantResult:  true,
		},
		{
			desc:        "E4 non-standard highmem-16 is not resizable",
			machineType: "e4-highmem-16",
			wantResult:  false,
		},
		{
			desc:        "E4 non-standard medium is not resizable",
			machineType: "e4-medium",
			wantResult:  false,
		},
		{
			desc:        "Unknown machine type in resizable family is not resizable",
			machineType: "e4-standard-xx",
			wantResult:  false,
		},
		{
			desc:        "E2 standard 32 is not resizable",
			machineType: "e2-standard-32",
			wantResult:  false,
		},
		{
			desc:        "N1 standard 1 is not resizable",
			machineType: "n1-standard-1",
			wantResult:  false,
		},
		{
			desc:        "Invalid machine type returns error",
			machineType: "invalid-machine-type",
			wantErr:     true,
		},
	}
	mcp := NewMachineConfigProvider(nil)
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			result, err := mcp.IsResizableMachineType(tc.machineType)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantResult, result)
			}
		})
	}
}

func TestIsResizableMachineType_NonResizableShapeInResizableFamily(t *testing.T) {
	cache := newMixedMachineConfigurationCache()
	ek := cache.machineFamilies()["ek"].Clone()
	ek.otherMachineTypes = onboardMachineType(NewMachineTypeInfo("ek-nonresizable-2", 2, 4))
	ek.precomputeAllMachineTypes()
	cache.update(map[string]MachineFamily{"ek": ek})
	mcp := &MachineConfigProvider{cache: cache}

	machineType, err := mcp.ToMachineType("ek-nonresizable-2")
	assert.NoError(t, err)
	assert.Equal(t, "ek-nonresizable-2", machineType.Name)

	resizableResult, err := mcp.IsResizableMachineType("ek-standard-32")
	assert.NoError(t, err)
	assert.True(t, resizableResult)

	nonResizableResult, err := mcp.IsResizableMachineType("ek-nonresizable-2")
	assert.NoError(t, err)
	assert.False(t, nonResizableResult)
}

func TestMachineConfigProvider_MachineFamiliesForTPUType_HardcodedFamilies(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)
	tests := []struct {
		name    string
		tpuType string
		want    []string
	}{
		{name: labels.TpuV3DeviceValue, tpuType: labels.TpuV3DeviceValue, want: []string{"ct3"}},
		{name: labels.TpuV3SliceValue, tpuType: labels.TpuV3SliceValue, want: []string{"ct3p"}},
		{name: labels.TpuV4LiteDeviceValue, tpuType: labels.TpuV4LiteDeviceValue, want: []string{"ct4l"}},
		{name: labels.TpuV4PodsliceValue, tpuType: labels.TpuV4PodsliceValue, want: []string{"ct4p"}},
		{name: labels.TpuV5LiteDeviceValue, tpuType: labels.TpuV5LiteDeviceValue, want: []string{"ct5l"}},
		{name: labels.TpuV5LitePodsliceValue, tpuType: labels.TpuV5LitePodsliceValue, want: []string{"ct5lp"}},
		{name: labels.TpuV5PSliceValue, tpuType: labels.TpuV5PSliceValue, want: []string{"ct5p"}},
		{name: labels.TpuV6ESliceValue, tpuType: labels.TpuV6ESliceValue, want: []string{"ct6e"}},
		{name: labels.Tpu7xValue, tpuType: labels.Tpu7xValue, want: []string{"tpu7x"}},
		{name: labels.Tpu7Value, tpuType: labels.Tpu7Value, want: []string{"tpu7"}},
		{name: labels.Tpu8iValue, tpuType: labels.Tpu8iValue, want: []string{"tpu8i"}},
		{name: "empty", tpuType: "", want: nil},
		{name: "unknown", tpuType: "unknown-tpu", want: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := familyNames(mcp.MachineFamiliesForTPUType(tc.tpuType))

			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("MachineFamiliesForTPUType(%q) names diff (-want +got):\n%s", tc.tpuType, diff)
			}
		})
	}
}

func TestMachineConfigProvider_GetAllSupportedTpuTypes_HardcodedFamilies(t *testing.T) {
	mcp := NewMachineConfigProvider(nil)
	want := []string{
		labels.TpuV3DeviceValue,
		labels.TpuV3SliceValue,
		labels.TpuV4LiteDeviceValue,
		labels.TpuV4PodsliceValue,
		labels.TpuV5LiteDeviceValue,
		labels.TpuV5LitePodsliceValue,
		labels.TpuV5PSliceValue,
		labels.TpuV6ESliceValue,
		labels.Tpu7Value,
		labels.Tpu7xValue,
		labels.Tpu8iValue,
	}

	got := mcp.GetAllSupportedTpuTypes()

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("GetAllSupportedTpuTypes() diff (-want +got):\n%s", diff)
	}
}

func TestMachineConfigProvider_TPUMethods_DynamicFamily(t *testing.T) {
	// tpu9x is not hard-coded in CA, so it can only be served from the MachineConfig CRD.
	crd := &mcv1.MachineFamily{
		Name:         "tpu9x",
		Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu")}},
		MachineTypes: []mcv1.MachineType{
			{
				Name: "tpu9x-standard-1t",
				Resources: mcv1.MachineResources{
					CPUs:        56,
					Memory:      253952,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 1, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("1x1x1")}},
				},
			},
			{
				Name: "tpu9x-standard-4t",
				Resources: mcv1.MachineResources{
					CPUs:        224,
					Memory:      1015808,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 4, TpuConfig: &mcv1.TpuConfig{SingleHostTopology: ptr.To("2x2x1")}},
				},
			},
			{
				Name: "tpu9x-ultranet-4t",
				Resources: mcv1.MachineResources{
					CPUs:        224,
					Memory:      1015808,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 4},
				},
			},
		},
	}
	mcp, err := NewTestMachineConfigProvider(crd)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q) unexpected error = %v", crd.Name, err)
	}
	if got := mcp.IsTpuSupported("tpu9x"); !got {
		t.Errorf("IsTpuSupported(%q) = %v, want true", "tpu9x", got)
	}
	if got := mcp.IsTpuNapSupported("tpu9x"); !got {
		t.Errorf("IsTpuNapSupported(%q) = %v, want true", "tpu9x", got)
	}
	gotAllSupported := mcp.GetAllSupportedTpuTypes()
	if !slices.IsSorted(gotAllSupported) {
		t.Errorf("GetAllSupportedTpuTypes() = %v, want sorted", gotAllSupported)
	}
	for _, wantTPU := range []string{labels.TpuV5LitePodsliceValue, "tpu9x"} {
		if !slices.Contains(gotAllSupported, wantTPU) {
			t.Errorf("GetAllSupportedTpuTypes() = %v, want %q present", gotAllSupported, wantTPU)
		}
	}
	if diff := cmp.Diff([]string{"tpu9x"}, familyNames(mcp.MachineFamiliesForTPUType("tpu9x"))); diff != "" {
		t.Errorf("MachineFamiliesForTPUType(%q) names diff (-want +got):\n%s", "tpu9x", diff)
	}
	if got, err := mcp.TpuTypeForMachineFamily("tpu9x"); err != nil || got != "tpu9x" {
		t.Errorf("TpuTypeForMachineFamily(%q) = (%q, %v), want (%q, nil)", "tpu9x", got, err, "tpu9x")
	}
	if got, err := mcp.GetMaxTpuCount("tpu9x"); err != nil || got != 4 {
		t.Errorf("GetMaxTpuCount(%q) = (%d, %v), want (4, nil)", "tpu9x", got, err)
	}
	for _, tc := range []struct {
		machineType     string
		wantCount       int64
		wantTopology    string
		wantHasTopology bool
	}{
		{machineType: "tpu9x-standard-1t", wantCount: 1, wantTopology: "1x1x1", wantHasTopology: true},
		{machineType: "tpu9x-standard-4t", wantCount: 4, wantTopology: "2x2x1", wantHasTopology: true},
		{machineType: "tpu9x-ultranet-4t", wantCount: 4, wantTopology: "", wantHasTopology: false},
	} {
		if got, err := mcp.GetTpuCountForMachineType(tc.machineType); err != nil || got != tc.wantCount {
			t.Errorf("GetTpuCountForMachineType(%q) = (%d, %v), want (%d, nil)", tc.machineType, got, err, tc.wantCount)
		}
		if got, found := mcp.GetSingleHostTopology(tc.machineType); found != tc.wantHasTopology || got != tc.wantTopology {
			t.Errorf("GetSingleHostTopology(%q) = (%q, %v), want (%q, %v)", tc.machineType, got, found, tc.wantTopology, tc.wantHasTopology)
		}
	}
	for _, tc := range []struct {
		count int64
		want  bool
	}{
		{count: 1, want: true},
		{count: 2, want: false},
		{count: 4, want: true},
		{count: 8, want: false},
	} {
		if got := mcp.IsTPUCountSupported("tpu9x", tc.count); got != tc.want {
			t.Errorf("IsTPUCountSupported(%q, %d) = %v, want %v", "tpu9x", tc.count, got, tc.want)
		}
	}
}

func TestMachineConfigProvider_IsTpuNapSupported_DynamicFamilyOverridesHardcoded(t *testing.T) {
	crd := &mcv1.MachineFamily{
		Name:         "ct5lp",
		Accelerators: []mcv1.Accelerator{{Name: labels.TpuV5LitePodsliceValue, ProviderType: ptr.To("tpu"), NAPDisabled: ptr.To(true)}},
	}
	mcp, err := NewTestMachineConfigProvider(crd)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q) unexpected error = %v", crd.Name, err)
	}

	got := mcp.IsTpuNapSupported(labels.TpuV5LitePodsliceValue)

	if got {
		t.Errorf("IsTpuNapSupported(%q) = true, want false", labels.TpuV5LitePodsliceValue)
	}
}

func TestMachineConfigProvider_MultipleFamiliesForSameTPUType(t *testing.T) {
	// tpu9x-metal sorts before tpu9x-vm, so putting the higher chip count and
	// NAP support on tpu9x-vm ensures GetMaxTpuCount and IsTpuNapSupported
	// aggregate across all matching families rather than stopping at the first.
	vmCRD := &mcv1.MachineFamily{
		Name:         "tpu9x-vm",
		Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu")}},
		MachineTypes: []mcv1.MachineType{
			{
				Name: "tpu9x-vm-1t",
				Resources: mcv1.MachineResources{
					CPUs:        56,
					Memory:      253952,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 1},
				},
			},
			{
				Name: "tpu9x-vm-8t",
				Resources: mcv1.MachineResources{
					CPUs:        448,
					Memory:      2031616,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 8},
				},
			},
		},
	}
	metalCRD := &mcv1.MachineFamily{
		Name:         "tpu9x-metal",
		Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu"), NAPDisabled: ptr.To(true)}},
		MachineTypes: []mcv1.MachineType{
			{
				Name: "tpu9x-metal-4t",
				Resources: mcv1.MachineResources{
					CPUs:        224,
					Memory:      1015808,
					Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9x", FixedCount: 4},
				},
			},
		},
	}
	mcp, err := NewTestMachineConfigProvider(vmCRD, metalCRD)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q, %q) unexpected error = %v", vmCRD.Name, metalCRD.Name, err)
	}

	if diff := cmp.Diff([]string{"tpu9x-metal", "tpu9x-vm"}, familyNames(mcp.MachineFamiliesForTPUType("tpu9x"))); diff != "" {
		t.Errorf("MachineFamiliesForTPUType(%q) names diff (-want +got):\n%s", "tpu9x", diff)
	}
	if got, err := mcp.GetMaxTpuCount("tpu9x"); err != nil || got != 8 {
		t.Errorf("GetMaxTpuCount(%q) = (%d, %v), want (8, nil)", "tpu9x", got, err)
	}
	if got := mcp.IsTpuNapSupported("tpu9x"); !got {
		t.Errorf("IsTpuNapSupported(%q) = %v, want true", "tpu9x", got)
	}
	for _, tc := range []struct {
		machineType string
		wantCount   int64
	}{
		{machineType: "tpu9x-metal-4t", wantCount: 4},
		{machineType: "tpu9x-vm-1t", wantCount: 1},
		{machineType: "tpu9x-vm-8t", wantCount: 8},
	} {
		if got, err := mcp.GetTpuCountForMachineType(tc.machineType); err != nil || got != tc.wantCount {
			t.Errorf("GetTpuCountForMachineType(%q) = (%d, %v), want (%d, nil)", tc.machineType, got, err, tc.wantCount)
		}
	}
	for _, tc := range []struct {
		count int64
		want  bool
	}{
		{count: 1, want: true},
		{count: 2, want: false},
		{count: 4, want: true},
		{count: 8, want: true},
	} {
		if got := mcp.IsTPUCountSupported("tpu9x", tc.count); got != tc.want {
			t.Errorf("IsTPUCountSupported(%q, %d) = %v, want %v", "tpu9x", tc.count, got, tc.want)
		}
	}

	gotAll := mcp.GetAllSupportedTpuTypes()
	if !slices.IsSorted(gotAll) {
		t.Errorf("GetAllSupportedTpuTypes() = %v, want sorted", gotAll)
	}
	count := 0
	for _, tpuType := range gotAll {
		if tpuType == "tpu9x" {
			count++
		}
	}
	if count != 1 {
		t.Errorf("GetAllSupportedTpuTypes() contains %q %d times (got %v), want 1", "tpu9x", count, gotAll)
	}
}

func TestMachineConfigProvider_IsTpuNapSupported_MultipleFamiliesAllDisabled(t *testing.T) {
	mcp, err := NewTestMachineConfigProvider(
		&mcv1.MachineFamily{
			Name:         "tpu9x-vm",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu"), NAPDisabled: ptr.To(true)}},
		},
		&mcv1.MachineFamily{
			Name:         "tpu9x-metal",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu"), NAPDisabled: ptr.To(true)}},
		},
	)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q, %q) unexpected error = %v", "tpu9x-vm", "tpu9x-metal", err)
	}

	if got := mcp.IsTpuNapSupported("tpu9x"); got {
		t.Errorf("IsTpuNapSupported(%q) = true, want false", "tpu9x")
	}
}

func familyNames(families []MachineFamily) []string {
	if len(families) == 0 {
		return nil
	}
	names := make([]string, len(families))
	for i, f := range families {
		names[i] = f.Name()
	}
	return names
}
