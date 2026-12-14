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

package reservations

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/reservation"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

func TestMatchReservationShapeMigNotExist(t *testing.T) {
	defaultMachineType := "machine-type-1"
	defaultZone := "zone-1"
	defaultRsvStatus := "READY"
	defaultspecificReservationRequired := false
	defaultMinCPUPlatform := "Automatic"
	defaultAcceleratorType := "acc-1"
	defaultAcceleratorCount := machinetypes.PhysicalGpuCount(2)

	testCases := []struct {
		name         string
		reservation  *reservation.Reservation
		nodePoolSpec gkeclient.NodePoolSpec
		expected     bool
	}{
		{
			name: "Reservation not ready - No matching",
			reservation: BuildReservation( /*rsvStatus=*/ "UNREADY",
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation has different zone - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				"different-zone",
				defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation has different machine type - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				"machine-type-2",
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Different Minimum CPU platform - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				/*minCpuPlatform=*/ "intel-broadwell",
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				/*minCpuPlatform=*/ "intel-skylake",
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation has different Accelerator type - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators("different-acc-type", defaultAcceleratorCount),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation has different Accelerator count - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType /*count=*/, 5),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			// `a2-ultragpu-4g` has 4 SSD with SCSI interface
			name: "Machine type with automatic ephemeral local ssd - Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				/*machineType=*/ "a2-ultragpu-4g",
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs( /*localSSDType=*/ ssdNVME /*size=*/, 1500)),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist( /*machineType=*/ "a2-ultragpu-4g",
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				&gkeclient.LocalSSDConfig{EphemeralStorageConfig: &gke_api_beta.EphemeralStorageConfig{LocalSsdCount: 4}}),
			expected: true,
		},
		{
			// default min cpu platform for the machine n2-standard-4 is Intel Cascadelake.
			name: "Machine type: n2-standard-4, min cpu platform in reservation is intel-cascadelake and in node group is Automatic - Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				/*machineType=*/ "n2-standard-4",
				/*minCpuPlatform=*/ "intel-cascadelake",
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist( /*machineType=*/ "n2-standard-4",
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			// default min cpu platform for the machine n2-standard-4 is Intel Cascadelake.
			name: "Machine type: n2-standard-4, min cpu platform in reservation is Automatic and in node group is intel-cascadelake - Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				/*machineType=*/ "n2-standard-4",
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist /*machineType=*/ ( /*machineType=*/ "n2-standard-4",
				/*minCpuPlatform=*/ "intel-cascadelake",
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			// default min cpu platform for the machine n2-standard-4 is Intel Cascadelake.
			name: "Machine type: n2-standard-4, min cpu platform in reservation in node group is intel-cascadelake - Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				/*machineType=*/ "n2-standard-4",
				/*minCpuPlatform=*/ "intel-cascadelake",
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist( /*machineType=*/ "n2-standard-4",
				/*minCpuPlatform=*/ "intel-cascadelake",
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			// default min cpu platform for the machine n2-standard-4 is Intel Cascadelake.
			name: "Machine type: n2-standard-4, min cpu platform in reservation and in node group is Automatic - Reservation matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				/*machineType=*/ "n2-standard-4",
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigNotExist( /*machineType=*/ "n2-standard-4",
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			mig := gke.NewTestGkeMigBuilder().SetSpec(&tc.nodePoolSpec).SetGceRefZone(defaultZone).Build()
			actual, _, _ := reservationMatch(provider, mig, tc.reservation, localssdsize.NewSimpleLocalSSDProvider(), false)
			if actual != tc.expected {
				t.Errorf("Test: \"%v\" failed, expected matching: %v got: %v", tc.name, tc.expected, actual)
			}
		})
	}
}

func TestMatchReservationShapeMigExist(t *testing.T) {
	defaultMachineType := "machine-type-1"
	defaultZone := "zone-1"
	defaultRsvStatus := "READY"
	defaultspecificReservationRequired := false
	defaultMinCPUPlatform := "Automatic"
	defaultAcceleratorType := "acc-1"
	defaultAcceleratorCount := machinetypes.PhysicalGpuCount(2)
	defaultSSDType := ssdSCSI
	defaultSSDSizeInGB := 750
	defaultSSDCount := 2 // Each SSD is 375 GB.

	testCases := []struct {
		name         string
		reservation  *reservation.Reservation
		nodePoolSpec gkeclient.NodePoolSpec
		expected     bool
	}{
		{
			name: "Reservation has different Accelerator type - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators("different-acc-type", defaultAcceleratorCount),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation has different Accelerator count - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType /*count=*/, 5),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Only Accelerator no Local SSD - Reservation Matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			name: "Reservation has different SSD type - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				BuildReservationLocalSSDs( /*localSSDType=*/ ssdNVME, defaultSSDSizeInGB)),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				BuildNodePoolSpecLocalSSDs(defaultSSDType, defaultSSDCount)),
			expected: false,
		},
		{
			name: "Reservation has different SSD size - No matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				BuildReservationLocalSSDs(defaultSSDType /*size=*/, 1500)),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				BuildNodePoolSpecLocalSSDs(defaultSSDType, defaultSSDCount)),
			expected: false,
		},
		{
			name: "Reservation without Accelerator and Local SSDs - matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDs=*/ nil),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: true,
		},
		{
			name: "Reservation with Accelerator and Local SSDs - matching",
			reservation: BuildReservation(defaultRsvStatus,
				defaultspecificReservationRequired,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultSSDType, defaultSSDSizeInGB)),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				BuildNodePoolSpecAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildNodePoolSpecLocalSSDs(defaultSSDType, defaultSSDCount)),
			expected: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			mig := gke.NewTestGkeMigBuilder().SetSpec(&tc.nodePoolSpec).SetGceRefZone(defaultZone).SetExist(true).Build()
			actual, _, _ := reservationMatch(provider, mig, tc.reservation, localssdsize.NewSimpleLocalSSDProvider(), false)
			if actual != tc.expected {
				t.Errorf("Test: \"%v\" failed, expected matching: %v got: %v", tc.name, tc.expected, actual)
			}
		})
	}
}

func TestMatchReservationShapeWithReservationAffinity(t *testing.T) {
	defaultMachineType := "machine-type-1"
	defaultZone := "zone-1"
	defaultMinCPUPlatform := "Automatic"
	defaultReservationName := "default-reservation"
	defaultReservationType := gkeclient.ReservationAffinityAny

	testCases := []struct {
		name         string
		reservation  *reservation.Reservation
		nodePoolSpec gkeclient.NodePoolSpec
		expected     bool
	}{
		{
			name: "Reservation and nodepool with Specific Reservation required - Matching",
			reservation: BuildReservationWithSpecificReservationRequired(defaultReservationName,
				defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(gkeclient.ReservationAffinitySpecific,
				defaultReservationName, defaultMachineType),
			expected: true,
		},
		{
			name: "Reservation and nodepool with Specific Reservation required but with different name - No matching",
			reservation: BuildReservationWithSpecificReservationRequired(defaultReservationName,
				defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(gkeclient.ReservationAffinitySpecific,
				/*reservationAffinityName=*/ "abc-reservation", defaultMachineType),
			expected: false,
		},
		{
			name: "Reservation with Specific Reservation required and nodepool without reservation affinity - No matching",
			reservation: BuildReservationWithSpecificReservationRequired(defaultReservationName,
				defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecIfMigExists(defaultMachineType,
				defaultMinCPUPlatform,
				/*accelerators=*/ nil,
				/*localSSDConfig=*/ nil),
			expected: false,
		},
		{
			name: "Reservation with Specific Reservation required and nodepool with no reservation required - No matching",
			reservation: BuildReservationWithSpecificReservationRequired(defaultReservationName,
				defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(gkeclient.ReservationAffinityNone,
				defaultReservationName, defaultMachineType),
			expected: false,
		},
		{
			name: "Reservation with Specific Reservation required and nodepool with Any Reservation required - No matching",
			reservation: BuildReservationWithSpecificReservationRequired(defaultReservationName,
				defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(defaultReservationType,
				defaultReservationName, defaultMachineType),
			expected: false,
		},
		{
			name:        "Reservation without Specific Reservation required and nodepool with Specific Reservation required - No matching",
			reservation: BuildSingleMachineReservation(defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(gkeclient.ReservationAffinityNone,
				defaultReservationName, defaultMachineType),
			expected: false,
		},
		{
			name:        "Reservation without Specific Reservation required and nodepool with no Reservation required - No matching",
			reservation: BuildSingleMachineReservation(defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(gkeclient.ReservationAffinityNone,
				defaultReservationName, defaultMachineType),
			expected: false,
		},
		{
			name:        "Reservation without Specific Reservation required and nodepool with Any Reservation required - Matching",
			reservation: BuildSingleMachineReservation(defaultMachineType, defaultZone),
			nodePoolSpec: BuildNodePoolSpecWithReservationAffinity(defaultReservationType,
				defaultReservationName, defaultMachineType),
			expected: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			mig := gke.NewTestGkeMigBuilder().SetSpec(&tc.nodePoolSpec).SetGceRefZone(defaultZone).Build()
			actual, _, _ := reservationMatch(provider, mig, tc.reservation, localssdsize.NewSimpleLocalSSDProvider(), false)
			if actual != tc.expected {
				t.Errorf("Test: \"%v\" failed, expected matching: %v got: %v", tc.name, tc.expected, actual)
			}
		})
	}
}
func TestMatchingUnusedReservations(t *testing.T) {
	defaultMachineType := "machine-type-1"
	defaultZone := "zone-A"
	defaultNodeGroup := gke.NewTestGkeMigBuilder().SetGceRefZone("zone-A").SetSpec(&gkeclient.NodePoolSpec{MachineType: defaultMachineType}).Build()
	tpuNodeGroup := gke.NewTestGkeMigBuilder().SetGceRefZone("zone-A").SetSpec(&gkeclient.NodePoolSpec{
		MachineType: "ct6e-standard-4t",
		TpuType:     labels.TpuV6ESliceValue,
		TpuTopology: "2x2",
	}).Build()
	// 4x4 ct6e is a multi-host slice of 16 chips spread over 4 VMs with 4 chips each.
	multiHostTpuNodeGroup := gke.NewTestGkeMigBuilder().SetGceRefZone("zone-A").SetSpec(&gkeclient.NodePoolSpec{
		MachineType: "ct6e-standard-4t",
		TpuType:     labels.TpuV6ESliceValue,
		TpuTopology: "4x4",
	}).Build()

	aggReservation := NewAny("aggregate-tpu", defaultZone, WithAggregate(defaultZone, tpu.WorkloadTypeServing))
	aggReservation.AggregateReservation.AvailableResources[0].AcceleratorCount = 4
	aggReservationWithChips := func(workloadType string, chips int64) *reservation.Reservation {
		rsv := NewAny("aggregate-tpu", defaultZone, WithAggregate(defaultZone, workloadType))
		rsv.AggregateReservation.AvailableResources[0].AcceleratorCount = chips
		rsv.AggregateReservation.ReservedResources = []reservation.AcceleratorResource{{
			AcceleratorType:  rsv.AggregateReservation.AvailableResources[0].AcceleratorType,
			AcceleratorCount: max(chips, 64),
		}}
		return rsv
	}

	// 4x8x1 tpu8i is a multi-host slice of 32 chips spread over 16 bare metal nodes with 2 chips each.
	tpu8iNodeGroup := gke.NewTestGkeMigBuilder().SetGceRefZone(defaultZone).SetSpec(&gkeclient.NodePoolSpec{
		MachineType: "tpu8i-standard-2t-metal",
		TpuType:     labels.Tpu8iValue,
		TpuTopology: "4x8x1",
	}).Build()
	tpu8iReservation := NewAny("aggregate-tpu8i", defaultZone, WithAggregate(defaultZone, tpu.WorkloadTypeUnspecified))
	tpu8iReservation.AggregateReservation.ReservedResources = []reservation.AcceleratorResource{{
		AcceleratorType:  "projects/whatever/zones/zone-A/acceleratorTypes/tpu8i-metal",
		AcceleratorCount: 64,
	}}
	tpu8iReservation.AggregateReservation.AvailableResources = []reservation.AcceleratorResource{{
		AcceleratorType:  "projects/whatever/zones/zone-A/acceleratorTypes/tpu8i-metal",
		AcceleratorCount: 32,
	}}

	testCases := []struct {
		name              string
		reservations      []*reservation.Reservation
		nodeGroup         cloudprovider.NodeGroup
		allowAggregate    bool
		wantMatchingCount int
	}{
		{
			name:              "No reservations - No matching",
			reservations:      nil,
			nodeGroup:         defaultNodeGroup,
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
		{
			name: "Reservation already in use - No matching",
			reservations: []*reservation.Reservation{
				BuildAvailableReservation(defaultMachineType,
					defaultZone,
					/*availableCount=*/ 0),
			},
			nodeGroup:         defaultNodeGroup,
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
		{
			name: "6 similar reservations with 3 in use - 3 matches",
			reservations: []*reservation.Reservation{
				BuildAvailableReservation(defaultMachineType,
					defaultZone,
					/*availableCount=*/ 3),
			},
			nodeGroup:         defaultNodeGroup,
			allowAggregate:    false,
			wantMatchingCount: 3,
		},
		{
			name: "2 different reservations - 1 match",
			reservations: []*reservation.Reservation{
				BuildSingleMachineReservation(defaultMachineType, defaultZone),
				BuildSingleMachineReservation( /*machineType=*/ "different", defaultZone),
			},
			nodeGroup:         defaultNodeGroup,
			allowAggregate:    false,
			wantMatchingCount: 1,
		},
		{
			name:              "Aggregate TPU reservation with 4 available chips when allowAggregate=true - 1 match",
			reservations:      []*reservation.Reservation{aggReservation},
			nodeGroup:         tpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 1,
		},
		{
			name:              "Aggregate TPU reservation with 4 available chips when allowAggregate=false - 0 matches",
			reservations:      []*reservation.Reservation{aggReservation},
			nodeGroup:         tpuNodeGroup,
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
		{
			name:              "Single-host aggregate TPU reservation with 10 available chips - 2 whole VMs",
			reservations:      []*reservation.Reservation{aggReservationWithChips(tpu.WorkloadTypeServing, 10)},
			nodeGroup:         tpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 2,
		},
		{
			name:              "Multi-host aggregate TPU reservation with 20 available chips - 1 whole slice of 4 VMs",
			reservations:      []*reservation.Reservation{aggReservationWithChips(tpu.WorkloadTypeBatch, 20)},
			nodeGroup:         multiHostTpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 4,
		},
		{
			name:              "Multi-host aggregate TPU reservation with 32 available chips - 2 whole slices of 4 VMs",
			reservations:      []*reservation.Reservation{aggReservationWithChips(tpu.WorkloadTypeBatch, 32)},
			nodeGroup:         multiHostTpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 8,
		},
		{
			name:              "Multi-host aggregate TPU reservation with 12 available chips - no whole slice fits",
			reservations:      []*reservation.Reservation{aggReservationWithChips(tpu.WorkloadTypeBatch, 12)},
			nodeGroup:         multiHostTpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 0,
		},
		{
			name:              "bare_metal_aggregate_tpu_reservation_with_32_available_chips_fits_1_slice_of_16_nodes",
			reservations:      []*reservation.Reservation{tpu8iReservation},
			nodeGroup:         tpu8iNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 16,
		},
		{
			name:              "Aggregate TPU reservation in another zone - 0 matches",
			reservations:      []*reservation.Reservation{NewAny("aggregate-tpu", "zone-B", WithAggregate("zone-B", tpu.WorkloadTypeServing))},
			nodeGroup:         tpuNodeGroup,
			allowAggregate:    true,
			wantMatchingCount: 0,
		},
		{
			name: "Spot node group with matching shape - No matching",
			reservations: []*reservation.Reservation{
				BuildAvailableReservation(defaultMachineType,
					defaultZone,
					/*availableCount=*/ 3),
			},
			nodeGroup: gke.NewTestGkeMigBuilder().SetGceRefZone(defaultZone).SetSpec(&gkeclient.NodePoolSpec{
				MachineType: defaultMachineType,
				Spot:        true,
			}).Build(),
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
		{
			name: "Spot node group with matching shape and Any affinity - No matching",
			reservations: []*reservation.Reservation{
				BuildAvailableReservation(defaultMachineType,
					defaultZone,
					/*availableCount=*/ 3),
			},
			nodeGroup: gke.NewTestGkeMigBuilder().SetGceRefZone(defaultZone).SetSpec(&gkeclient.NodePoolSpec{
				MachineType:         defaultMachineType,
				Spot:                true,
				ReservationAffinity: &gke_api_beta.ReservationAffinity{ConsumeReservationType: gkeclient.ReservationAffinityAny},
			}).Build(),
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
		{
			name: "Preemptible node group with matching shape - No matching",
			reservations: []*reservation.Reservation{
				BuildAvailableReservation(defaultMachineType,
					defaultZone,
					/*availableCount=*/ 3),
			},
			nodeGroup: gke.NewTestGkeMigBuilder().SetGceRefZone(defaultZone).SetSpec(&gkeclient.NodePoolSpec{
				MachineType: defaultMachineType,
				Preemptible: true,
			}).Build(),
			allowAggregate:    false,
			wantMatchingCount: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			gotMatchingCount := MatchingUnusedReservations(provider, tc.nodeGroup, tc.reservations, localssdsize.NewSimpleLocalSSDProvider(), tc.allowAggregate)

			if tc.wantMatchingCount != gotMatchingCount {
				t.Errorf("Test: \"%v\" failed, matching reservations count, want: %v got: %v", tc.name, tc.wantMatchingCount, gotMatchingCount)
			}
		})
	}
}

func TestMatchSpecificReservationShape(t *testing.T) {
	defaultMachineType := "n2-standard-4"
	defaultZone := "zone-1"
	defaultMinCPUPlatform := "Automatic"
	defaultAcceleratorType := "nvidia-tesla-t4"
	defaultAcceleratorCount := machinetypes.PhysicalGpuCount(2)
	defaultLocalSSDType := ssdNVME
	defaultLocalSSDSize := int64(375)

	testCases := []struct {
		name                      string
		reservation               *reservation.Reservation
		machineType               string
		zone                      string
		localSSDs                 map[string]int64
		accelerators              map[string]machinetypes.PhysicalGpuCount
		minCpuPlatform            string
		acceleratorStrictRequests bool

		wantReservationMatch          bool
		wantReservationNoMatchReasons []string
	}{
		{
			name: "MatchingSpec",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          true,
			wantReservationNoMatchReasons: nil,
		},
		{
			name: "DifferentZone_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          "different-zone",
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"zones mismatch, requested different-zone, reservation at zone-1"},
		},
		{
			name: "DifferentMachineType_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   "n1-standard-1",
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"machine type mismatch, requested n1-standard-1, reservation has n2-standard-4"},
		},
		{
			name: "DifferentMinCpuPlatform_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				/*minCpuPlatform=*/ "intel-broadwell",
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                "intel-skylake",
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"min cpu platform mismatch, requested Intel Skylake, reservation has Intel Broadwell"},
		},
		{
			name: "DifferentAcceleratorType_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators("different-acc-type", defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"accelerator mismatch, requested 2 chips of nvidia-tesla-t4, but it's missing from reservation"},
		},
		{
			name: "DifferentAcceleratorCount_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount+1),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"accelerator mismatch, requested 2 chips of nvidia-tesla-t4, reservation has 3 chips of nvidia-tesla-t4"},
		},
		{
			name: "DifferentLocalSsdSize_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize*2))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"local SSD mismatch, requested 375 GB NVME SSD, reservation has 750 GB NVME SSD"},
		},
		{
			name: "DifferentLocalSsdType_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(ssdSCSI, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"local SSD mismatch, requested 375 GB NVME SSD, but it's missing from reservation"},
		},
		{
			name: "WrongReservationLocalSsdType_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs("Test", int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"local SSD mismatch, requested 375 GB NVME SSD, but it's missing from reservation", "reservation local SSD interface is not supported: Test"},
		},
		{
			name: "ExtraLocalSsdType_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{defaultLocalSSDType: defaultLocalSSDSize, "test": int64(1)},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount},
			minCpuPlatform:                defaultMinCPUPlatform,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"local SSD mismatch, requested 1 GB test SSD, but it's missing from reservation"},
		},
		{
			name: "MultipleMismatches_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				BuildReservationLocalSSDs(defaultLocalSSDType, int(defaultLocalSSDSize))),
			machineType:          "n1-standard-1",
			zone:                 "different-zone",
			minCpuPlatform:       "intel-skylake",
			localSSDs:            map[string]int64{defaultLocalSSDType: defaultLocalSSDSize, "test": int64(1)},
			accelerators:         map[string]machinetypes.PhysicalGpuCount{defaultAcceleratorType: defaultAcceleratorCount, ssdSCSI: machinetypes.PhysicalGpuCount(1)},
			wantReservationMatch: false,
			wantReservationNoMatchReasons: []string{
				"zones mismatch, requested different-zone, reservation at zone-1",
				"machine type mismatch, requested n1-standard-1, reservation has n2-standard-4",
				"min cpu platform mismatch, requested Intel Skylake, reservation has Intel Sandy Bridge",
				"accelerator mismatch, requested 1 chips of SCSI, but it's missing from reservation",
				"local SSD mismatch, requested 1 GB test SSD, but it's missing from reservation",
			},
		},
		{
			name: "AcceleratorNotRequested_Strict_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				nil,
			),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{},
			minCpuPlatform:                defaultMinCPUPlatform,
			acceleratorStrictRequests:     true,
			wantReservationMatch:          false,
			wantReservationNoMatchReasons: []string{"accelerator mismatch, reservation has 2 chips of nvidia-tesla-t4, but it's not requested"},
		},
		{
			name: "AcceleratorNotRequested_NotStrict_NotMatching",
			reservation: BuildReservation("READY",
				false,
				defaultZone,
				defaultMachineType,
				defaultMinCPUPlatform,
				BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				nil,
			),
			machineType:                   defaultMachineType,
			zone:                          defaultZone,
			localSSDs:                     map[string]int64{},
			accelerators:                  map[string]machinetypes.PhysicalGpuCount{},
			minCpuPlatform:                defaultMinCPUPlatform,
			acceleratorStrictRequests:     false,
			wantReservationMatch:          true,
			wantReservationNoMatchReasons: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			nodeShape := NodeShape{MachineType: tc.machineType, Zone: tc.zone, MinCpuPlatform: tc.minCpuPlatform, LocalSSDSizes: tc.localSSDs, Accelerators: tc.accelerators}
			gotReservationNoMatchReasons := MatchSpecificReservationShapeWithReasons(provider, tc.reservation, nodeShape, tc.acceleratorStrictRequests)
			assert.Equal(t, tc.wantReservationMatch, len(gotReservationNoMatchReasons) == 0)
			assert.Equal(t, tc.wantReservationNoMatchReasons, gotReservationNoMatchReasons)
		})
	}
}

func TestMatchSpecificReservationShapeWithReasonsMissingInstanceProperties(t *testing.T) {
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().Build()
	for _, rsv := range []*reservation.Reservation{{}, {SpecificReservation: &reservation.SpecificReservation{}}} {
		assert.Equal(t, []string{InstancePropertiesMissing}, MatchSpecificReservationShapeWithReasons(provider, rsv, NodeShape{}, true))
	}
}

func TestMatchAggregateReservation(t *testing.T) {
	tests := map[string]struct {
		tpuType     string
		tpuTopology string
		tpuCount    int64
		reservation *reservation.Reservation

		wantMatch          bool
		wantNoMatchReasons []string
	}{
		"FullMatchServing": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    8,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeServing,
				},
			},

			wantMatch: true,
		},
		"FullMatchBatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},

			wantMatch:          true,
			wantNoMatchReasons: nil,
		},
		"DifferentWorkloadType_Batch_NoMatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeServing,
				},
			},

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested multihost TPU, reservation has singlehost"},
		},
		"DifferentWorkloadType_Serving_NoMatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    8,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested singlehost TPU, reservation has multihost"},
		},
		"DifferentType_NoMatch": {
			tpuType:     labels.TpuV5LitePodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    8,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct5p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested TPU accelerator {tpu-v5-lite-podslice, 2x2x2, 8}, but it's missing from reservation"},
		},
		"DifferentChipsCount_NoMatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    8,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					ReservedResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested TPU accelerator {tpu-v4-podslice, 2x2x4, 8}, but it's missing from reservation"},
		},
		"FullyConsumedReservation_Match": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 0,
						},
					},
					ReservedResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 64,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},

			wantMatch: true,
		},
		"PartiallyConsumedReservation_LessThanSliceAvailable_Match": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 12,
						},
					},
					ReservedResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 64,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},

			wantMatch: true,
		},
		"UnknownReservedResources_NoneAvailable_SkipsChipCount_Match": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 0,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},

			wantMatch: true,
		},
		"UnknownReservedResources_EnoughAvailable_Match": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 16,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},

			wantMatch: true,
		},
		"UnknownReservedResources_LessThanSliceAvailable_SkipsChipCount_Match": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x4",
			tpuCount:    4,
			reservation: &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},

			wantMatch: true,
		},
		"SpecificReservation_NoMatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    8,
			reservation: BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				"zone",
				"e2-standard-2",
				"minCpuPlatform",
				nil,
				nil,
			),

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested TPU accelerator {tpu-v4-podslice, 2x2x2, 8}, but it's missing from reservation"},
		},
		"InvalidReservation_NoMatch": {
			tpuType:     labels.TpuV4PodsliceValue,
			tpuTopology: "2x2x2",
			tpuCount:    8,
			reservation: &reservation.Reservation{},

			wantMatch:          false,
			wantNoMatchReasons: []string{"requested TPU accelerator {tpu-v4-podslice, 2x2x2, 8}, but it's missing from reservation"},
		},
	}

	for testName, test := range tests {
		test := test

		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			gotMatchReasons := MatchAggregateReservationShapeWithReasons(provider, test.reservation, test.tpuType, test.tpuTopology, test.tpuCount, "")
			assert.Equal(t, test.wantMatch, len(gotMatchReasons) == 0)
			assert.Equal(t, test.wantNoMatchReasons, gotMatchReasons)
		})
	}
}

func TestMatchAggregateReservation_MultipleFamiliesForSameTPUType(t *testing.T) {
	mcp, err := machinetypes.NewTestMachineConfigProvider(
		&mcv1.MachineFamily{
			Name:         "tpu9x-vm",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu")}},
		},
		&mcv1.MachineFamily{
			Name:         "tpu9x-metal",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9x", ProviderType: ptr.To("tpu")}},
		},
	)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q, %q) unexpected error = %v", "tpu9x-vm", "tpu9x-metal", err)
	}
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineConfigProvider(mcp).
		Build()

	tests := []struct {
		name            string
		acceleratorType string
		wantReasons     []string
	}{
		{
			name:            "matches_metal_family",
			acceleratorType: "projects/whatever/zones/us-central2-b/acceleratorTypes/tpu9x-metal",
			wantReasons:     nil,
		},
		{
			name:            "matches_vm_family",
			acceleratorType: "projects/whatever/zones/us-central2-b/acceleratorTypes/tpu9x-vm",
			wantReasons:     nil,
		},
		{
			name:            "rejects_unrelated_family",
			acceleratorType: "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
			wantReasons:     []string{"requested TPU accelerator {tpu9x, 2x2x2, 8}, but it's missing from reservation"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rsv := &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &reservation.AggregateReservation{
					AvailableResources: []reservation.AcceleratorResource{
						{
							AcceleratorType:  tc.acceleratorType,
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeServing,
				},
			}

			got := MatchAggregateReservationShapeWithReasons(provider, rsv, "tpu9x", "2x2x2", 8, "")

			if diff := cmp.Diff(tc.wantReasons, got); diff != "" {
				t.Errorf("MatchAggregateReservationShapeWithReasons(acceleratorType=%q, tpu=%q, topology=%q, count=%d) diff (-want +got):\n%s", tc.acceleratorType, "tpu9x", "2x2x2", 8, diff)
			}
		})
	}
}

// newBareMetalTestProvider returns a provider serving, on top of the hard-coded families:
//   - tpu9t, with VM and bare metal machine types that have the same chip count;
//   - tpu9c, with VM and bare metal machine types that differ in chip count;
//   - tpu9i-vm and tpu9i-metal, two families for the same TPU type, the second with bare metal
//     machine types and a name that already has the "-metal" suffix.
func newBareMetalTestProvider(t *testing.T) *gke.TestAutoprovisioningCloudProvider {
	t.Helper()
	mcp, err := machinetypes.NewTestMachineConfigProvider(
		&mcv1.MachineFamily{
			Name:         "tpu9t",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9t", ProviderType: ptr.To("tpu")}},
			MachineTypes: []mcv1.MachineType{
				{
					Name:      "tpu9t-standard-2t",
					Resources: mcv1.MachineResources{CPUs: 110, Memory: 393216, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9t", FixedCount: 2}},
				},
				{
					Name:      "tpu9t-standard-2t-metal",
					Resources: mcv1.MachineResources{CPUs: 110, Memory: 393216, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9t", FixedCount: 2}},
				},
			},
		},
		&mcv1.MachineFamily{
			Name:         "tpu9c",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9c", ProviderType: ptr.To("tpu")}},
			MachineTypes: []mcv1.MachineType{
				{
					Name:      "tpu9c-standard-1t",
					Resources: mcv1.MachineResources{CPUs: 55, Memory: 196608, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9c", FixedCount: 1}},
				},
				{
					Name:      "tpu9c-standard-2t-metal",
					Resources: mcv1.MachineResources{CPUs: 110, Memory: 393216, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9c", FixedCount: 2}},
				},
			},
		},
		&mcv1.MachineFamily{
			Name:         "tpu9i-vm",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9i", ProviderType: ptr.To("tpu")}},
			MachineTypes: []mcv1.MachineType{
				{
					Name:      "tpu9i-standard-2t",
					Resources: mcv1.MachineResources{CPUs: 110, Memory: 393216, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9i", FixedCount: 2}},
				},
			},
		},
		&mcv1.MachineFamily{
			Name:         "tpu9i-metal",
			Accelerators: []mcv1.Accelerator{{Name: "tpu9i", ProviderType: ptr.To("tpu")}},
			MachineTypes: []mcv1.MachineType{
				{
					Name:      "tpu9i-standard-2t-metal",
					Resources: mcv1.MachineResources{CPUs: 110, Memory: 393216, Accelerator: &mcv1.AcceleratorSpec{Name: "tpu9i", FixedCount: 2}},
				},
			},
		},
	)
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider() unexpected error = %v", err)
	}
	return gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineConfigProvider(mcp).
		Build()
}

func TestMatchAggregateReservation_BareMetalAcceleratorName(t *testing.T) {
	provider := newBareMetalTestProvider(t)

	tests := []struct {
		name          string
		tpuType       string
		tpuTopology   string
		tpuCount      int64
		machineType   string
		accelerator   string
		availableOnly bool
		wantReasons   []string
	}{
		{
			name:        "bare_metal_family_matches_metal_accelerator",
			tpuType:     labels.Tpu8iValue,
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu8i-metal",
		},
		{
			name:          "bare_metal_family_matches_metal_accelerator_from_available_resources",
			tpuType:       labels.Tpu8iValue,
			tpuTopology:   "4x8x1",
			tpuCount:      2,
			accelerator:   "tpu8i-metal",
			availableOnly: true,
		},
		{
			name:        "bare_metal_family_rejects_vm_accelerator",
			tpuType:     labels.Tpu8iValue,
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu8i",
			wantReasons: []string{"requested TPU accelerator {tpu8i, 4x8x1, 2}, but it's missing from reservation"},
		},
		{
			name:        "vm_family_rejects_metal_accelerator",
			tpuType:     labels.Tpu7xValue,
			tpuTopology: "2x2x1",
			tpuCount:    4,
			accelerator: "tpu7x-metal",
			wantReasons: []string{"requested TPU accelerator {tpu7x, 2x2x1, 4}, but it's missing from reservation"},
		},
		{
			name:        "mixed_family_matches_vm_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu9t",
		},
		{
			name:        "mixed_family_matches_metal_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu9t-metal",
		},
		{
			name:        "mixed_family_metal_machine_type_matches_metal_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9t-standard-2t-metal",
			accelerator: "tpu9t-metal",
		},
		{
			name:        "mixed_family_metal_machine_type_rejects_vm_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9t-standard-2t-metal",
			accelerator: "tpu9t",
			wantReasons: []string{"requested TPU accelerator {tpu9t, 4x8x1, 2}, but it's missing from reservation"},
		},
		{
			name:        "mixed_family_vm_machine_type_matches_vm_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9t-standard-2t",
			accelerator: "tpu9t",
		},
		{
			name:        "mixed_family_vm_machine_type_rejects_metal_accelerator",
			tpuType:     "tpu9t",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9t-standard-2t",
			accelerator: "tpu9t-metal",
			wantReasons: []string{"requested TPU accelerator {tpu9t, 4x8x1, 2}, but it's missing from reservation"},
		},
		{
			name:        "chip_count_of_metal_machine_type_matches_metal_accelerator",
			tpuType:     "tpu9c",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu9c-metal",
		},
		{
			name:        "chip_count_of_metal_machine_type_rejects_vm_accelerator",
			tpuType:     "tpu9c",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu9c",
			wantReasons: []string{"requested TPU accelerator {tpu9c, 4x8x1, 2}, but it's missing from reservation"},
		},
		{
			name:        "chip_count_of_vm_machine_type_matches_vm_accelerator",
			tpuType:     "tpu9c",
			tpuTopology: "4x8x1",
			tpuCount:    1,
			accelerator: "tpu9c",
		},
		{
			name:        "chip_count_of_vm_machine_type_rejects_metal_accelerator",
			tpuType:     "tpu9c",
			tpuTopology: "4x8x1",
			tpuCount:    1,
			accelerator: "tpu9c-metal",
			wantReasons: []string{"requested TPU accelerator {tpu9c, 4x8x1, 1}, but it's missing from reservation"},
		},
		{
			name:        "unset_chip_count_matches_metal_accelerator",
			tpuType:     labels.Tpu8iValue,
			tpuTopology: "4x8x1",
			tpuCount:    0,
			accelerator: "tpu8i-metal",
		},
		{
			name:        "machine_type_of_another_family_is_ignored",
			tpuType:     labels.Tpu8iValue,
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "n2-standard-4",
			accelerator: "tpu8i-metal",
		},
		{
			name:        "split_families_metal_machine_type_matches_metal_accelerator",
			tpuType:     "tpu9i",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9i-standard-2t-metal",
			accelerator: "tpu9i-metal",
		},
		{
			name:        "split_families_vm_machine_type_rejects_metal_accelerator",
			tpuType:     "tpu9i",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			machineType: "tpu9i-standard-2t",
			accelerator: "tpu9i-metal",
			wantReasons: []string{"requested TPU accelerator {tpu9i, 4x8x1, 2}, but it's missing from reservation"},
		},
		{
			name:        "metal_named_family_matches_own_name",
			tpuType:     "tpu9i",
			tpuTopology: "4x8x1",
			tpuCount:    2,
			accelerator: "tpu9i-metal",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resources := []reservation.AcceleratorResource{{
				AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/" + tc.accelerator,
				AcceleratorCount: 64,
			}}
			aggregate := &reservation.AggregateReservation{ReservedResources: resources, WorkloadType: tpu.WorkloadTypeUnspecified}
			if tc.availableOnly {
				aggregate = &reservation.AggregateReservation{AvailableResources: resources, WorkloadType: tpu.WorkloadTypeUnspecified}
			}
			rsv := &reservation.Reservation{
				Name:                        "aggregate",
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation:        aggregate,
			}

			got := MatchAggregateReservationShapeWithReasons(provider, rsv, tc.tpuType, tc.tpuTopology, tc.tpuCount, tc.machineType)

			if diff := cmp.Diff(tc.wantReasons, got); diff != "" {
				t.Errorf("MatchAggregateReservationShapeWithReasons(accelerator=%q, tpu=%q, topology=%q, count=%d, machineType=%q) diff (-want +got):\n%s", tc.accelerator, tc.tpuType, tc.tpuTopology, tc.tpuCount, tc.machineType, diff)
			}
		})
	}
}

func TestMatchingUnusedReservations_MatchesOnNodeGroupMachineType(t *testing.T) {
	provider := newBareMetalTestProvider(t)

	tests := []struct {
		name        string
		machineType string
		accelerator string
		want        int
	}{
		{name: "bare_metal_node_group_matches_metal_accelerator", machineType: "tpu9t-standard-2t-metal", accelerator: "tpu9t-metal", want: 16},
		{name: "bare_metal_node_group_rejects_vm_accelerator", machineType: "tpu9t-standard-2t-metal", accelerator: "tpu9t", want: 0},
		{name: "vm_node_group_matches_vm_accelerator", machineType: "tpu9t-standard-2t", accelerator: "tpu9t", want: 16},
		{name: "vm_node_group_rejects_metal_accelerator", machineType: "tpu9t-standard-2t", accelerator: "tpu9t-metal", want: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// 4x8x1 is a slice of 32 chips spread over 16 nodes with 2 chips each.
			nodeGroup := gke.NewTestGkeMigBuilder().SetGceRefZone("zone-A").SetSpec(&gkeclient.NodePoolSpec{
				MachineType: tc.machineType,
				TpuType:     "tpu9t",
				TpuTopology: "4x8x1",
			}).Build()
			acceleratorType := "projects/whatever/zones/zone-A/acceleratorTypes/" + tc.accelerator
			rsv := NewAny("aggregate", "zone-A", WithAggregate("zone-A", tpu.WorkloadTypeUnspecified))
			rsv.AggregateReservation.ReservedResources = []reservation.AcceleratorResource{{AcceleratorType: acceleratorType, AcceleratorCount: 64}}
			rsv.AggregateReservation.AvailableResources = []reservation.AcceleratorResource{{AcceleratorType: acceleratorType, AcceleratorCount: 32}}

			got := MatchingUnusedReservations(provider, nodeGroup, []*reservation.Reservation{rsv}, localssdsize.NewSimpleLocalSSDProvider(), true)

			if got != tc.want {
				t.Errorf("MatchingUnusedReservations(machineType=%q, accelerator=%q) = %d, want %d", tc.machineType, tc.accelerator, got, tc.want)
			}
		})
	}
}
