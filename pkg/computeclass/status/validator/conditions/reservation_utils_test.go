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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	gcereservation "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/reservation"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"k8s.io/utils/ptr"
)

func TestReservationsCacheAddProject(t *testing.T) {
	localProject := ""
	clusterProject := "cluster-project"
	sharedProject1 := "shared-project1"
	sharedProject2 := "shared-project2"
	rsv1 := &gcereservation.Reservation{Name: "reservation-1", SelfLink: fmt.Sprintf("projects/%s/reservations/reservation-1", clusterProject)}
	rsv2 := &gcereservation.Reservation{Name: "reservation-2", SelfLink: fmt.Sprintf("projects/%s/reservations/reservation-2", sharedProject1)}
	rsv3 := &gcereservation.Reservation{Name: "reservation-3", SelfLink: fmt.Sprintf("projects/%s/reservations/reservation-3", sharedProject2)}

	tests := map[string]struct {
		reservations  []*gcereservation.Reservation
		projectsToAdd []string
		wantCache     map[string]map[string]map[string]*gcereservation.Reservation
	}{
		"NoReservations": {
			reservations:  []*gcereservation.Reservation{},
			projectsToAdd: []string{"project-1"},
			wantCache: map[string]map[string]map[string]*gcereservation.Reservation{
				"project-1": {},
			},
		},
		"LocalReservations": {
			reservations:  []*gcereservation.Reservation{rsv1},
			projectsToAdd: []string{localProject},
			wantCache: map[string]map[string]map[string]*gcereservation.Reservation{
				localProject: {
					rsv1.Name: {
						"": rsv1,
					},
				},
			},
		},
		"ReservationsPerProject": {
			reservations:  []*gcereservation.Reservation{rsv2, rsv3},
			projectsToAdd: []string{sharedProject1, sharedProject2},
			wantCache: map[string]map[string]map[string]*gcereservation.Reservation{
				sharedProject1: {
					rsv2.Name: {
						"": rsv2,
					},
				},
				sharedProject2: {
					rsv3.Name: {
						"": rsv3,
					},
				},
			},
		},
		"CombinedReservations": {
			reservations:  []*gcereservation.Reservation{rsv1, rsv2, rsv3},
			projectsToAdd: []string{localProject, sharedProject1, sharedProject2},
			wantCache: map[string]map[string]map[string]*gcereservation.Reservation{
				localProject: {
					rsv1.Name: {
						"": rsv1,
					},
				},
				sharedProject1: {
					rsv2.Name: {
						"": rsv2,
					},
				},
				sharedProject2: {
					rsv3.Name: {
						"": rsv3,
					},
				},
			},
		},
		"WithNotAddedProjects": {
			reservations:  []*gcereservation.Reservation{rsv1, rsv2, rsv3},
			projectsToAdd: []string{},
			wantCache:     map[string]map[string]map[string]*gcereservation.Reservation{},
		},
	}

	for testName, test := range tests {
		test := test

		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			puller := gceclient.NewReservationsPuller(nil, nil, nil, nil, clusterProject, false)
			puller.AddProject(sharedProject1)
			puller.AddProject(sharedProject2)
			puller.SetReservations(test.reservations)
			rsvCache := NewReservationsCache(puller)

			for _, project := range test.projectsToAdd {
				rsvCache.AddCacheForProject(project)
			}

			assert.Equal(t, test.wantCache, rsvCache.cache)
		})
	}
}

func TestReservationsCacheGetReservation(t *testing.T) {
	rsv := &gcereservation.Reservation{
		Name: "reservation-1",
		Zone: "https://www.googleapis.com/compute/v1/projects/project-1/zones/zone-1",
	}
	rsv2 := &gcereservation.Reservation{
		Name: "reservation-1",
		Zone: "https://www.googleapis.com/compute/v1/projects/project-1/zones/zone-2",
	}

	tests := map[string]struct {
		cache            map[string]map[string]map[string]*gcereservation.Reservation
		name             string
		project          string
		wantReservations []*gcereservation.Reservation
	}{
		"ReservationInCache": {
			cache: map[string]map[string]map[string]*gcereservation.Reservation{
				"project-1": {
					"reservation-1": {
						"zone-1": rsv,
					},
				},
			},
			name:             "reservation-1",
			project:          "project-1",
			wantReservations: []*gcereservation.Reservation{rsv},
		},
		"MultipleZonesInCache": {
			cache: map[string]map[string]map[string]*gcereservation.Reservation{
				"project-1": {
					"reservation-1": {
						"zone-1": rsv,
						"zone-2": rsv2,
					},
				},
			},
			name:             "reservation-1",
			project:          "project-1",
			wantReservations: []*gcereservation.Reservation{rsv, rsv2},
		},
		"ReservationNotInCache": {
			cache: map[string]map[string]map[string]*gcereservation.Reservation{
				"project-1": {
					"reservation-1": {
						"zone-1": rsv,
					},
				},
			},
			name:             "reservation-2",
			project:          "project-1",
			wantReservations: nil,
		},
		"ProjectNotInCache": {
			cache: map[string]map[string]map[string]*gcereservation.Reservation{
				"project-1": {
					"reservation-1": {
						"zone-1": rsv,
					},
				},
			},
			name:             "reservation-1",
			project:          "project-2",
			wantReservations: nil,
		},
	}

	for testName, test := range tests {
		test := test

		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			rsvCache := ReservationsCache{cache: test.cache}
			reservations := rsvCache.GetReservations(test.name, test.project)
			assert.ElementsMatch(t, test.wantReservations, reservations)
		})
	}
}

func TestMatchSpecificReservation(t *testing.T) {
	ssdProvider := localssdsize.NewSimpleLocalSSDProvider()
	defaultZone := "reservationZone"
	defaultMinCpuPlatform := "reservationMinCpuPlatform"
	defaultMachineFamily := "e2"
	defaultMachineType := "e2-standard-2"
	defaultAcceleratorType := "acc1"
	defaultAcceleratorCount := machinetypes.PhysicalGpuCount(4)
	defaultLocalSsdType := "NVME"
	defaultLocalSsdSize := 375
	defaultLocalSsdCount := 1
	nonDefaultMachineType := "n2-standard-2"
	nonDefaultMachineFamily := "n2"
	z3HighMem88 := "z3-highmem-88"
	z3Family := "z3"
	z3FixedLocalSsdCount := 12
	g2Standard4 := "g2-standard-4"

	tests := map[string]struct {
		reservation *gcereservation.Reservation
		rule        rules.Rule

		wantError error
	}{
		"AllMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				reservations.BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithGpuRule(&machinetypes.GpuRequest{Count: machinetypes.AllocatableGpuCount(defaultAcceleratorCount), PhysicalGPUCount: defaultAcceleratorCount, Config: machinetypes.GpuConfig{
					GpuType: defaultAcceleratorType,
				}}),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: nil,
		},
		"AllMatchWithMachineFamily": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				reservations.BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(&defaultMachineFamily),
				rules.WithGpuRule(&machinetypes.GpuRequest{Count: machinetypes.AllocatableGpuCount(defaultAcceleratorCount), PhysicalGPUCount: defaultAcceleratorCount, Config: machinetypes.GpuConfig{
					GpuType: defaultAcceleratorType,
				}}),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: nil,
		},
		"WithCorrectMachineFamily_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				reservations.BuildReservationAccelerators(defaultAcceleratorType, defaultAcceleratorCount),
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(&defaultMachineFamily),
				rules.WithGpuRule(&machinetypes.GpuRequest{Count: machinetypes.AllocatableGpuCount(defaultAcceleratorCount), PhysicalGPUCount: defaultAcceleratorCount, Config: machinetypes.GpuConfig{
					GpuType: defaultAcceleratorType,
				}}),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: nil,
		},
		"SameMachineType_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: nil,
		},
		"SameMachineFamily_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(&defaultMachineFamily),
			),

			wantError: nil,
		},
		"AnyReservation_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ false,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: errors.New("any affinity reservation cannot be consumed"),
		},
		"AggregateReservation_NoMatch": {
			reservation: reservations.BuildAggregateReservation(defaultZone),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: errors.New("any affinity reservation cannot be consumed"),
		},
		"NoTypeOrFamilySet_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(),

			wantError: errors.New("missing machineType and machineFamily, unable to define reservation compatibility"),
		},
		"DifferentMachineType_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&nonDefaultMachineType),
			),

			wantError: errors.New("machine type mismatch, requested n2-standard-2, reservation has e2-standard-2"),
		},
		"DifferentMachineFamily_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(&nonDefaultMachineFamily),
			),

			wantError: errors.New("machine family mismatch: requested n2, reservation has e2"),
		},
		"DifferentLocalSsdSize_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, 5000000),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: errors.New("local SSD mismatch, requested 375 GB NVME SSD, reservation has 5000000 GB NVME SSD"),
		},
		"DifferentLocalSsdType_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				reservations.BuildReservationLocalSSDs("SCSI", defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: errors.New("local SSD mismatch, requested 375 GB NVME SSD, but it's missing from reservation"),
		},
		"DifferentAcceleratorType_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				reservations.BuildReservationAccelerators("weird-accelerator", defaultAcceleratorCount),
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithGpuRule(&machinetypes.GpuRequest{Count: machinetypes.AllocatableGpuCount(defaultAcceleratorCount), PhysicalGPUCount: defaultAcceleratorCount, Config: machinetypes.GpuConfig{
					GpuType: defaultAcceleratorType,
				}}),
			),

			wantError: errors.New("accelerator mismatch, requested 4 chips of acc1, but it's missing from reservation"),
		},
		"DifferentAcceleratorCount_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				reservations.BuildReservationAccelerators(defaultAcceleratorType, 50000),
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithGpuRule(&machinetypes.GpuRequest{Count: machinetypes.AllocatableGpuCount(defaultAcceleratorCount), PhysicalGPUCount: defaultAcceleratorCount, Config: machinetypes.GpuConfig{
					GpuType: defaultAcceleratorType,
				}}),
			),

			wantError: errors.New("accelerator mismatch, requested 4 chips of acc1, reservation has 50000 chips of acc1"),
		},
		"UnsupportedReservatioLocalSSDType_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				reservations.BuildReservationLocalSSDs("UNSUPPORTED", defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
				rules.WithStorageRule(nil, nil, nil, &defaultLocalSsdCount),
			),

			wantError: errors.New("local SSD mismatch, requested 375 GB NVME SSD, but it's missing from reservation; reservation local SSD interface is not supported: UNSUPPORTED"),
		},
		"ArbitraryZone_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				"something",
				defaultMachineType,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: nil,
		},
		"ArbitraryMinCpuPlatform_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				"something",
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: nil,
		},
		"AcceleratorAvailableButNotClaimed_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				"something",
				reservations.BuildReservationAccelerators(defaultAcceleratorType, 50000),
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: nil,
		},
		"LocalSSDAvailableButNotClaimed_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				defaultMachineType,
				"something",
				nil,
				reservations.BuildReservationLocalSSDs("SCSI", defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&defaultMachineType),
			),

			wantError: nil,
		},
		"BlockModeOmittedCount_FixedLSSDMachine_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				z3HighMem88,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, z3FixedLocalSsdCount*defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&z3HighMem88),
				rules.WithLocalNvmeSsdBlockConfigRule(nil),
			),

			wantError: nil,
		},
		"MixedModeOmittedCountWithMachineFamily_FixedLSSDMachine_Match": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				z3HighMem88,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				reservations.BuildReservationLocalSSDs(defaultLocalSsdType, z3FixedLocalSsdCount*defaultLocalSsdSize),
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(&z3Family),
				rules.WithEphemeralStorageLocalSsdConfigRule(nil, ptr.To[int64](500)),
			),

			wantError: nil,
		},
		"BlockModeOmittedCount_ReservationWithoutLSSD_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				z3HighMem88,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&z3HighMem88),
				rules.WithLocalNvmeSsdBlockConfigRule(nil),
			),

			wantError: fmt.Errorf("local SSD mismatch, requested %d GB NVME SSD, but it's missing from reservation", z3FixedLocalSsdCount*defaultLocalSsdSize),
		},
		"BlockModeOmittedCount_SingleAllowedMachineWithoutLSSD_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				g2Standard4,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&g2Standard4),
				rules.WithLocalNvmeSsdBlockConfigRule(nil),
			),

			wantError: fmt.Errorf("local SSD mismatch: an explicit localSSDCount is required for %s", g2Standard4),
		},
		"EphemeralModeOmittedCount_SingleAllowedMachineWithoutLSSD_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				g2Standard4,
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineTypeRule(&g2Standard4),
				rules.WithEphemeralStorageLocalSsdConfigRule(nil, nil),
			),

			wantError: fmt.Errorf("local SSD mismatch: an explicit localSSDCount is required for %s", g2Standard4),
		},
		"BlockModeOmittedCountWithMachineFamily_ConfigurableMachineWithoutLSSD_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				"c3-standard-4",
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(ptr.To("c3")),
				rules.WithLocalNvmeSsdBlockConfigRule(nil),
			),

			wantError: errors.New("local SSD mismatch: an explicit localSSDCount is required for c3-standard-4"),
		},
		"EphemeralModeOmittedCountWithMachineFamily_ConfigurableMachineWithoutLSSD_NoMatch": {
			reservation: reservations.BuildReservation(
				"READY",
				/*specificReservationRequired=*/ true,
				defaultZone,
				"c3-standard-4",
				defaultMinCpuPlatform,
				/*accelerators=*/ nil,
				/*localSsds=*/ nil,
			),
			rule: rules.NewRule(
				rules.WithMachineFamilyRule(ptr.To("c3")),
				rules.WithEphemeralStorageLocalSsdConfigRule(nil, nil),
			),

			wantError: errors.New("local SSD mismatch: an explicit localSSDCount is required for c3-standard-4"),
		},
	}

	for testName, test := range tests {
		test := test

		t.Run(testName, func(t *testing.T) {
			t.Parallel()

			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			gotError := matchSpecificReservationOrError(provider, test.reservation, test.rule, ssdProvider)
			assert.Equal(t, test.wantError, gotError)
		})
	}
}

func TestMatchSpecificReservation_OmittedCountUnknownMachineType(t *testing.T) {
	unknownMachineType := "unknown-standard-4"
	reservation := reservations.BuildReservation(
		"READY",
		/*specificReservationRequired=*/ true,
		"reservationZone",
		unknownMachineType,
		"reservationMinCpuPlatform",
		/*accelerators=*/ nil,
		/*localSsds=*/ nil,
	)
	rule := rules.NewRule(
		rules.WithMachineTypeRule(&unknownMachineType),
		rules.WithLocalNvmeSsdBlockConfigRule(nil),
	)
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()

	gotError := matchSpecificReservationOrError(provider, reservation, rule, localssdsize.NewSimpleLocalSSDProvider())
	assert.ErrorContains(t, gotError, "unable to determine local SSD count for machine type unknown-standard-4")
}

func TestMatchAggregateReservation(t *testing.T) {
	tests := map[string]struct {
		reservation *gcereservation.Reservation
		rule        rules.Rule

		wantError error
	}{
		"MatchTypeAndCount": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 4,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 4, "2x2"),
			),

			wantError: nil,
		},
		"TypeMismatch": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 4,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV5LitePodsliceValue, 4, "2x2"),
			),

			wantError: errors.New("requested TPU accelerator {tpu-v5-lite-podslice, 2x2, 4}, but it's missing from reservation"),
		},
		"CountMismatch": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 4,
						},
					},
					ReservedResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 4,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 8, "2x2x2"),
			),

			wantError: errors.New("requested TPU accelerator {tpu-v4-podslice, 2x2x2, 8}, but it's missing from reservation"),
		},
		"AnyReservation_NoMatch": {
			reservation: &gcereservation.Reservation{
				Status: "READY",
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 4,
						},
					},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 4, "2x2"),
			),

			wantError: errors.New("any affinity reservation cannot be consumed"),
		},
		"NotAggregateReservation": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				SpecificReservation:         &gcereservation.SpecificReservation{},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 4, "2x2"),
			),

			wantError: errors.New("unable to match non-aggregate reservation"),
		},
		"MultihostRequiredSinglehostAvailable": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeServing,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 8, "2x2"),
			),

			wantError: errors.New("requested multihost TPU, reservation has singlehost"),
		},
		"SingleHostRequiredMultihostAvailable": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 8, "2x2x2"),
			),

			wantError: errors.New("requested singlehost TPU, reservation has multihost"),
		},
		"WorkloadTypeMatchingMultihost": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeBatch,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 2, "2x2"),
			),

			wantError: nil,
		},
		"WorkloadTypeMatchingSinglehost": {
			reservation: &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					AvailableResources: []gcereservation.AcceleratorResource{
						{
							AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/ct4p",
							AcceleratorCount: 8,
						},
					},
					WorkloadType: tpu.WorkloadTypeServing,
				},
			},
			rule: rules.NewRule(
				rules.WithTpuRule(labels.TpuV4PodsliceValue, 8, "2x2x2"),
			),

			wantError: nil,
		},
	}

	for testName, test := range tests {
		test := test

		t.Run(testName, func(t *testing.T) {
			t.Parallel()
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()
			gotError := matchAggregateReservationOrError(provider, test.reservation, test.rule)
			assert.Equal(t, test.wantError, gotError)
		})
	}
}

func TestMatchAggregateReservation_RuleMachineType(t *testing.T) {
	// tpu9t stands for a family that has both VM and bare metal machine types.
	mcp, err := machinetypes.NewTestMachineConfigProvider(&mcv1.MachineFamily{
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
	})
	if err != nil {
		t.Fatalf("NewTestMachineConfigProvider(%q) unexpected error = %v", "tpu9t", err)
	}
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineConfigProvider(mcp).
		Build()

	tests := []struct {
		name        string
		machineType string
		accelerator string
		wantErr     bool
	}{
		{name: "no_machine_type_matches_vm_accelerator", accelerator: "tpu9t"},
		{name: "no_machine_type_matches_metal_accelerator", accelerator: "tpu9t-metal"},
		{name: "metal_machine_type_matches_metal_accelerator", machineType: "tpu9t-standard-2t-metal", accelerator: "tpu9t-metal"},
		{name: "metal_machine_type_rejects_vm_accelerator", machineType: "tpu9t-standard-2t-metal", accelerator: "tpu9t", wantErr: true},
		{name: "vm_machine_type_matches_vm_accelerator", machineType: "tpu9t-standard-2t", accelerator: "tpu9t"},
		{name: "vm_machine_type_rejects_metal_accelerator", machineType: "tpu9t-standard-2t", accelerator: "tpu9t-metal", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rsv := &gcereservation.Reservation{
				Status:                      "READY",
				SpecificReservationRequired: true,
				AggregateReservation: &gcereservation.AggregateReservation{
					ReservedResources: []gcereservation.AcceleratorResource{{
						AcceleratorType:  "projects/whatever/zones/us-central2-b/acceleratorTypes/" + tc.accelerator,
						AcceleratorCount: 64,
					}},
					WorkloadType: tpu.WorkloadTypeUnspecified,
				},
			}
			ruleOptions := []rules.RuleOption{rules.WithTpuRule("tpu9t", 2, "4x8x1")}
			if tc.machineType != "" {
				ruleOptions = append(ruleOptions, rules.WithMachineTypeRule(&tc.machineType))
			}

			err := matchAggregateReservationOrError(provider, rsv, rules.NewRule(ruleOptions...))

			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("matchAggregateReservationOrError(machineType=%q, accelerator=%q) error = %v, want error presence = %t", tc.machineType, tc.accelerator, err, tc.wantErr)
			}
		})
	}
}

func TestMatchReservationBlock(t *testing.T) {
	testCases := []struct {
		name      string
		blockName string
		blocks    []*gceclient.GceReservationBlock
		wantMatch bool
	}{
		{
			name:      "Matching reservation block",
			blockName: "rb1",
			blocks: []*gceclient.GceReservationBlock{
				{
					Name: "rb1",
				},
				{
					Name: "rb2",
				},
			},
			wantMatch: true,
		},
		{
			name:      "No matching reservation block",
			blockName: "rb0",
			blocks: []*gceclient.GceReservationBlock{
				{
					Name: "rb1",
				},
				{
					Name: "rb2",
				},
			},
			wantMatch: false,
		},
		{
			name:      "Empty blocks",
			blockName: "rb1",
			blocks:    nil,
			wantMatch: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotMatch := matchReservationBlock(tc.blockName, tc.blocks)
			assert.Equal(t, tc.wantMatch, gotMatch)
		})
	}

}
