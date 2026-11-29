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

package flexadvisor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	container "google.golang.org/api/container/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/klog/v2"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/api"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/utils/ptr"
	"k8s.io/utils/set"
)

func WithMaxInstanceConfigs(max int) generatorOption {
	return func(g *instanceConfigGenerator) {
		g.maxInstanceConfigs = max
	}
}

type mockInstanceConfigCloudProvider struct {
	mu                                 sync.Mutex
	autoprovisioningLocations          []string
	gkeMigs                            []*gke.GkeMig
	defaultMachineFamily               machinetypes.MachineFamily
	availableByDefault                 bool
	machineTypes                       map[string]set.Set[string]
	autopilotEnabled                   bool
	extendedFallbacksEnabled           bool
	resizableVmEnabledInAutopilot      map[string]bool
	resizableVmWithinPodFamilyEnabled  map[string]bool
	e4PrioritizationEnabledInAutopilot bool
	getMachineTypeCallsQty             int
}

func (m *mockInstanceConfigCloudProvider) GetAutoprovisioningLocations() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.autoprovisioningLocations
}

func (m *mockInstanceConfigCloudProvider) GetGkeMigs() []*gke.GkeMig {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gkeMigs
}

func (m *mockInstanceConfigCloudProvider) ExistingMigsInNodePool(nodePoolName string) []*gke.GkeMig {
	m.mu.Lock()
	defer m.mu.Unlock()
	var result []*gke.GkeMig
	for _, mig := range m.gkeMigs {
		if mig.NodePoolName() == nodePoolName {
			result = append(result, mig)
		}
	}
	return result
}

func (m *mockInstanceConfigCloudProvider) GetAutoprovisioningDefaultFamily() machinetypes.MachineFamily {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.defaultMachineFamily
}

func (m *mockInstanceConfigCloudProvider) GetMachineType(machineType string, zone string) (gce.MachineType, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.getMachineTypeCallsQty++
	// Real GKE GetMachineType synthesizes custom types without checking zones.
	if gce.IsCustomMachine(machineType) {
		return gce.NewCustomMachineType(machineType)
	}
	if m.availableByDefault {
		return gce.MachineType{}, nil
	}

	zones, found := m.machineTypes[machineType]
	if !found {
		return gce.MachineType{}, fmt.Errorf("machine type: %s not found in zone: %s", machineType, zone)
	}
	if zones.HasAny(zone) {
		return gce.MachineType{}, nil
	}
	return gce.MachineType{}, fmt.Errorf("machine type: %s not found in zone: %s", machineType, zone)
}

func (m *mockInstanceConfigCloudProvider) MachineConfigProvider() *machinetypes.MachineConfigProvider {
	return machinetypes.NewMachineConfigProvider(nil)
}

func (m *mockInstanceConfigCloudProvider) SelfService() *selfservice.Registry {
	return selfservice.NewRegistry(nil)
}

func (m *mockInstanceConfigCloudProvider) GetClusterInfo() (projectId, location, clusterName string) {
	return "project1", "us-central1", "cluster1"
}

func (m *mockInstanceConfigCloudProvider) IsAutopilotEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.autopilotEnabled
}

func (m *mockInstanceConfigCloudProvider) IsExtendedFallbacksEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.extendedFallbacksEnabled
}

func (m *mockInstanceConfigCloudProvider) IsResizableVmEnabledInAutopilot(machineFamily string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resizableVmEnabledInAutopilot[machineFamily]
}

func (m *mockInstanceConfigCloudProvider) IsResizableVmWithinPodFamilyEnabled(machineFamily string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.resizableVmWithinPodFamilyEnabled[machineFamily]
}

func (m *mockInstanceConfigCloudProvider) IsE4PrioritizationEnabledInAutopilot() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.e4PrioritizationEnabledInAutopilot
}

func (m *mockInstanceConfigCloudProvider) GetAIZones() ([]string, error) {
	panic("not implemented")
}
func (m *mockInstanceConfigCloudProvider) GetStandardZones() ([]string, error) {
	panic("not implemented")
}
func (m *mockInstanceConfigCloudProvider) TrimLocationsForMachineConfig(locations []string, machineType string, acceleratorConfig *container.AcceleratorConfig, minCpuPlatform string, diskType string) []string {
	panic("not implemented")
}

type mockProviderOption func(*mockInstanceConfigCloudProvider)

func withAutopilotEnabled(enabled bool) mockProviderOption {
	return func(m *mockInstanceConfigCloudProvider) {
		m.autopilotEnabled = enabled
	}
}

func withExtendedFallbacksEnabled(enabled bool) mockProviderOption {
	return func(m *mockInstanceConfigCloudProvider) {
		m.extendedFallbacksEnabled = enabled
	}
}

func newMockInstanceConfigCloudProvider(autoprovisioningLocations []string, gkeMigs []*gke.GkeMig, defaultMachineFamily machinetypes.MachineFamily, availableByDefault bool, machineTypes map[string]set.Set[string], opts ...mockProviderOption) *mockInstanceConfigCloudProvider {
	m := &mockInstanceConfigCloudProvider{
		autoprovisioningLocations: autoprovisioningLocations,
		gkeMigs:                   gkeMigs,
		defaultMachineFamily:      defaultMachineFamily,
		availableByDefault:        availableByDefault,
		machineTypes:              machineTypes,
		resizableVmWithinPodFamilyEnabled: map[string]bool{
			machinetypes.E4.Name(): true,
			machinetypes.EK.Name(): true,
		},
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func TestGenerateInstanceConfigs(t *testing.T) {
	// register custom PCC for testing
	machinetypes.RegisterComputeClass(
		machinetypes.NewTestPredefinedComputeClass(
			"test-pcc",
			[]machinetypes.MachineFamily{machinetypes.A4},
			false,
			false,
		),
	)

	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					// default machine
					MachineType: ptr.To("e2-standard-4"),
				},
				{
					// non default
					MachineType: ptr.To("e4a-standard-8"),
				},
				{
					// gpu machine
					MachineType: ptr.To("g2-standard-12"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	crd2 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd2",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					Nodepools: []string{"node-pool1", "node-pool2"},
				},
				{
					Gpu: &v1.GPU{
						Type:  "nvidia-b200",
						Count: 8,
					},
					Spot: ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	crd3 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd3",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("machine-type-unknown"),
				},
				{
					MachineType: ptr.To("g2-standard-12"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	cccMrd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ccc-mrd-1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
				{
					MachineType:           ptr.To("e2-standard-2"),
					MaxRunDurationSeconds: ptr.To(int(3600)),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	cccDws1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ccc-dws-1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					FlexStart:   &v1.FlexStart{Enabled: true},
				},
				{
					MachineType:           ptr.To("e2-standard-2"),
					MaxRunDurationSeconds: ptr.To(int(3600)),
					FlexStart:             &v1.FlexStart{Enabled: true},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	cccTpu1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ccc-tpu-1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					Tpu: &v1.TPU{
						Type:     gkelabels.TpuV4LiteDeviceValue,
						Topology: "2x2x2",
					},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	cccTpuWithDws1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "ccc-tpu-2",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					Tpu: &v1.TPU{
						Type:     gkelabels.TpuV4LiteDeviceValue,
						Topology: "2x2x2",
					},
				},
				{
					MachineType: ptr.To("tpu7x-standard-1t"),
					FlexStart: &v1.FlexStart{
						Enabled: true,
					},
					Tpu: &v1.TPU{
						Type:     gkelabels.Tpu7xValue,
						Topology: "2x2x2",
					},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	mig1 := gke.NewTestGkeMigBuilder().SetNodePoolName("node-pool1").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "n2-standard-2", Spot: true}).Build()
	mig2 := gke.NewTestGkeMigBuilder().SetNodePoolName("node-pool2").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "a2-highgpu-1g", Spot: false, Accelerators: []*container.AcceleratorConfig{{AcceleratorType: "nvidia-tesla-a100", AcceleratorCount: 1}}}).Build()

	testCases := map[string]struct {
		flexibilityScopeKey string
		crd                 crd.CRD
		wantInstanceConfigs map[string]*api.InstanceConfig
		wantErrs            []error
		enabledFeatures     []string
		disabledFeatures    []string
		autopilotEnabled    bool
	}{
		"machine type rules": {
			flexibilityScopeKey: "crd1",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("e2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("e4a-standard-8", "", 0, 2, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("g2-standard-12", "nvidia-l4", 1, 3, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
		"1st rule: specifies node pools, 2nd rule: specifies gpu config": {
			flexibilityScopeKey: "crd2",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c")),
				api.NewInstanceConfigWithZones("a2-highgpu-1g", "nvidia-tesla-a100", 1, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c")),
				api.NewInstanceConfigWithZones("a4-highgpu-8g", "nvidia-b200", 8, 2, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("a4-highgpu-8g-nolssd", "nvidia-b200", 8, 2, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
		"crd not found": {
			flexibilityScopeKey: "crd-unknown",
			wantInstanceConfigs: map[string]*api.InstanceConfig{},
			wantErrs:            []error{fmt.Errorf("failed to get CRD for flexibilityScopeKey \"crd-unknown\": %w", fmt.Errorf("crd doesnt exist"))},
		},
		"1st rule: specifies an invalid machine type, 2nd rule: specifies a valid machine type": {
			flexibilityScopeKey: "crd3",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("g2-standard-12", "nvidia-l4", 1, 2, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{fmt.Errorf("error when generating instance configs: machine type not found for machine-type-unknown")},
		},
		"DWS - FlexAdvisorDWS disabled - non-DWS MRD rules - generates configs without MRD": {
			flexibilityScopeKey: "ccc-mrd-1",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("e2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
		"DWS - FlexAdvisorDWS disabled, DWS rule - doesn't create configs": {
			flexibilityScopeKey: "ccc-dws-1",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{}),
			wantErrs:            []error{},
		},
		"DWS - FlexAdvisorDWS enabled, non-DWS MRD rules - generated configs have MRD": {
			flexibilityScopeKey: "ccc-mrd-1",
			enabledFeatures:     []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("e2-standard-2", "", 0, 1, instanceavailability.Standard, "", set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("e2-standard-2", "", 0, 1, instanceavailability.Standard, "3600", set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
		"DWS - FlexAdvisorDWS enabled, DWS rules - generated configs have MRD": {
			flexibilityScopeKey: "ccc-dws-1",
			enabledFeatures:     []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("e2-standard-2", "", 0, 1, instanceavailability.FlexStart, "604800", set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("e2-standard-2", "", 0, 1, instanceavailability.FlexStart, "3600", set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
		"TPU - FlexAdvisorTPU disabled - TPU rules - doesnt include tpu fields": {
			flexibilityScopeKey: "ccc-tpu-1",
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{}),
			wantErrs:            []error{fmt.Errorf("error when generating instance configs: tpu rules are not supported")},
		},
		"TPU - FlexAdvisorTPU enabled but version flag off - TPU rules - doesnt include tpu fields": {
			flexibilityScopeKey: "ccc-tpu-1",
			enabledFeatures:     []string{experiments.FlexAdvisorTPUEnabledFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{}),
			wantErrs:            []error{fmt.Errorf("error when generating instance configs: tpu rules are not supported")},
		},
		"TPU - FlexAdvisorTPU enabled - TPU & DWS rules - generates TPU rules, skips DWS rules": {
			flexibilityScopeKey: "ccc-tpu-2",
			enabledFeatures:     []string{experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("ct4l-hightpu-4t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
			}),
		},
		"TPU -  FlexAdvisorDWS & FlexAdvisorTPU enabled  - TPU & DWS rules - generates DWS & TPU rules": {
			flexibilityScopeKey: "ccc-tpu-2",
			enabledFeatures:     []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag, experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("ct4l-hightpu-4t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
				api.NewInstanceConfigWithZones("tpu7x-standard-1t", "", 0, 6, instanceavailability.FlexStart, "604800", set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
			}),
		},
		"TPU - FlexAdvisorTPU enabled - tpuType set - generates tpu configs for all matching machine types": {
			flexibilityScopeKey: "test-ccc",
			crd: ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-ccc",
				},
				Spec: v1.ComputeClassSpec{
					Priorities: []v1.Priority{
						{
							Tpu: &v1.TPU{
								Type: gkelabels.TpuV5LitePodsliceValue,
							},
						},
						{
							Tpu: &v1.TPU{
								Type: gkelabels.TpuV5LitePodsliceValue,
								// tpuType can match multiple machine types, count limits it to ones with matching count
								Count: 4,
							},
						},
						{
							Tpu: &v1.TPU{
								Type: gkelabels.TpuV5LitePodsliceValue,
								// tpuType can match multiple machine types, count limits it to ones with matching count
								Count:    8,
								Topology: "2x2x2",
							},
						},
					},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil),
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag, experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("ct5lp-hightpu-1t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("ct5lp-hightpu-4t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("ct5lp-hightpu-8t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),

				api.NewInstanceConfigWithZones("ct5lp-hightpu-4t", "", 0, 2, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),

				api.NewInstanceConfigWithZones("ct5lp-hightpu-8t", "", 0, 3, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
			}),
		},
		"TPU - FlexAdvisorTPU enabled - tpuType & tpuTopology set - generates tpu configs": {
			flexibilityScopeKey: "test-ccc",
			crd: ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-ccc",
				},
				Spec: v1.ComputeClassSpec{
					Priorities: []v1.Priority{
						{
							Tpu: &v1.TPU{
								Type:     gkelabels.TpuV4LiteDeviceValue,
								Topology: "2x2x2",
							},
						},
					},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil),
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag, experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("ct4l-hightpu-4t", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
			}),
		},
		"TPU - FlexAdvisorTPU enabled - machineType & tpuType & tpuTopology set - generates tpu configs with topology": {
			flexibilityScopeKey: "test-ccc",
			crd: ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-ccc",
				},
				Spec: v1.ComputeClassSpec{
					Priorities: []v1.Priority{
						{
							MachineType: ptr.To("tpu7x-standard-1t"),
							Tpu: &v1.TPU{
								Type:     gkelabels.Tpu7xValue,
								Topology: "2x2x2",
							},
						},
					},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil),
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag, experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("tpu7x-standard-1t", "", 0, 3, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c"), api.WithWorkloadPolicies(api.WorkloadPolicies{AcceleratorTopology: "2x2x2"})),
			}),
		},
		"TPU - FlexAdvisorTPU enabled - tpu machineType set - generates machineType config, without topology": {
			flexibilityScopeKey: "test-ccc",
			crd: ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-ccc",
				},
				Spec: v1.ComputeClassSpec{
					Priorities: []v1.Priority{
						{
							MachineType: ptr.To("tpu7x-standard-1t"),
						},
					},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil),
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag, experiments.FlexAdvisorTPUEnabledFlag, experiments.FlexAdvisorTPUMinCAVersionFlag},
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("tpu7x-standard-1t", "", 0, 3, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
		},
		"PCC - FlexAdvisorPCC disabled - doesnt generate configs": {
			flexibilityScopeKey: "test-pcc",
			disabledFeatures: []string{
				experiments.FlexAdvisorPCCSupportEnabledFlag,
			},
			wantErrs: []error{fmt.Errorf("predefined compute class \"test-pcc\" is not supported: FlexAdvisorPCCSupport is disabled")},
		},
		"PCC - FlexAdvisorPCC enabled, standard cluster - doesnt generate configs": {
			flexibilityScopeKey: "test-pcc",
			wantErrs:            []error{fmt.Errorf("predefined compute classes are only available in Autopilot clusters")},
		},
		"PCC - FlexAdvisorPCC enabled, autopilot cluster - generates configs": {
			flexibilityScopeKey: "test-pcc",
			autopilotEnabled:    true,
			wantInstanceConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("a4-highgpu-8g", "nvidia-b200", 8, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("a4-highgpu-8g", "nvidia-b200", 8, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("a4-highgpu-8g-nolssd", "nvidia-b200", 8, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("a4-highgpu-8g-nolssd", "nvidia-b200", 8, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New[string]("us-west1-a", "us-west1-b", "us-west1-c")),
			}),
			wantErrs: []error{},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			availableCrds := []crd.CRD{
				crd1,
				crd2,
				crd3,
				cccMrd1,
				cccDws1,
				cccTpu1,
				cccTpuWithDws1,
			}
			if tc.crd != nil {
				availableCrds = append(availableCrds, tc.crd)
			}
			boolFlags := map[string]bool{}
			for _, f := range tc.enabledFeatures {
				boolFlags[f] = true
			}
			for _, f := range tc.disabledFeatures {
				boolFlags[f] = false
			}
			optionsTracker := optstracking.TestOptionsTracker(
				options.AutoscalingOptions{},
				gkeclient.Cluster{},
				experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, map[string]string{}),
			)
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a", "us-west1-b", "us-west1-c"},
				[]*gke.GkeMig{mig1, mig2},
				machinetypes.E2,
				true,
				nil,
				withAutopilotEnabled(tc.autopilotEnabled),
			)
			g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister(availableCrds), provider, optionsTracker)
			generated, errs := g.generateInstanceConfigs(tc.flexibilityScopeKey)
			var configs map[string]*api.InstanceConfig
			if generated != nil {
				configs = generated.Configs
			}
			compareInstanceConfigMaps(t, tc.wantInstanceConfigs, configs)
			assert.ElementsMatch(t, tc.wantErrs, errs)
		})
	}
}

func testInstanceConfigMap(configs []*api.InstanceConfig) map[string]*api.InstanceConfig {
	configMap := make(map[string]*api.InstanceConfig)
	for _, config := range configs {
		configMap[config.Signature()] = config
	}
	return configMap
}

func TestGenerateInstanceConfigs_ComputeClassNotOwned(t *testing.T) {
	solverComputeClass := crd.NewTestCrd(
		crd.WithName("solver-ccc"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithAnnotations(map[string]string{options.AutoscalerNameAnnotation: options.SolverAutoscalerName}),
	)
	allComputeClasses := lister.NewMockCrdListerWithLabel([]crd.CRD{solverComputeClass}, gkelabels.ComputeClassLabel)
	standardCALister := lister.NewFilteredCccLister(allComputeClasses, []string{options.StandardAutoscalerName})
	cloudProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
	optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
	generator := NewInstanceConfigGenerator(context.Background(), standardCALister, cloudProvider, optionsTracker)

	generated, errs := generator.generateInstanceConfigs("solver-ccc")

	assert.Nil(t, generated)
	if assert.Len(t, errs, 1) {
		assert.ErrorContains(t, errs[0], "not owned by this autoscaler instance")
	}
}

func TestGenerateInstanceConfigs_PodFamily_ExtendedFallbacks(t *testing.T) {
	optionsTracker := optstracking.EmptyTestOptionsTracker()
	gpCcc := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gp-ccc",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					PodFamily: ptr.To("general-purpose"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), optionsTracker)

	testCases := map[string]struct {
		extendedFallbacksEnabled bool
		wantFamiliesPresent      []string
		wantFamiliesAbsent       []string
	}{
		"extended fallbacks enabled generates keys for fallback families": {
			extendedFallbacksEnabled: true,
			wantFamiliesPresent:      []string{"e2", "e4", "n4", "n4d", "n2", "n2d", "n1", "c4", "c4d"},
			wantFamiliesAbsent:       nil,
		},
		"extended fallbacks disabled does not generate keys for fallback families": {
			extendedFallbacksEnabled: false,
			wantFamiliesPresent:      []string{"e2", "e4"},
			wantFamiliesAbsent:       []string{"n4", "n4d", "n2", "n2d", "n1", "c4", "c4d"},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(
				options.AutoscalingOptions{},
				gkeclient.Cluster{},
				experiments.NewMockManager(),
			)
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a", "us-west1-b"},
				nil,
				machinetypes.E2,
				true,
				nil,
				withExtendedFallbacksEnabled(tc.extendedFallbacksEnabled),
			)
			g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{gpCcc}), provider, optionsTracker, WithMaxInstanceConfigs(1000))
			generated, errs := g.generateInstanceConfigs("gp-ccc")
			assert.Empty(t, errs)
			assert.NotNil(t, generated)

			familiesFound := make(map[string]bool)
			for _, config := range generated.Configs {
				family, err := provider.MachineConfigProvider().GetMachineFamilyFromMachineName(config.MachineType())
				if assert.NoError(t, err) {
					familiesFound[family.Name()] = true
				}
			}

			for _, wantFamily := range tc.wantFamiliesPresent {
				assert.True(t, familiesFound[wantFamily], "expected machine family %q to be present in generated configs", wantFamily)
			}
			for _, wantAbsentFamily := range tc.wantFamiliesAbsent {
				assert.False(t, familiesFound[wantAbsentFamily], "expected machine family %q to NOT be present in generated configs", wantAbsentFamily)
			}
		})
	}
}

func TestDeriveMachineConfigsFromRule(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider(nil, nil, machinetypes.A4X, true, nil)
	rank := 1
	testCases := map[string]struct {
		rule                rules.Rule
		wantInstanceConfigs []*api.InstanceConfig
		wantErr             error
	}{
		"rule specifies machine type": {
			rule:                rules.NewRule(rules.WithMachineTypeRule(ptr.To("a4-highgpu-8g"))),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration)},
		},
		"GPU type is specified but machine family/families is/are not specified": {
			rule: rules.NewRule(rules.WithGpuRule(&machinetypes.GpuRequest{
				Config: machinetypes.GpuConfig{
					GpuType: "nvidia-b200",
				},
				Count:            8,
				PhysicalGPUCount: 8,
			})),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4-highgpu-8g-nolssd", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule specifies machine family": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("a4"))),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4-highgpu-8g-nolssd", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule specifies a5x machine family": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("a5x"))),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a5x-highgpu-4g-metal", "nvidia-vr200", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a5x-highgpu-4g-metal-nolssd", "nvidia-vr200", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule does not specify machine family": {
			rule: rules.NewRule(),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a4x-highgpu-4g", "nvidia-gb200", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4x-highgpu-4g-nolssd", "nvidia-gb200", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4x-maxgpu-4g-metal", "nvidia-gb300", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"machine family not found": {
			rule:                rules.NewRule(rules.WithMachineFamilyRule(ptr.To("unknown-machine-family"))),
			wantInstanceConfigs: []*api.InstanceConfig{},
			wantErr:             fmt.Errorf("machine family not found unsupported machine family \"unknown-machine-family\""),
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			configs, err := g.deriveMachineConfigsFromRule(tc.rule, rank)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
			assert.Equal(t, tc.wantErr, err)
		})
	}
}

func TestDeriveMachineConfigsFromRule_MinCpuPlatform(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider(nil, nil, machinetypes.M1, true, nil)
	rank := 1
	intelSkylakeName := "Intel Skylake"
	intelBroadwellName := "Intel Broadwell"

	testCases := map[string]struct {
		rule                rules.Rule
		wantInstanceConfigs []*api.InstanceConfig
		wantErr             error
		boolFlags           map[string]bool
	}{
		"rule does not specify minCpuPlatform": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("m1"))),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("m1-ultramem-40", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-80", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-160", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-megamem-96", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule specifies invalid minCpuPlatform": {
			rule:                rules.NewRule(rules.WithMachineFamilyRule(ptr.To("m1")), rules.WithMinCpuPlatformRule(ptr.To("not-a-valid-platform"))),
			wantInstanceConfigs: []*api.InstanceConfig{},
			wantErr:             fmt.Errorf("unknown CPU platform \"not-a-valid-platform\""),
		},
		"rule specifies minCpuPlatform Intel Skylake": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("m1")), rules.WithMinCpuPlatformRule(&intelSkylakeName)),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("m1-megamem-96", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule specifies minCpuPlatform Intel Broadwell": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("m1")), rules.WithMinCpuPlatformRule(&intelBroadwellName)),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("m1-ultramem-40", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-80", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-160", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"MinCpuPlatform disabled - ignores minCpuPlatform, derives all m1": {
			rule: rules.NewRule(rules.WithMachineFamilyRule(ptr.To("m1")), rules.WithMinCpuPlatformRule(ptr.To("not-a-valid-platform"))),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("m1-ultramem-40", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-80", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-ultramem-160", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("m1-megamem-96", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			boolFlags: map[string]bool{
				experiments.FlexAdvisorMinCpuPlatformEnabledFlag: false,
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			configs, err := g.deriveMachineConfigsFromRule(tc.rule, rank)

			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))

			if tc.wantErr != nil {
				assert.NotNil(t, err)
				assert.Contains(t, err.Error(), tc.wantErr.Error())
			} else {
				assert.Nil(t, err)
			}
		})
	}

}

func TestExpandConfigsByProvisioningMode(t *testing.T) {
	testCases := map[string]struct {
		rule                rules.Rule
		instanceConfigs     []*api.InstanceConfig
		wantInstanceConfigs []*api.InstanceConfig
		enabledFeatures     []string
	}{
		"rule specifies spot": {
			rule: rules.NewRule(rules.WithSpotRule(ptr.To(true))),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
		},
		"rule does not specify spot": {
			rule: rules.NewRule(),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"rule specifies spot false": {
			rule: rules.NewRule(rules.WithSpotRule(ptr.To(false))),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"DWS - FlexAdvisorDWS disabled - doesn't generate DWS machines": {
			rule: rules.NewRule(rules.WithFlexStartRule(true, nil)),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: nil,
		},
		"DWS - FlexAdvisorDWS enabled - creates DWS machines": {
			rule:            rules.NewRule(rules.WithFlexStartRule(true, nil), rules.WithMaxRunDurationRule(ptr.To(3600))),
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				// expandConfigsByProvisioningMode sets all MRD values on DWS machines to default 7 days. Only later in expandConfigsByMaxRunDuration that value is overwritten by rule's MRD value.
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, "604800"),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.FlexStart, "604800"),
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager(tc.enabledFeatures...))
			g := NewInstanceConfigGenerator(context.Background(), nil, &mockInstanceConfigCloudProvider{}, optionsTracker)
			configs := g.expandConfigsByProvisioningMode(tc.rule, tc.instanceConfigs)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
		})
	}
}

func TestExpandConfigsByMaxRunDuration(t *testing.T) {
	testCases := map[string]struct {
		enabledFeatures     []string
		rule                rules.Rule
		instanceConfigs     []*api.InstanceConfig
		wantInstanceConfigs []*api.InstanceConfig
	}{
		"FlexAdvisorDWS disabled - doesn't add MaxRunDuration values": {
			enabledFeatures: nil,
			rule:            rules.NewRule(rules.WithMaxRunDurationRule(ptr.To(3600))),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"FlexAdvisorDWS enabled - rule without MRD, does nothing": {
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			rule:            rules.NewRule(),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, api.EmptyMaxRunDuration),
			},
		},
		"FlexAdvisorDWS enabled - adds MaxRunDuration values from rules, overwrites existing values": {
			enabledFeatures: []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			rule:            rules.NewRule(rules.WithMaxRunDurationRule(ptr.To(3600))),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, "7200"),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, "7200"),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Standard, "3600"),
				api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, "3600"),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, "3600"),
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.FlexStart, "3600"),
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager(tc.enabledFeatures...))
			g := NewInstanceConfigGenerator(context.Background(), nil, &mockInstanceConfigCloudProvider{}, optionsTracker)
			configs := g.expandConfigsByMaxRunDuration(tc.rule, tc.instanceConfigs)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
		})
	}
}

func TestAssignZonesToConfigs(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b", "us-west1-c"}, nil, machinetypes.E2, false, map[string]set.Set[string]{
		"n2-standard-2": set.New("us-central1-a", "us-central1-b", "us-central1-c", "us-west1-a", "us-west1-b", "us-west1-c", "us-central1-ai1a"),
		"n2-standard-4": set.New("us-central1-a", "us-central1-b", "us-central1-c", "us-west1-a", "us-west1-b", "us-west1-c"),
	})
	testCases := map[string]struct {
		rule                rules.Rule
		instanceConfigs     []*api.InstanceConfig
		wantInstanceConfigs []*api.InstanceConfig
		wantErrors          []error
		zoneTypesEnabled    bool
		boolFlags           map[string]bool
	}{
		"rule specifies zones": {
			rule: rules.NewRule(rules.WithLocationRule([]string{"us-central1-a", "us-central1-b", "us-central1-c"})),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c")),
				api.NewInstanceConfigWithZones("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c")),
			},
		},
		"rule specifies zone types": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"STANDARD", "AI"}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				[]string{"us-central1-ai1a"},
				nil,
			))),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-ai1a")),
			},
		},
		"rule specifies zone types with overlapping zones": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"STANDARD", "CLUSTER_DEFAULT"}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				nil,
				[]string{"us-central1-a", "us-central1-ai1a"},
			))),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-ai1a")),
			},
		},
		"rule specifies AI zone type - generates only AI zones": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"AI"}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				[]string{"us-central1-ai1a"},
				[]string{"us-central1-a", "us-central1-ai1a"},
			))),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-ai1a")),
			},
		},
		"rule with empty zone types - defaults to GetAutoprovisioningLocations": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				[]string{"us-central1-ai1a"},
				[]string{"us-central1-a", "us-central1-ai1a"},
			))),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			},
		},
		"zonetypes disabled, defaults to zones not specified": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"STANDARD"}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				nil,
				nil,
			))),
			zoneTypesEnabled: false,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag: false,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			},
		},
		"rule specifies zone types, zoneTypes return error - falls back to autoprovisioning locations": {
			rule: func() rules.Rule {
				p := crd.TestDataProvider(nil, nil, nil)
				p.SetStandardError(fmt.Errorf("standard error"))
				return rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"STANDARD"}, p))
			}(),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag:      true,
				experiments.FlexAdvisorZoneTypesMinCAVersionFlag: true,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			},
		},
		"rule specifies zone types, FlexAdvisorZoneTypes disabled - defaults to zones not specified": {
			rule: rules.NewRule(rules.WithLocationZoneTypesRule([]v1.ZoneType{"STANDARD"}, crd.TestDataProvider(
				[]string{"us-central1-a", "us-central1-b"},
				nil,
				nil,
			))),
			zoneTypesEnabled: true,
			boolFlags: map[string]bool{
				experiments.FlexAdvisorZoneTypesEnabledFlag: false,
			},
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			},
		},
		"rule does not specify zones": {
			rule: rules.NewRule(),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
				api.NewInstanceConfigWithZones("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b", "us-west1-c")),
			},
		},
		"unsupported machineType, zone combination": {
			rule: rules.NewRule(rules.WithLocationRule([]string{"us-central1-a", "us-central1-b", "us-central1-x"})),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n2-standard-4", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b")),
				api.NewInstanceConfigWithZones("n2-standard-4", "", 0, 12, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b")),
			},
		},
		"unsupported machineType in all targeted zones": {
			rule: rules.NewRule(rules.WithLocationRule([]string{"us-central1-a", "us-central1-b"})),
			instanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("tpu7-standard-1t", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration),
			},
			wantInstanceConfigs: []*api.InstanceConfig{},
			wantErrors: []error{
				fmt.Errorf("machineType=tpu7-standard-1t was removed due to not being available in any of the zones"),
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{
				InternalOptions: options.InternalOptions{
					ZoneTypesEnabled: tc.zoneTypesEnabled,
				},
			}, gkeclient.Cluster{}, manager)
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			configs, errs := g.assignZonesToConfigs(tc.rule, tc.instanceConfigs)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
			if len(tc.wantErrors) > 0 || len(errs) > 0 {
				assert.Equal(t, len(tc.wantErrors), len(errs))
				var wantErrMsgs, gotErrMsgs []string
				for _, err := range tc.wantErrors {
					wantErrMsgs = append(wantErrMsgs, err.Error())
				}
				for _, err := range errs {
					gotErrMsgs = append(gotErrMsgs, err.Error())
				}
				assert.ElementsMatch(t, wantErrMsgs, gotErrMsgs)
			}
		})
	}
}

func TestInstanceConfigsForNodePools(t *testing.T) {
	rank := 1
	mig1 := gke.NewTestGkeMigBuilder().SetNodePoolName("node-pool1").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "n2-standard-2", Spot: true}).Build()
	mig2 := gke.NewTestGkeMigBuilder().SetNodePoolName("node-pool2").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "a2-highgpu-1g", Spot: false, Accelerators: []*container.AcceleratorConfig{{AcceleratorType: "nvidia-tesla-a100", AcceleratorCount: 1}}}).Build()
	mig3 := gke.NewTestGkeMigBuilder().SetNodePoolName("node-pool3").Build()
	dwsMig := gke.NewTestGkeMigBuilder().SetNodePoolName("dws-pool").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "e2-standard-2", FlexStart: true}).Build()
	dwsMigWithMRD := gke.NewTestGkeMigBuilder().SetNodePoolName("dws-pool-with-mrd").SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"}, MachineType: "e2-standard-2", FlexStart: true, MaxRunDurationInSeconds: "3600"}).Build()
	provider := newMockInstanceConfigCloudProvider(nil, []*gke.GkeMig{mig1, mig2, mig3, dwsMig, dwsMigWithMRD}, machinetypes.E2, true, nil)

	testCases := map[string]struct {
		rule                rules.Rule
		wantInstanceConfigs []*api.InstanceConfig
		wantErrors          []error
		enabledFeatures     []string
	}{
		"matching node pool exist": {
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"node-pool1"})),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfigWithZones("n2-standard-2", "", 0, rank, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c"))},
			wantErrors:          []error{},
		},
		"matching node pool with gpus exist": {
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"node-pool2"})),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfigWithZones("a2-highgpu-1g", "nvidia-tesla-a100", 1, rank, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c"))},
			wantErrors:          []error{},
		},
		"DWS pool - FlexAdvisorDWS disabled - generates no configs": {
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"dws-pool"})),
			wantInstanceConfigs: nil,
			wantErrors: []error{
				fmt.Errorf("flex start node pools are %w", ErrNotSupported),
			},
		},
		"DWS pool - FlexAdvisorDWS enabled, pool doesnt have MRD set - generates configs with default MRD": {
			enabledFeatures:     []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"dws-pool"})),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfigWithZones("e2-standard-2", "", 0, rank, instanceavailability.FlexStart, strconv.Itoa(7*24*60*60), set.New[string]("us-central1-a", "us-central1-b", "us-central1-c"))},
			wantErrors:          []error{},
		},
		"DWS pool - FlexAdvisorDWS enabled, pool has MRD - generates configs, copies MRD over": {
			enabledFeatures:     []string{experiments.FlexAdvisorDWSEnabledFlag, experiments.FlexAdvisorDWSMinCAVersionFlag},
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"dws-pool-with-mrd"})),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfigWithZones("e2-standard-2", "", 0, rank, instanceavailability.FlexStart, "3600", set.New[string]("us-central1-a", "us-central1-b", "us-central1-c"))},
			wantErrors:          []error{},
		},
		"matching node pool exist, matching node pool does not exist, matching node pool exist with empty spec": {
			rule:                rules.NewRule(rules.WithNodePoolsRule([]string{"node-pool1", "node-pool-unknown", "node-pool3"})),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfigWithZones("n2-standard-2", "", 0, rank, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-c"))},
			wantErrors: []error{
				&ErrUnknownNodePoolName{NodePoolName: "node-pool-unknown"},
				fmt.Errorf("mig spec is undefined for node pool: node-pool3"),
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager(tc.enabledFeatures...))
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			configs, errors := g.instanceConfigsForNodePools(tc.rule, rank)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
			assert.ElementsMatch(t, tc.wantErrors, errors)
		})
	}
}

func TestInstanceConfigForMachineType(t *testing.T) {
	rank := 1
	testCases := map[string]struct {
		rule                rules.Rule
		wantInstanceConfigs []*api.InstanceConfig
		wantErr             error
	}{
		"invalid machine type": {
			rule:                rules.NewRule(rules.WithMachineTypeRule(ptr.To("invalid-machine-type"))),
			wantInstanceConfigs: []*api.InstanceConfig{},
			wantErr:             fmt.Errorf("machine type not found for invalid-machine-type"),
		},
		"machine type not from n1 family - a4-highgpu-8g": {
			rule:                rules.NewRule(rules.WithMachineTypeRule(ptr.To("a4-highgpu-8g"))),
			wantInstanceConfigs: []*api.InstanceConfig{api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration)},
		},
		"machine type from n1 family with specified gpu type and count": {
			rule: rules.NewRule(rules.WithMachineTypeRule(ptr.To("n1-highmem-64")), rules.WithGpuRule(&machinetypes.GpuRequest{
				Config:           machinetypes.GpuConfig{GpuType: "nvidia-tesla-t4"},
				Count:            4,
				PhysicalGPUCount: 4,
			})),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-t4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"machine type from n1 family with only specified gpu type": {
			rule: rules.NewRule(rules.WithMachineTypeRule(ptr.To("n1-highmem-8")), rules.WithGpuRule(&machinetypes.GpuRequest{
				Config: machinetypes.GpuConfig{GpuType: "nvidia-tesla-t4"},
			})),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n1-highmem-8", "nvidia-tesla-t4", 1, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-8", "nvidia-tesla-t4", 2, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-8", "nvidia-tesla-t4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"machine type from n1 family without gpu config specified": {
			rule: rules.NewRule(rules.WithMachineTypeRule(ptr.To("n1-highmem-64"))),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-k80", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-p100", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-v100", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-p4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-t4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider(nil, nil, machinetypes.A4X, true, nil)
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			configs, err := g.deriveMachineConfigsFromRule(tc.rule, rank)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
			assert.Equal(t, tc.wantErr, err)
		})
	}
}

func TestInstanceConfigForMachineTypeFromN1Family(t *testing.T) {
	rank := 1
	n1Highmem64, err := machinetypes.NewMachineConfigProvider(nil).ToMachineType("n1-highmem-64")
	assert.Nil(t, err)
	testCases := map[string]struct {
		rule                rules.Rule
		machineType         machinetypes.MachineType
		wantInstanceConfigs []*api.InstanceConfig
	}{
		"with specified gpu type and count": {
			rule: rules.NewRule(rules.WithMachineTypeRule(ptr.To("n1-highmem-64")), rules.WithGpuRule(&machinetypes.GpuRequest{
				Config:           machinetypes.GpuConfig{GpuType: "nvidia-tesla-t4"},
				Count:            4,
				PhysicalGPUCount: 4,
			})),
			machineType: n1Highmem64,
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-t4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"machine type from n1 family without gpu config specified": {
			rule:        rules.NewRule(rules.WithMachineTypeRule(ptr.To("n1-highmem-64"))),
			machineType: n1Highmem64,
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-k80", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-p100", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-v100", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-p4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "nvidia-tesla-t4", 4, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("n1-highmem-64", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			g := NewInstanceConfigGenerator(context.Background(), nil, &mockInstanceConfigCloudProvider{}, optionsTracker)
			configs := g.instanceConfigsForMachineTypeFromN1Family(tc.rule, tc.machineType, machinetypes.N1, rank, 0)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
		})
	}
}

func TestInstanceConfigsForGpuTypes(t *testing.T) {
	rank := 1
	testCases := map[string]struct {
		rule                rules.Rule
		wantInstanceConfigs []*api.InstanceConfig
	}{
		"select machine types based on gpu": {
			rule: rules.NewRule(rules.WithGpuRule(&machinetypes.GpuRequest{
				Config: machinetypes.GpuConfig{
					GpuType: "nvidia-b200",
				},
				Count:            8,
				PhysicalGPUCount: 8,
			})),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4-highgpu-8g-nolssd", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"select machine types based on gpu and local ssd": {
			rule: rules.NewRule(rules.WithGpuRule(&machinetypes.GpuRequest{
				Config: machinetypes.GpuConfig{
					GpuType: "nvidia-b200",
				},
				Count:            8,
				PhysicalGPUCount: 8,
			}), rules.WithStorageRule(ptr.To("hyperdisk-balanced"), nil, nil, nil)),
			wantInstanceConfigs: []*api.InstanceConfig{
				api.NewInstanceConfig("a4-highgpu-8g", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
				api.NewInstanceConfig("a4-highgpu-8g-nolssd", "nvidia-b200", 8, rank, instanceavailability.Standard, api.EmptyMaxRunDuration),
			},
		},
		"no matching machine types based on gpu": {
			rule: rules.NewRule(rules.WithGpuRule(&machinetypes.GpuRequest{
				Config: machinetypes.GpuConfig{
					GpuType: "gpu-unknown",
				},
				Count:            8,
				PhysicalGPUCount: 8,
			})),
			wantInstanceConfigs: []*api.InstanceConfig{},
		},
		"no matching machine types based on local ssd": {
			rule:                rules.NewRule(rules.WithStorageRule(ptr.To("unknown-boot-disk"), nil, nil, nil)),
			wantInstanceConfigs: []*api.InstanceConfig{},
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			g := NewInstanceConfigGenerator(context.Background(), nil, &mockInstanceConfigCloudProvider{}, optionsTracker)
			configs, err := g.deriveMachineConfigsFromRule(tc.rule, rank)
			assert.NoError(t, err)
			compareInstanceConfigMaps(t, toInstanceConfigMap(tc.wantInstanceConfigs), toInstanceConfigMap(configs))
		})
	}
}

func toInstanceConfigMap(configs []*api.InstanceConfig) map[string]*api.InstanceConfig {
	configMap := make(map[string]*api.InstanceConfig)
	for _, config := range configs {
		configMap[config.Signature()] = config
	}
	return configMap
}

func compareInstanceConfigMaps(t *testing.T, want, got map[string]*api.InstanceConfig) {
	if len(want) != len(got) {
		// assert.Equal(t, want, got) provides diff between objects vs iterating over each field.
		// TODO(b/491088027): fix `rank` parameter in the tests so we can just do it for each case
		assert.Equal(t, want, got, fmt.Errorf("length do not match. len(got): %d, len(want): %d", len(got), len(want)))
	}

	for key, val := range want {
		actualVal, found := got[key]
		if !found {
			t.Fatalf("\"%s\" not present in generated configs, received %+v", key, got)
		}
		assert.Equal(t, val.Zones(), actualVal.Zones())
		assert.Equal(t, val.GpuType(), actualVal.GpuType())
		assert.Equal(t, val.ProvisioningMode(), actualVal.ProvisioningMode())
		assert.Equal(t, val.MachineType(), actualVal.MachineType())
		assert.Equal(t, val.GpuCount(), actualVal.GpuCount())
		assert.Equal(t, val.MaxRunDurationInSeconds(), actualVal.MaxRunDurationInSeconds())
		assert.Equal(t, val.MinEstimatedUptime(), actualVal.MinEstimatedUptime())
	}
}

func TestMatchingCrd(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider(
		nil,
		nil,
		machinetypes.E2,
		false,
		nil,
		withAutopilotEnabled(true),
	)
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("g2-standard-12"),
				},
			},
		},
	}, "test-project", false, provider, nil)

	userSuppliedCrdWithOverlappingPCCName := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Balanced",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("g2-standard-12"),
				},
			},
		},
	}, "test-project", false, provider, nil)

	testCccCrdFromPcc := func(name string, optionsTracker *optstracking.OptionsTracker) crd.CRD {
		pcc, err := machinetypes.ToPredefinedComputeClass(name)
		if err != nil {
			klog.Fatalf("failed to convert %s to PCC: %v", name, err)
		}
		return ccc.NewPccCrd(pcc, "project1", provider.IsAutopilotEnabled(), provider, optionsTracker)
	}

	testCases := map[string]struct {
		flexibilityScopeKey string
		lister              lister.Lister
		boolFlags           map[string]bool
		wantCrd             func(*optstracking.OptionsTracker) crd.CRD
		wantErr             error
	}{
		"matching crd exist": {
			flexibilityScopeKey: "crd1",
			lister:              lister.NewMockCrdLister([]crd.CRD{crd1}),
			wantCrd:             func(_ *optstracking.OptionsTracker) crd.CRD { return crd1 },
			wantErr:             nil,
		},
		"matching crd not exist": {
			flexibilityScopeKey: "crd2",
			lister:              lister.NewMockCrdLister([]crd.CRD{crd1}),
			wantCrd:             nil,
			wantErr:             fmt.Errorf("failed to get CRD for flexibilityScopeKey \"crd2\": %w", fmt.Errorf("crd doesnt exist")),
		},
		"PCC - FlexAdvisorPCCSupport disabled - returns error": {
			flexibilityScopeKey: "Balanced",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPCCSupportEnabledFlag: false,
			},
			wantCrd: nil,
			wantErr: fmt.Errorf("predefined compute class \"Balanced\" is not supported: FlexAdvisorPCCSupport is disabled"),
		},
		"PCC - FlexAdvisorPCCSupport enabled - returns CCC CRD built from PCC": {
			flexibilityScopeKey: "Balanced",
			wantCrd: func(optionsTracker *optstracking.OptionsTracker) crd.CRD {
				return testCccCrdFromPcc("Balanced", optionsTracker)
			},
			wantErr: nil,
		},
		// User should not be able to create such CCC. This case is just to verify if someone changes this behavior through some refactorings
		"PCC - FlexAdvisorPCCSupport disabled - user's CCC name overlaps with name of a PCC - returns error": {
			flexibilityScopeKey: "Balanced",
			lister:              lister.NewMockCrdLister([]crd.CRD{userSuppliedCrdWithOverlappingPCCName}),
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPCCSupportEnabledFlag: false,
			},
			wantCrd: nil,
			wantErr: fmt.Errorf("predefined compute class \"Balanced\" is not supported: FlexAdvisorPCCSupport is disabled"),
		},
		"PCC - FlexAdvisorPCCSupport enabled - user's CCC name overlaps with name of a PCC - returns PCC": {
			flexibilityScopeKey: "Balanced",
			lister:              lister.NewMockCrdLister([]crd.CRD{userSuppliedCrdWithOverlappingPCCName}),
			wantCrd: func(optionsTracker *optstracking.OptionsTracker) crd.CRD {
				return testCccCrdFromPcc("Balanced", optionsTracker)
			},
			wantErr: nil,
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			boolFlags := tc.boolFlags
			if boolFlags == nil {
				boolFlags = map[string]bool{
					experiments.FlexAdvisorPCCSupportEnabledFlag:      true,
					experiments.FlexAdvisorPCCSupportMinCAVersionFlag: true,
				}
			}
			optionsTracker := optstracking.TestOptionsTracker(
				options.AutoscalingOptions{},
				gkeclient.Cluster{},
				experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, map[string]string{}),
			)
			g := NewInstanceConfigGenerator(context.Background(), tc.lister, provider, optionsTracker)
			gotCrd, err := g.matchingCrd(tc.flexibilityScopeKey)
			var expectedCrd crd.CRD
			if tc.wantCrd != nil {
				expectedCrd = tc.wantCrd(optionsTracker)
			}
			assert.Equal(t, expectedCrd, gotCrd)
			assert.Equal(t, tc.wantErr, err)
		})
	}
}

func TestMachineFamilies(t *testing.T) {
	defaultMockProvider := &mockInstanceConfigCloudProvider{
		defaultMachineFamily:              machinetypes.E2,
		resizableVmWithinPodFamilyEnabled: map[string]bool{"e4": true, "ek": true},
	}
	testCases := map[string]struct {
		rule                      rules.Rule
		provider                  instanceConfigCloudProvider
		boolFlags                 map[string]bool
		wantMachineFamilies       []machinetypes.MachineFamily
		wantAreFamiliesSequential bool
		wantErr                   error
	}{
		"machine family is specified in the rule": {
			rule:                rules.NewRule(rules.WithMachineFamilyRule(ptr.To("a2"))),
			wantMachineFamilies: []machinetypes.MachineFamily{machinetypes.A2},
			wantErr:             nil,
		},
		"machine families are specified as pod families in the rule with extended fallbacks disabled": {
			rule: rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
			provider: &mockInstanceConfigCloudProvider{
				defaultMachineFamily:              machinetypes.E2,
				extendedFallbacksEnabled:          false,
				resizableVmWithinPodFamilyEnabled: map[string]bool{"e4": true, "ek": true},
			},
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.EK, machinetypes.E2, machinetypes.E4},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as pod families in the rule with extended fallbacks enabled": {
			rule: rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
			provider: &mockInstanceConfigCloudProvider{
				defaultMachineFamily:              machinetypes.E2,
				extendedFallbacksEnabled:          true,
				resizableVmWithinPodFamilyEnabled: map[string]bool{"e4": true, "ek": true},
			},
			wantMachineFamilies: []machinetypes.MachineFamily{
				machinetypes.EK, machinetypes.E2, machinetypes.E4,
				machinetypes.N4, machinetypes.N4D,
				machinetypes.N2, machinetypes.N2D,
				machinetypes.N1,
				machinetypes.C4, machinetypes.C4D,
			},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as pod families with custom families and extended fallbacks enabled": {
			rule:                      rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"), machinetypes.N2, machinetypes.E4)),
			provider:                  &mockInstanceConfigCloudProvider{defaultMachineFamily: machinetypes.E2, extendedFallbacksEnabled: true},
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.N2, machinetypes.E4},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as pod families with E4 disabled in provider": {
			rule: rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
			provider: &mockInstanceConfigCloudProvider{
				defaultMachineFamily:              machinetypes.E2,
				extendedFallbacksEnabled:          false,
				resizableVmWithinPodFamilyEnabled: map[string]bool{"ek": true},
			},
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.EK, machinetypes.E2},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as pod families with E4 prioritization in provider": {
			rule: rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose"))),
			provider: &mockInstanceConfigCloudProvider{
				defaultMachineFamily:               machinetypes.E2,
				extendedFallbacksEnabled:           false,
				resizableVmWithinPodFamilyEnabled:  map[string]bool{"e4": true, "ek": true},
				e4PrioritizationEnabledInAutopilot: true,
			},
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.E4, machinetypes.EK, machinetypes.E2},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as arm pod families in the rule": {
			rule:                      rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose-arm"))),
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.E4A, machinetypes.N4A, machinetypes.C4A},
			wantAreFamiliesSequential: true,
			wantErr:                   nil,
		},
		"machine families are specified as pod families with sequential order experiment disabled": {
			rule: rules.NewRule(rules.WithPodFamilyRule(ptr.To("general-purpose-arm"))),
			boolFlags: map[string]bool{
				experiments.FlexAdvisorPodFamilySequentialOrderEnabledFlag: false,
			},
			wantMachineFamilies:       []machinetypes.MachineFamily{machinetypes.E4A, machinetypes.N4A, machinetypes.C4A},
			wantAreFamiliesSequential: false,
			wantErr:                   nil,
		},
		"unknown pod family": {
			rule:                rules.NewRule(rules.WithPodFamilyRule(ptr.To("unknown-pod-family"))),
			wantMachineFamilies: []machinetypes.MachineFamily{},
			wantErr:             fmt.Errorf("pod family \"unknown-pod-family\" does not map to any machine families"),
		},
		"machine type": {
			rule:                rules.NewRule(rules.WithMachineTypeRule(ptr.To("e4a-standard-2"))),
			wantMachineFamilies: []machinetypes.MachineFamily{machinetypes.E4A},
			wantErr:             nil,
		},
		"gpu type": {
			rule:                rules.NewRule(rules.WithGpuRule(&machinetypes.GpuRequest{Config: machinetypes.GpuConfig{GpuType: machinetypes.NvidiaTeslaA100.Name()}})),
			wantMachineFamilies: defaultMockProvider.MachineConfigProvider().AllMachineFamilies(),
			wantErr:             nil,
		},
		"tpu type": {
			rule:                rules.NewRule(rules.WithTpuRule("t7x", 1, "2x2x1")),
			wantMachineFamilies: defaultMockProvider.MachineConfigProvider().AllMachineFamilies(),
			wantErr:             nil,
		},
	}
	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			provider := tc.provider
			if provider == nil {
				provider = defaultMockProvider
			}
			manager := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{})
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			g := NewInstanceConfigGenerator(context.Background(), nil, provider, optionsTracker)
			machineFamilies, areFamiliesSequential, err := g.machineFamiliesForRule(tc.rule)
			gotNames := []string{}
			for _, mf := range machineFamilies {
				gotNames = append(gotNames, mf.Name())
			}
			wantNames := []string{}
			for _, mf := range tc.wantMachineFamilies {
				wantNames = append(wantNames, mf.Name())
			}
			assert.Equal(t, tc.wantAreFamiliesSequential, areFamiliesSequential)
			if tc.wantAreFamiliesSequential {
				assert.Equal(t, wantNames, gotNames)
			} else {
				assert.ElementsMatch(t, wantNames, gotNames)
			}
			assert.Equal(t, tc.wantErr, err)
		})
	}
}

func TestFilterMachineTypes(t *testing.T) {
	testCases := map[string]struct {
		rule         rules.Rule
		machineTypes map[string]machinetypes.MachineType
		want         map[string]machinetypes.MachineType
	}{
		"filter out by min CPU": {
			rule: rules.NewRule(rules.WithMinCoresRule(ptr.To(4))),
			machineTypes: map[string]machinetypes.MachineType{
				"test-machine-type-2": machinetypes.NewMachineTypeInfo("test-machine-type-2", 2, 20),
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 20),
			},
			want: map[string]machinetypes.MachineType{
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 20),
			},
		},
		"filter out by min memory": {
			rule: rules.NewRule(rules.WithMinMemoryGbRule(ptr.To(20))),
			machineTypes: map[string]machinetypes.MachineType{
				"test-machine-type-2": machinetypes.NewMachineTypeInfo("test-machine-type-2", 2, 10),
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 40),
			},
			want: map[string]machinetypes.MachineType{
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 40),
			},
		},
		"no filter out": {
			rule: rules.NewRule(),
			machineTypes: map[string]machinetypes.MachineType{
				"test-machine-type-2": machinetypes.NewMachineTypeInfo("test-machine-type-2", 2, 10),
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 40),
			},
			want: map[string]machinetypes.MachineType{
				"test-machine-type-2": machinetypes.NewMachineTypeInfo("test-machine-type-2", 2, 10),
				"test-machine-type-4": machinetypes.NewMachineTypeInfo("test-machine-type-4", 4, 20),
				"test-machine-type-8": machinetypes.NewMachineTypeInfo("test-machine-type-8", 8, 40),
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			filtered := filterByCoresAndMemoryRequirements(tc.machineTypes, tc.rule)
			assert.Equal(t, tc.want, filtered)
		})
	}
}

func TestCapGeneratedInstanceConfigs(t *testing.T) {
	ig1 := api.NewInstanceConfig("n1-highmem-2", "nvidia-tesla-k80", 8, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig2 := api.NewInstanceConfig("n1-highmem-4", "nvidia-tesla-k80", 8, 2, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig3 := api.NewInstanceConfig("n1-highmem-8", "nvidia-tesla-k80", 8, 3, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig4 := api.NewInstanceConfig("n1-highmem-16", "nvidia-tesla-k80", 8, 4, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig5 := api.NewInstanceConfig("n1-highmem-32", "nvidia-tesla-k80", 8, 5, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig6 := api.NewInstanceConfig("n1-highcpu-2", "nvidia-tesla-k80", 8, 6, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig7 := api.NewInstanceConfig("n1-highcpu-4", "nvidia-tesla-k80", 8, 7, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig8 := api.NewInstanceConfig("n1-highcpu-8", "nvidia-tesla-k80", 8, 8, instanceavailability.Standard, api.EmptyMaxRunDuration)
	testCases := map[string]struct {
		instanceConfigs     map[string]*api.InstanceConfig
		maxInstanceConfigs  int
		wantInstanceConfigs map[string]*api.InstanceConfig
		wantCappedKeysMap   map[string]bool
	}{
		"input is less than the limit": {
			instanceConfigs: map[string]*api.InstanceConfig{
				ig1.Signature(): ig1,
				ig2.Signature(): ig2,
				ig3.Signature(): ig3,
				ig4.Signature(): ig4,
				ig5.Signature(): ig5,
				ig6.Signature(): ig6,
				ig7.Signature(): ig7,
				ig8.Signature(): ig8,
			},
			maxInstanceConfigs: 100,
			wantInstanceConfigs: map[string]*api.InstanceConfig{
				ig1.Signature(): ig1,
				ig2.Signature(): ig2,
				ig3.Signature(): ig3,
				ig4.Signature(): ig4,
				ig5.Signature(): ig5,
				ig6.Signature(): ig6,
				ig7.Signature(): ig7,
				ig8.Signature(): ig8,
			},
			wantCappedKeysMap: map[string]bool{
				ig1.Signature(): false,
				ig2.Signature(): false,
				ig3.Signature(): false,
				ig4.Signature(): false,
				ig5.Signature(): false,
				ig6.Signature(): false,
				ig7.Signature(): false,
				ig8.Signature(): false,
			},
		},
		"input is capped at the limit": {
			instanceConfigs: map[string]*api.InstanceConfig{
				ig1.Signature(): ig1,
				ig2.Signature(): ig2,
				ig3.Signature(): ig3,
				ig4.Signature(): ig4,
				ig5.Signature(): ig5,
				ig6.Signature(): ig6,
				ig7.Signature(): ig7,
				ig8.Signature(): ig8,
			},
			maxInstanceConfigs: 5,
			wantInstanceConfigs: map[string]*api.InstanceConfig{
				ig1.Signature(): ig1,
				ig2.Signature(): ig2,
				ig3.Signature(): ig3,
				ig4.Signature(): ig4,
				ig5.Signature(): ig5,
			},
			wantCappedKeysMap: map[string]bool{
				ig1.Signature(): false,
				ig2.Signature(): false,
				ig3.Signature(): false,
				ig4.Signature(): false,
				ig5.Signature(): false,
				ig6.Signature(): true,
				ig7.Signature(): true,
				ig8.Signature(): true,
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			g := NewInstanceConfigGenerator(context.Background(), nil, nil, optionsTracker, WithMaxInstanceConfigs(tc.maxInstanceConfigs))
			got, gotCappedKeysMap := g.capGeneratedInstanceConfigs(tc.instanceConfigs, "")
			assert.Equal(t, len(tc.wantInstanceConfigs), len(got))
			assert.Equal(t, tc.wantInstanceConfigs, got)
			assert.Equal(t, len(tc.wantCappedKeysMap), len(gotCappedKeysMap))
			assert.Equal(t, tc.wantCappedKeysMap, gotCappedKeysMap)
		})
	}
}

func TestCapGeneratedInstanceConfigs_Experiment(t *testing.T) {
	ig1 := api.NewInstanceConfig("c2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig2 := api.NewInstanceConfig("c2-standard-8", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig3 := api.NewInstanceConfig("c2-standard-16", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig4 := api.NewInstanceConfig("c2-standard-30", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	ig5 := api.NewInstanceConfig("c2-standard-60", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)

	allConfigs := map[string]*api.InstanceConfig{
		ig1.Signature(): ig1,
		ig2.Signature(): ig2,
		ig3.Signature(): ig3,
		ig4.Signature(): ig4,
		ig5.Signature(): ig5,
	}

	testCases := []struct {
		name            string
		experiments     map[string]string
		wantConfigCount int
	}{
		{
			name:            "experiment overrides to 2",
			experiments:     map[string]string{experiments.FlexAdvisorMaxInstanceConfigsFlag: "2"},
			wantConfigCount: 2,
		},
		{
			name:            "experiment overrides to 4",
			experiments:     map[string]string{experiments.FlexAdvisorMaxInstanceConfigsFlag: "4"},
			wantConfigCount: 4,
		},
		{
			name:            "experiment negative falls back to maxInstanceConfigs",
			experiments:     map[string]string{experiments.FlexAdvisorMaxInstanceConfigsFlag: "-1"},
			wantConfigCount: 3,
		},
		{
			name:            "experiment zero falls back to maxInstanceConfigs",
			experiments:     map[string]string{experiments.FlexAdvisorMaxInstanceConfigsFlag: "0"},
			wantConfigCount: 3,
		},
		{
			name:            "experiment invalid falls back to maxInstanceConfigs",
			experiments:     map[string]string{experiments.FlexAdvisorMaxInstanceConfigsFlag: "not-a-number"},
			wantConfigCount: 3,
		},
		{
			name:            "no experiment uses maxInstanceConfigs",
			experiments:     nil,
			wantConfigCount: 3,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			manager := experiments.NewMockManagerWithOptions(version.Version{}, nil, tc.experiments)
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			g := NewInstanceConfigGenerator(context.Background(), nil, nil, optionsTracker, WithMaxInstanceConfigs(3))
			got, _ := g.capGeneratedInstanceConfigs(allConfigs, "")
			assert.Equal(t, tc.wantConfigCount, len(got))
		})
	}
}

func TestCapGeneratedInstanceConfigs_PayPerPodMaxInstanceConfigs(t *testing.T) {
	allConfigs := newStandardInstanceConfigs(300)

	testCases := []struct {
		name                string
		flexibilityScopeKey string
		autopilotEnabled    bool
		payPerPodEnabled    bool
		stringFlags         map[string]string
		wantConfigCount     int
	}{
		{
			name:                "pay_per_pod_scope_uses_scoped_flag_above_default",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "250",
			},
			wantConfigCount: 250,
		},
		{
			name:                "pay_per_pod_scope_uses_scoped_flag_over_base_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "120",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "260",
			},
			wantConfigCount: 260,
		},
		{
			name:                "pay_per_pod_scope_uses_smaller_positive_scoped_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "250",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "150",
			},
			wantConfigCount: 150,
		},
		{
			name:                "pay_per_pod_scope_unset_falls_back_to_base_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag: "180",
			},
			wantConfigCount: 180,
		},
		{
			name:                "pay_per_pod_scope_unset_and_base_unset_uses_default_200",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			wantConfigCount:     defaultMaxInstanceConfigs,
		},
		{
			name:                "pay_per_pod_scope_zero_falls_back_to_base_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "175",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "0",
			},
			wantConfigCount: 175,
		},
		{
			name:                "pay_per_pod_scope_negative_falls_back_to_default_200_when_base_invalid",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "-10",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "-1",
			},
			wantConfigCount: defaultMaxInstanceConfigs,
		},
		{
			name:                "pay_per_pod_scope_non_numeric_falls_back_to_base_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "160",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "not-a-number",
			},
			wantConfigCount: 160,
		},
		{
			name:                "regular_ccc_on_autopilot_ignores_pay_per_pod_flag",
			flexibilityScopeKey: "custom-ccc",
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "280",
			},
			wantConfigCount: defaultMaxInstanceConfigs,
		},
		{
			name:                "user_general_purpose_ccc_on_autopilot_ignores_pay_per_pod_flag",
			flexibilityScopeKey: rules.GeneralPurposePodFamily,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "140",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "280",
			},
			wantConfigCount: 140,
		},
		{
			name:                "pcc_on_autopilot_ignores_pay_per_pod_flag",
			flexibilityScopeKey: "Balanced",
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorMaxInstanceConfigsFlag:          "130",
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "280",
			},
			wantConfigCount: 130,
		},
		{
			name:                "standard_cluster_ignores_pay_per_pod_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    false,
			payPerPodEnabled:    true,
			stringFlags: map[string]string{
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "280",
			},
			wantConfigCount: defaultMaxInstanceConfigs,
		},
		{
			name:                "pay_per_pod_experiment_disabled_ignores_pay_per_pod_flag",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    false,
			stringFlags: map[string]string{
				experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "280",
			},
			wantConfigCount: defaultMaxInstanceConfigs,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a"},
				nil,
				machinetypes.E2,
				true,
				nil,
				withAutopilotEnabled(tc.autopilotEnabled),
			)
			boolFlags := map[string]bool{
				experiments.PayPerPodFleetEfficiencyEnabledFlag: true,
			}
			if tc.payPerPodEnabled {
				boolFlags[experiments.PayPerPodFleetEfficiencyMinCAVersionFlag] = true
			}
			manager := experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, tc.stringFlags)
			optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			generator := NewInstanceConfigGenerator(t.Context(), nil, provider, optionsTracker)

			gotConfigs, _ := generator.capGeneratedInstanceConfigs(allConfigs, tc.flexibilityScopeKey)
			if len(gotConfigs) != tc.wantConfigCount {
				t.Errorf("capGeneratedInstanceConfigs(%q) len = %d, want %d", tc.flexibilityScopeKey, len(gotConfigs), tc.wantConfigCount)
			}
		})
	}
}

func TestCapGeneratedInstanceConfigs_NilGuards(t *testing.T) {
	allConfigs := newStandardInstanceConfigs(300)
	autopilotProvider := newMockInstanceConfigCloudProvider(
		[]string{"us-west1-a"},
		nil,
		machinetypes.E2,
		true,
		nil,
		withAutopilotEnabled(true),
	)

	testCases := []struct {
		name            string
		optionsTracker  *optstracking.OptionsTracker
		wantConfigCount int
	}{
		{
			name:            "nil_options_tracker_uses_default_limit",
			optionsTracker:  nil,
			wantConfigCount: defaultMaxInstanceConfigs,
		},
		{
			name:            "nil_experiments_manager_uses_default_limit",
			optionsTracker:  &optstracking.OptionsTracker{},
			wantConfigCount: defaultMaxInstanceConfigs,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			generator := NewInstanceConfigGenerator(t.Context(), nil, autopilotProvider, tc.optionsTracker)
			gotConfigs, _ := generator.capGeneratedInstanceConfigs(allConfigs, ccc.AutopilotPodFamilyCrdName)
			if len(gotConfigs) != tc.wantConfigCount {
				t.Errorf("capGeneratedInstanceConfigs(%q) len = %d, want %d", ccc.AutopilotPodFamilyCrdName, len(gotConfigs), tc.wantConfigCount)
			}
		})
	}
}

func newStandardInstanceConfigs(count int) map[string]*api.InstanceConfig {
	configs := make(map[string]*api.InstanceConfig, count)
	for i := range count {
		cfg := api.NewInstanceConfig(fmt.Sprintf("n2-standard-%d", i+1), "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
		configs[cfg.Signature()] = cfg
	}
	return configs
}

func TestGenerateInstanceConfigs_PayPerPodExtendedFallbacksWithin800Cap(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider(
		[]string{"us-west1-a"},
		nil,
		machinetypes.E2,
		true,
		nil,
		withAutopilotEnabled(true),
		withExtendedFallbacksEnabled(true),
	)
	optionsTracker := optstracking.TestOptionsTracker(
		options.AutoscalingOptions{},
		gkeclient.Cluster{},
		experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
			experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
			experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
		}, map[string]string{
			experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag: "800",
		}),
	)
	generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister(nil), provider, optionsTracker)

	artifacts, genErrs := generator.generateInstanceConfigs(ccc.AutopilotPodFamilyCrdName)
	if len(genErrs) > 0 {
		t.Fatalf("generateInstanceConfigs(%q) unexpected errors: %v", ccc.AutopilotPodFamilyCrdName, genErrs)
	}
	if len(artifacts.Configs) <= defaultMaxInstanceConfigs || len(artifacts.Configs) > 800 {
		t.Errorf("len(generateInstanceConfigs(%q).Configs) = %d, want in (%d, 800]", ccc.AutopilotPodFamilyCrdName, len(artifacts.Configs), defaultMaxInstanceConfigs)
	}
	cappedCount := 0
	for _, isCapped := range artifacts.CappedKeysMap {
		if isCapped {
			cappedCount++
		}
	}
	if cappedCount != 0 {
		t.Errorf("generateInstanceConfigs(%q) capped keys = %d, want 0", ccc.AutopilotPodFamilyCrdName, cappedCount)
	}

	type rankMode struct {
		rank int
		mode instanceavailability.ProvisioningMode
	}
	seenRankModes := make(map[rankMode]bool)
	for _, cfg := range artifacts.Configs {
		seenRankModes[rankMode{rank: cfg.Rank(), mode: cfg.ProvisioningMode()}] = true
	}
	wantRankModes := []rankMode{
		{rank: 1, mode: instanceavailability.Standard},
		{rank: 2, mode: instanceavailability.Spot},
		{rank: 3, mode: instanceavailability.Standard},
		{rank: 4, mode: instanceavailability.Spot},
	}
	for _, want := range wantRankModes {
		if !seenRankModes[want] {
			t.Errorf("generateInstanceConfigs(%q) missing rank=%d mode=%s", ccc.AutopilotPodFamilyCrdName, want.rank, want.mode)
		}
	}
}

func TestGenerationValidation_Metrics(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	crdUnknownMachine := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "unknown-machine-crd",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("machine-type-unknown"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	crdUnavailableZones := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "unavailable-zones-crd",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	crdUnknownNodePool := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "unknown-nodepool-crd",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					Nodepools: []string{"non-existent-nodepool"},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	availableCrds := []crd.CRD{crdUnknownMachine, crdUnavailableZones, crdUnknownNodePool}

	// provider with no zones for e2-standard-2, so it won't be available in any zones
	provider := newMockInstanceConfigCloudProvider(
		nil,
		nil,
		machinetypes.E2,
		false,
		map[string]set.Set[string]{},
	)

	optionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
	g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister(availableCrds), provider, optionsTracker)

	// 1. Test general generation error (unknown machine type)
	initialVal, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
	assert.NoError(t, err)

	_, _ = g.generateInstanceConfigs("unknown-machine-crd")

	newVal, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
	assert.NoError(t, err)
	assert.Equal(t, initialVal+1, newVal, "Metric ZeroConfigsGeneratedForRule should be incremented for unknown machine type")

	// 2. Test zone availability error (zero configs generated because machine unavailable in all zones)
	initialVal = newVal
	_, _ = g.generateInstanceConfigs("unavailable-zones-crd")

	newVal, err = metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
	assert.NoError(t, err)
	assert.Equal(t, initialVal, newVal, "Metric ZeroConfigsGeneratedForRule should NOT be incremented for zone unavailability errors")

	// 3. Test unknown nodepool name error
	initialVal = newVal
	_, _ = g.generateInstanceConfigs("unknown-nodepool-crd")

	newVal, err = metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
	assert.NoError(t, err)
	assert.Equal(t, initialVal, newVal, "Metric ZeroConfigsGeneratedForRule should NOT be incremented for unknown nodepool errors")
}

func TestInstanceConfigGenerator_MachineErrorCache(t *testing.T) {
	crd1 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd1",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)
	crd2 := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "crd2",
		},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-4"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	testCases := map[string]struct {
		boolFlags map[string]bool
		run       func(t *testing.T, g *instanceConfigGenerator, provider *mockInstanceConfigCloudProvider)
	}{
		"GCE doesnt return errors - cache is not used": {
			run: func(t *testing.T, g *instanceConfigGenerator, provider *mockInstanceConfigCloudProvider) {
				provider.machineTypes = map[string]set.Set[string]{
					"e2-standard-2": set.New("us-west1-a"),
					"e2-standard-4": set.New("us-west1-a"),
				}

				baseline := 0
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, baseline+1, provider.getMachineTypeCallsQty)
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, baseline+2, provider.getMachineTypeCallsQty)
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, baseline+3, provider.getMachineTypeCallsQty)
			},
		},
		"GCE returns errors - doesnt call GCE if cached": {
			run: func(t *testing.T, g *instanceConfigGenerator, provider *mockInstanceConfigCloudProvider) {
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, 1, provider.getMachineTypeCallsQty)

				g.generateInstanceConfigs("crd1")
				assert.Equal(t, 1, provider.getMachineTypeCallsQty)

				// e2-standard-4 is not cached yet
				g.generateInstanceConfigs("crd2")
				assert.Equal(t, 2, provider.getMachineTypeCallsQty)

				// Sleep to let it expire
				time.Sleep(machineErrorCacheTtl + 1*time.Second)

				// Third generation: should trigger FetchMachineType again because cache entry expired
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, 3, provider.getMachineTypeCallsQty)
				g.generateInstanceConfigs("crd1")
				assert.Equal(t, 3, provider.getMachineTypeCallsQty)

				provider.machineTypes = map[string]set.Set[string]{
					"e2-standard-2": set.New("us-west1-a"),
					"e2-standard-4": set.New("us-west1-a"),
				}
				// after GCE stops returning error, cache is not used
				baseline := 3
				g.generateInstanceConfigs("crd2")
				// for each machineType only STANDARD is generated when spot is omitted
				assert.Equal(t, baseline+1, provider.getMachineTypeCallsQty)
				g.generateInstanceConfigs("crd2")
				assert.Equal(t, baseline+2, provider.getMachineTypeCallsQty)
				g.generateInstanceConfigs("crd2")
				assert.Equal(t, baseline+3, provider.getMachineTypeCallsQty)
			},
		},
		"FlexAdvisorMachineErrorCache disabled - doesnt use cache": {
			boolFlags: map[string]bool{
				experiments.FlexAdvisorGeneratorMachineErrorsCacheEnabledFlag: false,
			},
			run: func(t *testing.T, g *instanceConfigGenerator, provider *mockInstanceConfigCloudProvider) {
				for i := 0; i < 100; i++ {
					g.generateInstanceConfigs("crd1")

					// for each machine type only STANDARD is generated when spot is omitted
					assert.Equal(t, i+1, provider.getMachineTypeCallsQty)
					time.Sleep(1 * time.Minute)
				}
			},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				provider := newMockInstanceConfigCloudProvider(
					[]string{"us-west1-a"},
					nil,
					machinetypes.E2,
					false,
					nil,
				)

				optionsTracker := optstracking.TestOptionsTracker(
					options.AutoscalingOptions{},
					gkeclient.Cluster{},
					experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, map[string]string{}),
				)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				g := NewInstanceConfigGenerator(ctx, lister.NewMockCrdLister([]crd.CRD{crd1, crd2}), provider, optionsTracker)

				tc.run(t, g, provider)
			})
		})
	}
}

// TestGuardPredefinedComputeClassFields is a fuse that should fail if PredefinedComputeClass struct is edited (fields added/removed). Generator's code in such case should be evaluated it's compatible
// and supports the new changes
func TestGuardPredefinedComputeClassFields(t *testing.T) {
	expectedFields := []string{
		"name",
		"machineFamilies",
		"machineFamilyBalancingEnabled",
		"sliceOfHardware",
		"acceleratorClass",
		"napLargerBootDisk",
	}

	structType := reflect.TypeOf(machinetypes.PredefinedComputeClass{})
	var actualFields []string
	for i := 0; i < structType.NumField(); i++ {
		actualFields = append(actualFields, structType.Field(i).Name)
	}

	assert.ElementsMatch(t, expectedFields, actualFields, "PredefinedComputeClass fields change detected, please verify InstanceConfigGenerator is compatible with the changes/supports new fields")
}

func TestNewPredefinedComputeClassCrd(t *testing.T) {

	testCases := map[string]struct {
		flexibilityScopeKey string
		wantName            string
		wantFamilies        []string
		wantErr             bool
		autopilotEnabled    bool
		disabledFeatures    []string
	}{
		"Balanced compute class": {
			flexibilityScopeKey: "Balanced",
			autopilotEnabled:    true,
			wantName:            "Balanced",
			wantFamilies:        []string{"n2", "n2d"},
		},
		"unsupported compute class": {
			flexibilityScopeKey: "Unsupported-Class",
			autopilotEnabled:    true,
			wantErr:             true,
		},
		"Scale-Out compute class - FlexAdvisorPCCSupport disabled - returns error": {
			flexibilityScopeKey: "Scale-Out",
			disabledFeatures: []string{
				experiments.FlexAdvisorPCCSupportEnabledFlag,
			},
			wantErr: true,
		},
		"Scale-Out compute class - standard cluster - returns error": {
			flexibilityScopeKey: "Scale-Out",
			wantErr:             true,
		},
		"Scale-Out compute class": {
			flexibilityScopeKey: "Scale-Out",
			autopilotEnabled:    true,
			wantName:            "Scale-Out",
			wantFamilies:        []string{"t2a", "t2d"},
		},
	}

	for des, tc := range testCases {
		t.Run(des, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a", "us-west1-b"},
				nil,
				machinetypes.E2,
				true,
				nil,
				withAutopilotEnabled(tc.autopilotEnabled),
			)
			boolFlags := map[string]bool{}
			for _, f := range tc.disabledFeatures {
				boolFlags[f] = false
			}
			optionsTracker := optstracking.TestOptionsTracker(
				options.AutoscalingOptions{},
				gkeclient.Cluster{},
				experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, map[string]string{}),
			)
			g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{}), provider, optionsTracker)
			crd, err := g.cccCrdFromPCC(tc.flexibilityScopeKey)
			if tc.wantErr {
				assert.Error(t, err)
				assert.Nil(t, crd)
				return
			}
			assert.NoError(t, err)
			assert.NotNil(t, crd)
			assert.Equal(t, tc.wantName, crd.Name())
			assert.False(t, crd.AutopilotManaged())

			var nonSpotFamilies, spotFamilies []string
			for _, rule := range crd.Rules() {
				if rule.MachineFamily() != "" {
					if rule.Spot() {
						spotFamilies = append(spotFamilies, rule.MachineFamily())
					} else {
						nonSpotFamilies = append(nonSpotFamilies, rule.MachineFamily())
					}
				}
			}
			assert.ElementsMatch(t, tc.wantFamilies, nonSpotFamilies)
			assert.ElementsMatch(t, tc.wantFamilies, spotFamilies)
		})
	}
}

func TestMatchingCrdAndGenerateConfigs_PodFamilyAndPCC(t *testing.T) {
	testCases := []struct {
		name                  string
		flexibilityScopeKey   string
		autopilotEnabled      bool
		payPerPodEnabled      bool
		wantErr               bool
		wantPodFamilies       []string
		wantGroupedRulesCount int
		wantFleetEfficiency   bool
	}{
		{
			name:                "autopilot-fake-ccc-general-purpose on Autopilot with PayPerPodFleetEfficiency enabled",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			wantPodFamilies: []string{
				rules.GeneralPurposePodFamily,
				rules.GeneralPurposePodFamily,
				rules.GeneralPurposeArmPodFamily,
				rules.GeneralPurposeArmPodFamily,
			},
			wantGroupedRulesCount: 4,
			wantFleetEfficiency:   true,
		},
		{
			name:                "general-purpose-arm on Autopilot with PayPerPodFleetEfficiency enabled returns error",
			flexibilityScopeKey: rules.GeneralPurposeArmPodFamily,
			autopilotEnabled:    true,
			payPerPodEnabled:    true,
			wantErr:             true,
		},
		{
			name:                "autopilot-fake-ccc-general-purpose on Autopilot with PayPerPodFleetEfficiency disabled returns error",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    true,
			payPerPodEnabled:    false,
			wantErr:             true,
		},
		{
			name:                "autopilot-fake-ccc-general-purpose on Standard cluster with PayPerPodFleetEfficiency enabled returns error",
			flexibilityScopeKey: ccc.AutopilotPodFamilyCrdName,
			autopilotEnabled:    false,
			payPerPodEnabled:    true,
			wantErr:             true,
		},
		{
			name:                  "Balanced PCC on Autopilot with PayPerPodFleetEfficiency enabled groups rules at same priorityScore",
			flexibilityScopeKey:   "Balanced",
			autopilotEnabled:      true,
			payPerPodEnabled:      true,
			wantGroupedRulesCount: 1,
			wantFleetEfficiency:   true,
		},
		{
			name:                  "Scale-Out PCC on Autopilot with PayPerPodFleetEfficiency enabled groups rules at same priorityScore",
			flexibilityScopeKey:   "Scale-Out",
			autopilotEnabled:      true,
			payPerPodEnabled:      true,
			wantGroupedRulesCount: 1,
			wantFleetEfficiency:   true,
		},
		{
			name:                  "Balanced PCC on Autopilot with PayPerPodFleetEfficiency disabled groups rules at same priorityScore without fleet-efficiency",
			flexibilityScopeKey:   "Balanced",
			autopilotEnabled:      true,
			payPerPodEnabled:      false,
			wantGroupedRulesCount: 1,
			wantFleetEfficiency:   false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a", "us-west1-b"},
				nil,
				machinetypes.E2,
				true,
				nil,
				withAutopilotEnabled(tc.autopilotEnabled),
			)
			boolFlags := map[string]bool{
				experiments.FlexAdvisorPCCSupportEnabledFlag:      true,
				experiments.FlexAdvisorPCCSupportMinCAVersionFlag: true,
				experiments.PayPerPodFleetEfficiencyEnabledFlag:   true,
			}
			if tc.payPerPodEnabled {
				boolFlags[experiments.PayPerPodFleetEfficiencyMinCAVersionFlag] = true
			}
			optionsTracker := optstracking.TestOptionsTracker(
				options.AutoscalingOptions{},
				gkeclient.Cluster{},
				experiments.NewMockManagerWithOptions(version.Version{}, boolFlags, map[string]string{}),
			)
			g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{}), provider, optionsTracker)
			matchedCrd, err := g.matchingCrd(tc.flexibilityScopeKey)
			if tc.wantErr {
				assert.Error(t, err)
				assert.Nil(t, matchedCrd)
				return
			}
			assert.NoError(t, err)
			assert.NotNil(t, matchedCrd)
			assert.Equal(t, tc.flexibilityScopeKey, matchedCrd.Name())
			assert.Len(t, matchedCrd.GroupedRules(), tc.wantGroupedRulesCount)

			if len(tc.wantPodFamilies) > 0 {
				assert.Len(t, matchedCrd.Rules(), len(tc.wantPodFamilies))
			}
			for i, r := range matchedCrd.Rules() {
				if len(tc.wantPodFamilies) > 0 {
					assert.Equal(t, tc.wantPodFamilies[i], r.PodFamilyName())
				}
				if sr, ok := r.(rules.AllocationStrategyRule); ok {
					if tc.wantFleetEfficiency {
						assert.NotNil(t, sr.AllocationStrategy())
						assert.Equal(t, v1.AllocationStrategyFleetEfficiency, *sr.AllocationStrategy())
					} else {
						assert.Nil(t, sr.AllocationStrategy())
					}
				}
			}

			artifacts, genErrs := g.generateInstanceConfigs(tc.flexibilityScopeKey)
			assert.Empty(t, genErrs)
			assert.NotNil(t, artifacts)
			assert.NotEmpty(t, artifacts.Configs)
			// Synthetic podFamily and PCC CRDs include priorities for both provisioning modes, so both
			// Standard and Spot instance configs must be generated.
			assert.ElementsMatch(t, []instanceavailability.ProvisioningMode{instanceavailability.Standard, instanceavailability.Spot}, provisioningModesOf(artifacts.Configs))
			if len(tc.wantPodFamilies) > 0 {
				// Verify exact (rank, subRank) for every rule without capping,
				// where each sequential priority gets its own rank
				// (general-purpose Standard=1, Spot=2; general-purpose-arm
				// Standard=3, Spot=4).
				gUncapped := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{}), provider, optionsTracker, WithMaxInstanceConfigs(1000))
				uncapped, uncappedErrs := gUncapped.generateInstanceConfigs(tc.flexibilityScopeKey)
				assert.Empty(t, uncappedErrs)
				assert.NotNil(t, uncapped)

				type familyModeKey struct {
					family string
					mode   instanceavailability.ProvisioningMode
				}
				wantRanks := make(map[familyModeKey]familyRankExpectation)
				for ruleIdx, rule := range matchedCrd.Rules() {
					mode := instanceavailability.Standard
					if rule.Spot() {
						mode = instanceavailability.Spot
					}
					for famIdx, fam := range computeclass.PrioritizedFamiliesForRule(rule, provider) {
						wantRanks[familyModeKey{family: fam.Name(), mode: mode}] = familyRankExpectation{
							rank:    ruleIdx + 1,
							subRank: famIdx,
						}
					}
				}
				seen := make(map[familyModeKey]bool, len(wantRanks))
				for _, cfg := range uncapped.Configs {
					fam, famErr := provider.MachineConfigProvider().GetMachineFamilyFromMachineName(cfg.MachineType())
					if !assert.NoError(t, famErr) {
						continue
					}
					key := familyModeKey{family: fam.Name(), mode: cfg.ProvisioningMode()}
					seen[key] = true
					exp, ok := wantRanks[key]
					if !assert.True(t, ok, "unexpected (family=%s, mode=%s) for %s", fam.Name(), cfg.ProvisioningMode(), cfg.MachineType()) {
						continue
					}
					assert.Equal(t, exp.rank, cfg.Rank(), "unexpected rank for %s (%s)", cfg.MachineType(), cfg.ProvisioningMode())
					assert.Equal(t, exp.subRank, cfg.SubRank(), "unexpected subRank for %s (%s)", cfg.MachineType(), cfg.ProvisioningMode())
				}
				for key := range wantRanks {
					assert.True(t, seen[key], "expected (family=%s, mode=%s) to be present", key.family, key.mode)
				}

				// Under defaultMaxInstanceConfigs capping, general-purpose
				// (ranks 1-2) and general-purpose-arm On-Demand (rank 3) are
				// preserved ahead of lower-priority Spot configs.
				assert.Len(t, artifacts.Configs, defaultMaxInstanceConfigs)
				for sig, cfg := range uncapped.Configs {
					if cfg.Rank() <= 3 {
						assert.Contains(t, artifacts.Configs, sig, "expected rank %d config %s to survive capping", cfg.Rank(), sig)
					}
				}
			} else {
				for _, cfg := range artifacts.Configs {
					if tc.wantGroupedRulesCount == 1 {
						assert.Equal(t, 1, cfg.Rank())
					}
					assert.Equal(t, 0, cfg.SubRank())
				}
			}
		})
	}
}

func TestMatchingCrd_UserGeneralPurposeComputeClassOnAutopilot(t *testing.T) {
	provider := newMockInstanceConfigCloudProvider(
		[]string{"us-west1-a"},
		nil,
		machinetypes.E2,
		true,
		nil,
		withAutopilotEnabled(true),
	)
	optionsTracker := optstracking.TestOptionsTracker(
		options.AutoscalingOptions{},
		gkeclient.Cluster{},
		experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
			experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
			experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
		}, nil),
	)
	userGeneralPurposeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: rules.GeneralPurposePodFamily,
		},
		Spec: v1.ComputeClassSpec{
			WhenUnsatisfiable: "ScaleUpAnyway",
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("n2-standard-4"),
					Spot:        ptr.To(false),
				},
			},
		},
	}, "test-project", true, provider, optionsTracker)

	generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{userGeneralPurposeCrd}), provider, optionsTracker)

	gotUserCrd, err := generator.matchingCrd(rules.GeneralPurposePodFamily)
	if err != nil {
		t.Fatalf("matchingCrd(%q) unexpected error: %v", rules.GeneralPurposePodFamily, err)
	}
	if gotUserCrd != userGeneralPurposeCrd {
		t.Errorf("matchingCrd(%q) = %q (ScaleUpAnyway=%t), want user ComputeClass %q", rules.GeneralPurposePodFamily, gotUserCrd.Name(), gotUserCrd.ScaleUpAnyway(), userGeneralPurposeCrd.Name())
	}
	userArtifacts, userErrs := generator.generateInstanceConfigs(rules.GeneralPurposePodFamily)
	if len(userErrs) > 0 {
		t.Fatalf("generateInstanceConfigs(%q) unexpected errors: %v", rules.GeneralPurposePodFamily, userErrs)
	}
	if len(userArtifacts.Configs) != 1 {
		t.Errorf("len(generateInstanceConfigs(%q).Configs) = %d, want 1", rules.GeneralPurposePodFamily, len(userArtifacts.Configs))
	}
	for _, cfg := range userArtifacts.Configs {
		if cfg.MachineType() != "n2-standard-4" {
			t.Errorf("generateInstanceConfigs(%q) machineType = %q, want %q", rules.GeneralPurposePodFamily, cfg.MachineType(), "n2-standard-4")
		}
	}

	gotSyntheticCrd, err := generator.matchingCrd(ccc.AutopilotPodFamilyCrdName)
	if err != nil {
		t.Fatalf("matchingCrd(%q) unexpected error: %v", ccc.AutopilotPodFamilyCrdName, err)
	}
	if gotSyntheticCrd.Name() != ccc.AutopilotPodFamilyCrdName {
		t.Errorf("matchingCrd(%q).Name() = %q, want %q", ccc.AutopilotPodFamilyCrdName, gotSyntheticCrd.Name(), ccc.AutopilotPodFamilyCrdName)
	}
	if gotSyntheticCrd.ScaleUpAnyway() {
		t.Errorf("matchingCrd(%q).ScaleUpAnyway() = true, want false", ccc.AutopilotPodFamilyCrdName)
	}
	var gotPodFamilies []string
	for _, rule := range gotSyntheticCrd.Rules() {
		gotPodFamilies = append(gotPodFamilies, rule.PodFamilyName())
	}
	wantPodFamilies := []string{
		rules.GeneralPurposePodFamily,
		rules.GeneralPurposePodFamily,
		rules.GeneralPurposeArmPodFamily,
		rules.GeneralPurposeArmPodFamily,
	}
	if diff := cmp.Diff(wantPodFamilies, gotPodFamilies); diff != "" {
		t.Errorf("matchingCrd(%q).Rules() pod families diff (-want +got):\n%s", ccc.AutopilotPodFamilyCrdName, diff)
	}
}

type familyRankExpectation struct {
	rank    int
	subRank int
	zones   set.Set[string]
}

// provisioningModesOf returns the distinct provisioning modes of the given instance configs.
func provisioningModesOf(configs map[string]*api.InstanceConfig) []instanceavailability.ProvisioningMode {
	modes := set.New[instanceavailability.ProvisioningMode]()
	for _, cfg := range configs {
		modes.Insert(cfg.ProvisioningMode())
	}
	return modes.UnsortedList()
}

func assertConfigFamilyRanks(t *testing.T, provider instanceConfigCloudProvider, configs map[string]*api.InstanceConfig, want map[string]familyRankExpectation) {
	t.Helper()
	seenFamilies := make(map[string]bool, len(want))
	for _, cfg := range configs {
		fam, err := provider.MachineConfigProvider().GetMachineFamilyFromMachineName(cfg.MachineType())
		if !assert.NoError(t, err) {
			continue
		}
		seenFamilies[fam.Name()] = true
		exp, ok := want[fam.Name()]
		if !assert.True(t, ok, "unexpected family %s for %s", fam.Name(), cfg.MachineType()) {
			continue
		}
		assert.Equal(t, exp.rank, cfg.Rank(), "unexpected rank for %s (family %s)", cfg.MachineType(), fam.Name())
		assert.Equal(t, exp.subRank, cfg.SubRank(), "unexpected subRank for %s (family %s)", cfg.MachineType(), fam.Name())
		if exp.zones.Len() > 0 {
			assert.Equal(t, exp.zones, cfg.Zones(), "unexpected zones for %s (family %s)", cfg.MachineType(), fam.Name())
		}
	}
	for famName := range want {
		assert.True(t, seenFamilies[famName], "expected family %s to be present", famName)
	}
}

func TestGenerateInstanceConfigs_PodFamily_SequentialOrder(t *testing.T) {
	newCcc := func(name string, priorities ...v1.Priority) crd.CRD {
		return ccc.NewCccCrd(&v1.ComputeClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1.ComputeClassSpec{Priorities: priorities},
		}, "", false, crd.TestDefaultDataProvider(), optstracking.EmptyTestOptionsTracker())
	}
	armCcc := newCcc("arm-ccc",
		v1.Priority{
			PodFamily: ptr.To(rules.GeneralPurposeArmPodFamily),
			Spot:      ptr.To(true),
		},
		v1.Priority{
			MachineType: ptr.To("g2-standard-12"),
			Spot:        ptr.To(true),
		},
	)
	defaultProvider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
	defaultOptionsTracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())

	t.Run("sequential order assigns per-family subRanks without modifying rank and preserves earlier families when capped", func(t *testing.T) {
		e4aCount := len(machinetypes.E4A.AllMachineTypes(machinetypes.NoConstraints))
		// Cap to just e4aCount so only the first prioritized family (e4a) fits.
		g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{armCcc}), defaultProvider, defaultOptionsTracker, WithMaxInstanceConfigs(e4aCount))
		generated, errs := g.generateInstanceConfigs("arm-ccc")
		assert.Empty(t, errs)
		assert.NotNil(t, generated)
		assert.Len(t, generated.Configs, e4aCount)
		assertConfigFamilyRanks(t, defaultProvider, generated.Configs, map[string]familyRankExpectation{
			machinetypes.E4A.Name(): {rank: 1, subRank: 0},
		})

		// Without capping, verify (rank, subRank) across all families in general-purpose-arm (e4a=(1,0), n4a=(1,1), c4a=(1,2))
		// and the subsequent priority rule (g2-standard-12 -> (2,0)).
		gUncapped := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{armCcc}), defaultProvider, defaultOptionsTracker, WithMaxInstanceConfigs(1000))
		uncapped, errs := gUncapped.generateInstanceConfigs("arm-ccc")
		assert.Empty(t, errs)
		assert.NotNil(t, uncapped)
		assertConfigFamilyRanks(t, defaultProvider, uncapped.Configs, map[string]familyRankExpectation{
			machinetypes.E4A.Name(): {rank: 1, subRank: 0},
			machinetypes.N4A.Name(): {rank: 1, subRank: 1},
			machinetypes.C4A.Name(): {rank: 1, subRank: 2},
			machinetypes.G2.Name():  {rank: 2, subRank: 0},
		})
	})

	t.Run("two sequential podFamily priorities keep distinct ranks 1 and 2 without overlap", func(t *testing.T) {
		twoPodFamiliesCcc := newCcc("two-pod-families-ccc",
			v1.Priority{
				PodFamily: ptr.To(rules.GeneralPurposeArmPodFamily),
				Spot:      ptr.To(true),
			},
			v1.Priority{
				PodFamily: ptr.To(rules.GeneralPurposePodFamily),
				Spot:      ptr.To(true),
			},
		)

		g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{twoPodFamiliesCcc}), defaultProvider, defaultOptionsTracker, WithMaxInstanceConfigs(1000))
		generated, errs := g.generateInstanceConfigs("two-pod-families-ccc")
		assert.Empty(t, errs)
		assert.NotNil(t, generated)
		assertConfigFamilyRanks(t, defaultProvider, generated.Configs, map[string]familyRankExpectation{
			machinetypes.E4A.Name(): {rank: 1, subRank: 0},
			machinetypes.N4A.Name(): {rank: 1, subRank: 1},
			machinetypes.C4A.Name(): {rank: 1, subRank: 2},
			machinetypes.EK.Name():  {rank: 2, subRank: 0},
			machinetypes.E2.Name():  {rank: 2, subRank: 1},
			machinetypes.E4.Name():  {rank: 2, subRank: 2},
		})
	})

	t.Run("experiment disabled falls back to zero subRank and alphabetical capping", func(t *testing.T) {
		for _, disableFlag := range []string{
			experiments.FlexAdvisorPodFamilySequentialOrderEnabledFlag,
			experiments.FlexAdvisorPodFamilySequentialOrderMinCAVersionFlag,
		} {
			t.Run(disableFlag, func(t *testing.T) {
				optionsTracker := optstracking.TestOptionsTracker(
					options.AutoscalingOptions{},
					gkeclient.Cluster{},
					experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{disableFlag: false}, map[string]string{}),
				)

				gUncapped := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{armCcc}), defaultProvider, optionsTracker, WithMaxInstanceConfigs(1000))
				uncapped, errs := gUncapped.generateInstanceConfigs("arm-ccc")
				assert.Empty(t, errs)
				assert.NotNil(t, uncapped)
				assertConfigFamilyRanks(t, defaultProvider, uncapped.Configs, map[string]familyRankExpectation{
					machinetypes.E4A.Name(): {rank: 1, subRank: 0},
					machinetypes.N4A.Name(): {rank: 1, subRank: 0},
					machinetypes.C4A.Name(): {rank: 1, subRank: 0},
					machinetypes.G2.Name():  {rank: 2, subRank: 0},
				})

				// When capped to 5 configs with experiment disabled, c4a (alphabetically first) wins over e4a.
				gCapped := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{armCcc}), defaultProvider, optionsTracker, WithMaxInstanceConfigs(5))
				capped, errs := gCapped.generateInstanceConfigs("arm-ccc")
				assert.Empty(t, errs)
				assert.NotNil(t, capped)
				assertConfigFamilyRanks(t, defaultProvider, capped.Configs, map[string]familyRankExpectation{
					machinetypes.C4A.Name(): {rank: 1, subRank: 0},
				})
			})
		}
	})

	t.Run("same ruleGroup with podFamily and explicit rule preserves lowest subRank and merges zones", func(t *testing.T) {
		sameScoreCcc := newCcc("same-score-ccc",
			v1.Priority{
				PodFamily:     ptr.To(rules.GeneralPurposeArmPodFamily),
				PriorityScore: ptr.To(100),
				Spot:          ptr.To(true),
				Location:      &v1.Location{Zones: []string{"us-west1-a"}},
			},
			v1.Priority{
				MachineFamily: ptr.To(machinetypes.C4A.Name()),
				PriorityScore: ptr.To(100),
				Spot:          ptr.To(true),
				Location:      &v1.Location{Zones: []string{"us-west1-b"}},
			},
			v1.Priority{
				MachineType:   ptr.To("g2-standard-12"),
				PriorityScore: ptr.To(50),
				Spot:          ptr.To(true),
				Location:      &v1.Location{Zones: []string{"us-west1-a"}},
			},
		)

		provider := newMockInstanceConfigCloudProvider([]string{"us-west1-a", "us-west1-b"}, nil, machinetypes.E2, true, nil)
		g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{sameScoreCcc}), provider, defaultOptionsTracker, WithMaxInstanceConfigs(1000))
		generated, errs := g.generateInstanceConfigs("same-score-ccc")
		assert.Empty(t, errs)
		assert.NotNil(t, generated)
		// C4A is subRank 2 in the podFamily rule (us-west1-a), but subRank 0 in the explicit machineFamily rule (us-west1-b);
		// next priorityScore group (G2) gets rank 2 and subRank 0.
		assertConfigFamilyRanks(t, provider, generated.Configs, map[string]familyRankExpectation{
			machinetypes.C4A.Name(): {rank: 1, subRank: 0, zones: set.New("us-west1-a", "us-west1-b")},
			machinetypes.E4A.Name(): {rank: 1, subRank: 0, zones: set.New("us-west1-a")},
			machinetypes.N4A.Name(): {rank: 1, subRank: 1, zones: set.New("us-west1-a")},
			machinetypes.G2.Name():  {rank: 2, subRank: 0, zones: set.New("us-west1-a")},
		})
	})

	t.Run("general-purpose with extended fallbacks keeps e2 and e4 when capped at defaultMaxInstanceConfigs", func(t *testing.T) {
		gpCcc := newCcc("gp-ccc", v1.Priority{
			PodFamily: ptr.To(rules.GeneralPurposePodFamily),
		})
		provider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil, withExtendedFallbacksEnabled(true))
		g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{gpCcc}), provider, defaultOptionsTracker)
		generated, errs := g.generateInstanceConfigs("gp-ccc")
		assert.Empty(t, errs)
		assert.NotNil(t, generated)
		assert.Len(t, generated.Configs, defaultMaxInstanceConfigs)

		familiesFound := make(map[string]bool)
		for _, cfg := range generated.Configs {
			assert.Equal(t, 1, cfg.Rank())
			fam, err := provider.MachineConfigProvider().GetMachineFamilyFromMachineName(cfg.MachineType())
			if assert.NoError(t, err) {
				familiesFound[fam.Name()] = true
			}
		}
		assert.True(t, familiesFound[machinetypes.EK.Name()], "expected ek (subRank 0) to be present after capping")
		assert.True(t, familiesFound[machinetypes.E2.Name()], "expected e2 (subRank 1) to be present after capping")
		assert.True(t, familiesFound[machinetypes.E4.Name()], "expected e4 (subRank 2) to be present after capping")
		assert.False(t, familiesFound[machinetypes.C4D.Name()], "expected c4d (last fallback family, subRank 9) to be capped out")
	})
}

func TestMergeNewInstanceConfigs(t *testing.T) {
	newCfg := func(rank, subRank int, zones ...string) *api.InstanceConfig {
		cfg := api.NewInstanceConfig("n4-standard-4", "", 0, rank, instanceavailability.Standard, api.EmptyMaxRunDuration, api.WithSubRank(subRank))
		for _, z := range zones {
			cfg.InsertZone(z)
		}
		return cfg
	}

	for _, tc := range []struct {
		name            string
		existingRank    int
		existingSubRank int
		newRank         int
		newSubRank      int
		wantRank        int
		wantSubRank     int
	}{
		{
			name:            "new config has lower rank",
			existingRank:    3,
			existingSubRank: 0,
			newRank:         1,
			newSubRank:      2,
			wantRank:        1,
			wantSubRank:     2,
		},
		{
			name:            "existing config has lower rank",
			existingRank:    1,
			existingSubRank: 2,
			newRank:         3,
			newSubRank:      0,
			wantRank:        1,
			wantSubRank:     2,
		},
		{
			name:            "equal rank and new config has lower subRank",
			existingRank:    1,
			existingSubRank: 2,
			newRank:         1,
			newSubRank:      0,
			wantRank:        1,
			wantSubRank:     0,
		},
		{
			name:            "equal rank and existing config has lower subRank",
			existingRank:    1,
			existingSubRank: 0,
			newRank:         1,
			newSubRank:      2,
			wantRank:        1,
			wantSubRank:     0,
		},
		{
			name:            "equal rank and subRank",
			existingRank:    2,
			existingSubRank: 1,
			newRank:         2,
			newSubRank:      1,
			wantRank:        2,
			wantSubRank:     1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			existing := newCfg(tc.existingRank, tc.existingSubRank, "us-west1-a")
			incoming := newCfg(tc.newRank, tc.newSubRank, "us-west1-b")
			merged := mergeNewInstanceConfigs(
				map[string]*api.InstanceConfig{existing.Signature(): existing},
				[]*api.InstanceConfig{incoming},
			)
			got := merged[existing.Signature()]
			if assert.NotNil(t, got) {
				assert.Equal(t, tc.wantRank, got.Rank())
				assert.Equal(t, tc.wantSubRank, got.SubRank())
				assert.Equal(t, set.New("us-west1-a", "us-west1-b"), got.Zones())
			}
		})
	}
}

func TestSkipUnneededSpotConfigs_Experiment(t *testing.T) {
	onDemandCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "ondemand-ccc"},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{MachineType: ptr.To("e2-standard-2")},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-ccc"},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{MachineType: ptr.To("e2-standard-2"), Spot: ptr.To(true)},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	standardCfg := api.NewInstanceConfig("e2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
	standardCfg.InsertZone("us-west1-a")
	spotCfg := api.NewInstanceConfig("e2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration)
	spotCfg.InsertZone("us-west1-a")

	for _, tc := range []struct {
		name        string
		scope       string
		manager     experiments.Manager
		wantConfigs map[string]*api.InstanceConfig
	}{
		{
			name:    "experiment enabled by default - omits Spot when spot is not set",
			scope:   "ondemand-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature(): standardCfg,
			},
		},
		{
			name:  "experiment disabled via Enabled flag - generates both Standard and Spot when spot is not set",
			scope: "ondemand-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{experiments.FlexAdvisorSkipUnneededSpotConfigsEnabledFlag: false},
				nil,
			),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature(): standardCfg,
				spotCfg.Signature():     spotCfg,
			},
		},
		{
			name:  "experiment disabled via MinCAVersion flag - generates both Standard and Spot when spot is not set",
			scope: "ondemand-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{1, 35, 0, 0},
				nil,
				map[string]string{experiments.FlexAdvisorSkipUnneededSpotConfigsMinCAVersionFlag: "1.37.0-gke.100"},
			),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature(): standardCfg,
				spotCfg.Signature():     spotCfg,
			},
		},
		{
			name:  "experiment disabled - still generates only Spot when spot is true",
			scope: "spot-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{experiments.FlexAdvisorSkipUnneededSpotConfigsEnabledFlag: false},
				nil,
			),
			wantConfigs: map[string]*api.InstanceConfig{
				spotCfg.Signature(): spotCfg,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, tc.manager)
			g := NewInstanceConfigGenerator(context.Background(), lister.NewMockCrdLister([]crd.CRD{onDemandCrd, spotCrd}), provider, tracker)
			generated, errs := g.generateInstanceConfigs(tc.scope)
			assert.Empty(t, errs)
			if assert.NotNil(t, generated) {
				assert.Equal(t, tc.wantConfigs, generated.Configs)
			}
		})
	}
}

func TestExpandConfigsByMinEstimatedUptime(t *testing.T) {
	for _, tc := range []struct {
		name           string
		rule           rules.Rule
		manager        experiments.Manager
		wantSpotUptime int
	}{
		{
			name: "spot_rule_sets_only_spot_config",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(10)),
			),
			manager:        experiments.NewMockManager(),
			wantSpotUptime: 10,
		},
		{
			name:           "unset_spot_rule_with_default_flag_off_stays_unset",
			rule:           rules.NewRule(rules.WithSpotRule(ptr.To(true))),
			manager:        experiments.NewMockManager(),
			wantSpotUptime: 0,
		},
		{
			name:           "unset_spot_rule_with_default_flag_on_defaults_to_10m",
			rule:           rules.NewRule(rules.WithSpotRule(ptr.To(true))),
			manager:        experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantSpotUptime: 10,
		},
		{
			name: "unset_spot_rule_uses_configured_default_minutes_flag",
			rule: rules.NewRule(rules.WithSpotRule(ptr.To(true))),
			manager: experiments.NewMockManagerWithOptions(
				version.Version{1, 38, 0, 0},
				nil,
				map[string]string{
					experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
					experiments.FlexAdvisorDefaultSpotUptimeMinutesFlag:      "60",
				},
			),
			wantSpotUptime: 60,
		},
		{
			name: "explicit_1m_overrides_10m_default",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(1)),
			),
			manager:        experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantSpotUptime: 1,
		},
		{
			name: "explicit_10m_preserved_when_default_flag_on",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(10)),
			),
			manager:        experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantSpotUptime: 10,
		},
		{
			name: "explicit_60m_overrides_10m_default",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(60)),
			),
			manager:        experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantSpotUptime: 60,
		},
		{
			name: "explicit_0_is_not_overwritten_by_10m_default",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(0)),
			),
			manager:        experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantSpotUptime: 0,
		},
		{
			name: "arbitrary_value_passes_through_without_validation",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(123123)),
			),
			manager:        experiments.NewMockManager(),
			wantSpotUptime: 123123,
		},
		{
			name: "kill_switch_off_ignores_explicit_uptime_and_default_flag",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(true)),
				rules.WithMinEstimatedUptimeRule(ptr.To(60)),
			),
			manager: experiments.NewMockManagerWithOptions(
				version.Version{1, 38, 0, 0},
				map[string]bool{
					experiments.FlexAdvisorSpotUptimeEnabledFlag: false,
				},
				map[string]string{
					experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: "0.0.0",
				},
			),
			wantSpotUptime: 0,
		},
		{
			name: "non_spot_rule_ignores_min_estimated_uptime",
			rule: rules.NewRule(
				rules.WithSpotRule(ptr.To(false)),
				rules.WithMinEstimatedUptimeRule(ptr.To(60)),
			),
			manager:        experiments.NewMockManager(),
			wantSpotUptime: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spotCfg := api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration)
			standardCfg := api.NewInstanceConfig("n2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, tc.manager)
			g := &instanceConfigGenerator{optionsTracker: tracker}

			configs := g.expandConfigsByMinEstimatedUptime(tc.rule, []*api.InstanceConfig{spotCfg, standardCfg})
			assert.Len(t, configs, 2)
			assert.Equal(t, tc.wantSpotUptime, spotCfg.MinEstimatedUptime())
			assert.Equal(t, 0, standardCfg.MinEstimatedUptime())
		})
	}
}

func TestGenerateInstanceConfigs_MinEstimatedUptimeMinutes(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	spotWith1MinUptimeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-1m-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(1),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotWith10MinUptimeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-10m-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(10),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotWithUptimeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotWithoutUptimeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-no-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	nonSpotWithUptimeCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "nonspot-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotFallbackToStandardCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-fallback-standard-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(false),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	collidingSpotPrioritiesCrd := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "colliding-spot-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
					Location:    &v1.Location{Zones: []string{"us-west1-a"}},
				},
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
					Location:    &v1.Location{Zones: []string{"us-west1-b"}},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotWith1MinUptimeCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Spot,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
		api.WithMinEstimatedSpotUptime(1),
	)
	spotWith10MinUptimeCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Spot,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
		api.WithMinEstimatedSpotUptime(10),
	)
	spotWithUptimeCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Spot,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
		api.WithMinEstimatedSpotUptime(60),
	)
	spotWithoutUptimeCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Spot,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
	)
	standardCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Standard,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
	)
	standardRank2Cfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		2,
		instanceavailability.Standard,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a"),
	)
	spotMergedZonesCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2",
		"",
		0,
		1,
		instanceavailability.Spot,
		api.EmptyMaxRunDuration,
		set.New("us-west1-a", "us-west1-b"),
		api.WithMinEstimatedSpotUptime(60),
	)

	for _, tc := range []struct {
		name        string
		scope       string
		manager     experiments.Manager
		wantConfigs map[string]*api.InstanceConfig
	}{
		{
			name:    "spot_1m_propagates_1m",
			scope:   "spot-1m-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWith1MinUptimeCfg.Signature(): spotWith1MinUptimeCfg,
			},
		},
		{
			name:    "spot_10m_propagates_10m",
			scope:   "spot-10m-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWith10MinUptimeCfg.Signature(): spotWith10MinUptimeCfg,
			},
		},
		{
			name:    "spot_60m_propagates_60m",
			scope:   "spot-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWithUptimeCfg.Signature(): spotWithUptimeCfg,
			},
		},
		{
			name:  "spot_60m_with_skip_unneeded_spot_disabled_propagates_60m",
			scope: "spot-uptime-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{experiments.FlexAdvisorSkipUnneededSpotConfigsEnabledFlag: false},
				nil,
			),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWithUptimeCfg.Signature(): spotWithUptimeCfg,
			},
		},
		{
			name:    "unset_spot_with_default_flag_off_stays_unset",
			scope:   "spot-no-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWithoutUptimeCfg.Signature(): spotWithoutUptimeCfg,
			},
		},
		{
			name:    "unset_spot_with_default_flag_on_defaults_to_10m",
			scope:   "spot-no-uptime-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWith10MinUptimeCfg.Signature(): spotWith10MinUptimeCfg,
			},
		},
		{
			name:    "explicit_1m_kept_when_default_flag_on",
			scope:   "spot-1m-uptime-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWith1MinUptimeCfg.Signature(): spotWith1MinUptimeCfg,
			},
		},
		{
			name:    "explicit_60m_kept_when_default_flag_on",
			scope:   "spot-uptime-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWithUptimeCfg.Signature(): spotWithUptimeCfg,
			},
		},
		{
			name:    "non_spot_stays_unset_when_default_flag_on",
			scope:   "nonspot-uptime-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature(): standardCfg,
			},
		},
		{
			name:    "non_spot_does_not_propagate_min_estimated_uptime",
			scope:   "nonspot-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature(): standardCfg,
			},
		},
		{
			name:  "non_spot_with_skip_unneeded_spot_disabled_does_not_propagate_min_estimated_uptime",
			scope: "nonspot-uptime-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{experiments.FlexAdvisorSkipUnneededSpotConfigsEnabledFlag: false},
				nil,
			),
			wantConfigs: map[string]*api.InstanceConfig{
				standardCfg.Signature():          standardCfg,
				spotWithoutUptimeCfg.Signature(): spotWithoutUptimeCfg,
			},
		},
		{
			name:    "spot_and_standard_fallback_keep_separate_configs",
			scope:   "spot-fallback-standard-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotWithUptimeCfg.Signature(): spotWithUptimeCfg,
				standardRank2Cfg.Signature():  standardRank2Cfg,
			},
		},
		{
			name:    "colliding_spot_priorities_keep_spot_uptime_and_union_zones",
			scope:   "colliding-spot-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotMergedZonesCfg.Signature(): spotMergedZonesCfg,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider([]string{"us-west1-a"}, nil, machinetypes.E2, true, nil)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, tc.manager)
			g := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{
				spotWith1MinUptimeCrd,
				spotWith10MinUptimeCrd,
				spotWithUptimeCrd,
				spotWithoutUptimeCrd,
				nonSpotWithUptimeCrd,
				spotFallbackToStandardCrd,
				collidingSpotPrioritiesCrd,
			}), provider, tracker)
			generated, errs := g.generateInstanceConfigs(tc.scope)
			assert.Empty(t, errs)
			if assert.NotNil(t, generated) {
				assert.Equal(t, tc.wantConfigs, generated.Configs)
			}
		})
	}
}

func TestGenerateInstanceConfigs_NodePoolsMinEstimatedSpotUptime(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	spotE2MIG := gke.NewTestGkeMigBuilder().
		SetNodePoolName("spot-e2-pool").
		SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-west1-a"}, MachineType: "e2-standard-2", Spot: true}).
		Build()
	spotN2MIG := gke.NewTestGkeMigBuilder().
		SetNodePoolName("spot-n2-pool").
		SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-west1-a"}, MachineType: "n2-standard-2", Spot: true}).
		Build()
	standardE2MIG := gke.NewTestGkeMigBuilder().
		SetNodePoolName("standard-e2-pool").
		SetSpec(&gkeclient.NodePoolSpec{Locations: []string{"us-west1-a"}, MachineType: "e2-standard-2", Spot: false}).
		Build()

	spotNodePoolOnlyWithUptimeCRD := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-np-only-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{Nodepools: []string{"spot-e2-pool"}},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotNodePoolOnlyUnsetCRD := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-np-only-unset-ccc"},
		Spec: v1.ComputeClassSpec{
			Priorities: []v1.Priority{
				{Nodepools: []string{"spot-e2-pool"}},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	standardNodePoolOnlyWithUptimeCRD := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "standard-np-only-uptime-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{Nodepools: []string{"standard-e2-pool"}},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotNodePoolAndSameShapeSpotPriorityCRD := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-np-same-shape-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{Nodepools: []string{"spot-e2-pool"}},
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
					Location:    &v1.Location{Zones: []string{"us-west1-b"}},
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotNodePoolAndDistinctShapeSpotPriorityCRD := ccc.NewCccCrd(&v1.ComputeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-np-distinct-shape-ccc"},
		Spec: v1.ComputeClassSpec{
			PriorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			Priorities: []v1.Priority{
				{Nodepools: []string{"spot-n2-pool"}},
				{
					MachineType: ptr.To("e2-standard-2"),
					Spot:        ptr.To(true),
				},
			},
		},
	}, "", false, crd.TestDefaultDataProvider(), nil)

	spotE2With60MinCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a"), api.WithMinEstimatedSpotUptime(60),
	)
	spotE2With10MinCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a"), api.WithMinEstimatedSpotUptime(10),
	)
	spotE2UnsetCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a"),
	)
	standardE2UnsetCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-west1-a"),
	)
	spotE2MergedZones60MinCfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a", "us-west1-b"), api.WithMinEstimatedSpotUptime(60),
	)
	spotN2With60MinRank1Cfg := api.NewInstanceConfigWithZones(
		"n2-standard-2", "", 0, 1, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a"), api.WithMinEstimatedSpotUptime(60),
	)
	spotE2With60MinRank2Cfg := api.NewInstanceConfigWithZones(
		"e2-standard-2", "", 0, 2, instanceavailability.Spot, api.EmptyMaxRunDuration, set.New("us-west1-a"), api.WithMinEstimatedSpotUptime(60),
	)

	for _, tc := range []struct {
		name        string
		scope       string
		manager     experiments.Manager
		wantConfigs map[string]*api.InstanceConfig
	}{
		{
			name:    "spot_nodepool_only_uses_ccc_uptime",
			scope:   "spot-np-only-uptime-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotE2With60MinCfg.Signature(): spotE2With60MinCfg,
			},
		},
		{
			name:    "spot_nodepool_only_unset_with_default_flag_off_stays_unset",
			scope:   "spot-np-only-unset-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotE2UnsetCfg.Signature(): spotE2UnsetCfg,
			},
		},
		{
			name:    "spot_nodepool_only_unset_with_default_flag_on_uses_default_10m",
			scope:   "spot-np-only-unset-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				spotE2With10MinCfg.Signature(): spotE2With10MinCfg,
			},
		},
		{
			name:    "standard_nodepool_only_stays_unset",
			scope:   "standard-np-only-uptime-ccc",
			manager: experiments.NewMockManager(experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag),
			wantConfigs: map[string]*api.InstanceConfig{
				standardE2UnsetCfg.Signature(): standardE2UnsetCfg,
			},
		},
		{
			name:    "spot_nodepool_and_same_shape_spot_priority_share_60m_and_union_zones",
			scope:   "spot-np-same-shape-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotE2MergedZones60MinCfg.Signature(): spotE2MergedZones60MinCfg,
			},
		},
		{
			name:    "spot_nodepool_and_distinct_shape_spot_priority_both_get_60m",
			scope:   "spot-np-distinct-shape-ccc",
			manager: experiments.NewMockManager(),
			wantConfigs: map[string]*api.InstanceConfig{
				spotN2With60MinRank1Cfg.Signature(): spotN2With60MinRank1Cfg,
				spotE2With60MinRank2Cfg.Signature(): spotE2With60MinRank2Cfg,
			},
		},
		{
			name:  "spot_nodepool_with_spot_uptime_disabled_stays_unset",
			scope: "spot-np-only-uptime-ccc",
			manager: experiments.NewMockManagerWithOptions(
				version.Version{},
				map[string]bool{
					experiments.FlexAdvisorSpotUptimeEnabledFlag:             false,
					experiments.FlexAdvisorDefaultSpotUptimeMinCAVersionFlag: true,
				},
				nil,
			),
			wantConfigs: map[string]*api.InstanceConfig{
				spotE2UnsetCfg.Signature(): spotE2UnsetCfg,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := newMockInstanceConfigCloudProvider(
				[]string{"us-west1-a"},
				[]*gke.GkeMig{spotE2MIG, spotN2MIG, standardE2MIG},
				machinetypes.E2,
				true,
				nil,
			)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, tc.manager)
			g := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{
				spotNodePoolOnlyWithUptimeCRD,
				spotNodePoolOnlyUnsetCRD,
				standardNodePoolOnlyWithUptimeCRD,
				spotNodePoolAndSameShapeSpotPriorityCRD,
				spotNodePoolAndDistinctShapeSpotPriorityCRD,
			}), provider, tracker)
			generated, errs := g.generateInstanceConfigs(tc.scope)
			if len(errs) != 0 {
				t.Errorf("generateInstanceConfigs(%q) errs = %v, want empty", tc.scope, errs)
			}
			if generated == nil {
				t.Fatalf("generateInstanceConfigs(%q) = nil, want non-nil artifacts", tc.scope)
			}
			if diff := cmp.Diff(tc.wantConfigs, generated.Configs, cmp.AllowUnexported(api.InstanceConfig{})); diff != "" {
				t.Errorf("generateInstanceConfigs(%q) configs diff (-want +got):\n%s", tc.scope, diff)
			}
		})
	}
}

// TestGenerateInstanceConfigs_CustomMachineType verifies that ComputeClass
// priorities specifying custom machine types generate InstanceConfigs across
// all cluster zones (or explicit Location.Zones) without GetMachineType zone
// filtering, while predefined machine types remain zone-filtered and return
// ErrMachineUnavailableInZones when unavailable in all zones.
func TestGenerateInstanceConfigs_CustomMachineType(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	customMIG := gke.NewTestGkeMigBuilder().
		SetNodePoolName("custom-n2-pool").
		SetSpec(&gkeclient.NodePoolSpec{
			Locations:   []string{"us-central1-a"},
			MachineType: "n2-custom-4-16384",
		}).
		Build()

	availableMachineTypes := map[string]set.Set[string]{
		"n2-standard-4": set.New("us-central1-a", "us-central1-b"),
	}

	for _, tc := range []struct {
		name             string
		priorityDefaults *v1.PriorityDefaults
		priority         v1.Priority
		wantConfigs      map[string]*api.InstanceConfig
		wantErrs         []error
	}{
		{
			name:     "nodepools_with_custom_machine_type",
			priority: v1.Priority{Nodepools: []string{"custom-n2-pool"}},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-custom-4-16384", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a")),
			}),
		},
		{
			name:     "predefined_machine_type_rule",
			priority: v1.Priority{MachineType: ptr.To("n2-standard-4")},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-standard-4", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b")),
			}),
		},
		{
			name:        "predefined_machine_type_unavailable_in_all_zones",
			priority:    v1.Priority{MachineType: ptr.To("n4-standard-4")},
			wantConfigs: testInstanceConfigMap(nil),
			wantErrs: []error{
				&ErrMachineUnavailableInZones{MachineType: "n4-standard-4"},
			},
		},
		{
			name:     "custom_machine_type_rule",
			priority: v1.Priority{MachineType: ptr.To("n2-custom-4-16384")},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-custom-4-16384", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-f")),
			}),
		},
		{
			name: "custom_machine_type_with_location_zones",
			priority: v1.Priority{
				MachineType: ptr.To("n2-custom-80-327680"),
				Location:    &v1.Location{Zones: []string{"us-central1-a"}},
			},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("n2-custom-80-327680", "", 0, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a")),
			}),
		},
		{
			name: "n1_custom_extended_memory_gpu_rule",
			priority: v1.Priority{
				MachineType: ptr.To("custom-4-16384-ext"),
				Gpu: &v1.GPU{
					Type:  "nvidia-tesla-t4",
					Count: 1,
				},
			},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones("custom-4-16384-ext", "nvidia-tesla-t4", 1, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, set.New("us-central1-a", "us-central1-b", "us-central1-f")),
			}),
		},
		{
			name: "spot_custom_machine_type_with_min_estimated_uptime",
			priorityDefaults: &v1.PriorityDefaults{
				MinEstimatedSpotUptimeMinutes: ptr.To(60),
			},
			priority: v1.Priority{
				MachineType: ptr.To("n2-custom-4-16384"),
				Spot:        ptr.To(true),
			},
			wantConfigs: testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones(
					"n2-custom-4-16384",
					"",
					0,
					1,
					instanceavailability.Spot,
					api.EmptyMaxRunDuration,
					set.New("us-central1-a", "us-central1-b", "us-central1-f"),
					api.WithMinEstimatedSpotUptime(60),
				),
			}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computeClassCRD := ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
				Spec: v1.ComputeClassSpec{
					PriorityDefaults: tc.priorityDefaults,
					Priorities:       []v1.Priority{tc.priority},
				},
			}, "", false, crd.TestDefaultDataProvider(), nil)

			initialMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			assert.NoError(t, err)

			provider := newMockInstanceConfigCloudProvider([]string{"us-central1-a", "us-central1-b", "us-central1-f"}, []*gke.GkeMig{customMIG}, machinetypes.N2, false, availableMachineTypes)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{computeClassCRD}), provider, tracker)

			generated, errs := generator.generateInstanceConfigs("test-ccc")
			updatedMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			assert.NoError(t, err)

			assert.ElementsMatch(t, tc.wantErrs, errs)
			if assert.NotNil(t, generated) {
				assert.Equal(t, tc.wantConfigs, generated.Configs)
			}
			assert.Zero(t, updatedMetric-initialMetric)
		})
	}
}

// TestGenerateInstanceConfigs_GPUFamilyCustomMachineType verifies that G2
// custom machine types resolve GPU metadata from an explicit gpu request or
// fall back to the sibling g2-standard-<vcpu> predefined type when gpu is
// omitted.
func TestGenerateInstanceConfigs_GPUFamilyCustomMachineType(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	const scope = "g2-custom-ccc"
	zones := []string{"us-central1-a", "us-central1-b"}
	wantZones := set.New(zones...)

	for _, tc := range []struct {
		name         string
		priority     v1.Priority
		wantGPUCount int
	}{
		{
			name: "g2_custom_4_explicit_1_l4",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-4-16384"),
				Gpu:         &v1.GPU{Type: "nvidia-l4", Count: 1},
			},
			wantGPUCount: 1,
		},
		{
			name: "g2_custom_28_explicit_2_l4",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-28-114688"),
				Gpu:         &v1.GPU{Type: "nvidia-l4", Count: 2},
			},
			wantGPUCount: 2,
		},
		{
			name: "g2_custom_24_explicit_1_l4",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu:         &v1.GPU{Type: "nvidia-l4", Count: 1},
			},
			wantGPUCount: 1,
		},
		{
			name: "g2_custom_24_explicit_2_l4",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu:         &v1.GPU{Type: "nvidia-l4", Count: 2},
			},
			wantGPUCount: 2,
		},
		{
			name: "g2_custom_24_explicit_1_l4_time_sharing",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu: &v1.GPU{
					Type:  "nvidia-l4",
					Count: 1,
					GpuSharing: &v1.GpuSharing{
						SharingStrategy:        "TIME_SHARING",
						MaxSharedClientsPerGPU: 4,
					},
				},
			},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_4_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-4-32768")},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_8_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-8-40960")},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_12_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-12-53248")},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_16_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-16-61440")},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_24_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-24-98304")},
			wantGPUCount: 2,
		},
		{
			name:         "g2_custom_32_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-32-122880")},
			wantGPUCount: 1,
		},
		{
			name:         "g2_custom_48_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-48-196608")},
			wantGPUCount: 4,
		},
		{
			name:         "g2_custom_96_omitted_gpu",
			priority:     v1.Priority{MachineType: ptr.To("g2-custom-96-393216")},
			wantGPUCount: 8,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computeClassCRD := ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{Name: scope},
				Spec:       v1.ComputeClassSpec{Priorities: []v1.Priority{tc.priority}},
			}, "", false, crd.TestDefaultDataProvider(), nil)

			initialMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			if err != nil {
				t.Fatalf("initial GetFlexAdvisorGenerationErrorsCountForTest(ZeroConfigsGeneratedForRule) failed: %v", err)
			}

			provider := newMockInstanceConfigCloudProvider(zones, nil, machinetypes.N2, false, nil)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{computeClassCRD}), provider, tracker)

			generated, errs := generator.generateInstanceConfigs(scope)
			updatedMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			if err != nil {
				t.Fatalf("post-generation GetFlexAdvisorGenerationErrorsCountForTest(ZeroConfigsGeneratedForRule) failed: %v", err)
			}

			if len(errs) != 0 {
				t.Errorf("generateInstanceConfigs(%q) [%s] errs = %v, want empty", scope, tc.name, errs)
			}
			if generated == nil {
				t.Fatalf("generateInstanceConfigs(%q) [%s] = nil, want non-nil artifacts", scope, tc.name)
			}
			wantConfigs := testInstanceConfigMap([]*api.InstanceConfig{
				api.NewInstanceConfigWithZones(*tc.priority.MachineType, "nvidia-l4", tc.wantGPUCount, 1, instanceavailability.Standard, api.EmptyMaxRunDuration, wantZones),
			})
			if diff := cmp.Diff(wantConfigs, generated.Configs, cmp.AllowUnexported(api.InstanceConfig{})); diff != "" {
				t.Errorf("generateInstanceConfigs(%q) [%s] configs diff (-want +got):\n%s", scope, tc.name, diff)
			}
			if gotDelta := updatedMetric - initialMetric; gotDelta != 0 {
				t.Errorf("generateInstanceConfigs(%q) [%s] ZeroConfigsGeneratedForRule delta = %v, want 0", scope, tc.name, gotDelta)
			}
		})
	}
}

// TestGenerateInstanceConfigs_GPUFamilyCustomMachineTypeSkipped verifies that
// GPU-family custom shapes with no matching predefined sibling or with invalid
// or partial GPU requests are skipped without emitting CPU-only configs,
// returning descriptive errors when rejected by resolveCustomMachineGPU.
func TestGenerateInstanceConfigs_GPUFamilyCustomMachineTypeSkipped(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	const scope = "gpu-custom-ccc"
	zones := []string{"us-central1-a", "us-central1-b"}

	for _, tc := range []struct {
		name     string
		priority v1.Priority
		wantErr  bool
	}{
		{
			name:     "g2_custom_unknown_vcpu_omitted_gpu",
			priority: v1.Priority{MachineType: ptr.To("g2-custom-7-28672")},
			wantErr:  true,
		},
		{
			name:     "a2_custom_omitted_gpu",
			priority: v1.Priority{MachineType: ptr.To("a2-custom-12-87040")},
			wantErr:  true,
		},
		{
			name: "g2_custom_invalid_gpu_count",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-4-16384"),
				Gpu:         &v1.GPU{Type: "nvidia-l4", Count: 3},
			},
			wantErr: true,
		},
		{
			name: "g2_custom_incompatible_gpu_type",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-4-16384"),
				Gpu:         &v1.GPU{Type: "nvidia-tesla-t4", Count: 1},
			},
		},
		{
			name: "g2_custom_partial_gpu_missing_count",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu:         &v1.GPU{Type: "nvidia-l4"},
			},
			wantErr: true,
		},
		{
			name: "g2_custom_partial_gpu_missing_type",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu:         &v1.GPU{Count: 1},
			},
			wantErr: true,
		},
		{
			name: "g2_custom_partial_gpu_driver_only",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu:         &v1.GPU{DriverVersion: "latest"},
			},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computeClassCRD := ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{Name: scope},
				Spec:       v1.ComputeClassSpec{Priorities: []v1.Priority{tc.priority}},
			}, "", false, crd.TestDefaultDataProvider(), nil)

			initialMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			if err != nil {
				t.Fatalf("initial GetFlexAdvisorGenerationErrorsCountForTest(ZeroConfigsGeneratedForRule) failed: %v", err)
			}

			provider := newMockInstanceConfigCloudProvider(zones, nil, machinetypes.N2, false, nil)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, experiments.NewMockManager())
			generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{computeClassCRD}), provider, tracker)

			generated, errs := generator.generateInstanceConfigs(scope)
			updatedMetric, err := metrics.GetFlexAdvisorGenerationErrorsCountForTest(metrics.ZeroConfigsGeneratedForRule)
			if err != nil {
				t.Fatalf("post-generation GetFlexAdvisorGenerationErrorsCountForTest(ZeroConfigsGeneratedForRule) failed: %v", err)
			}

			if !tc.wantErr {
				if len(errs) != 0 {
					t.Errorf("generateInstanceConfigs(%q) [%s] errs = %v, want empty", scope, tc.name, errs)
				}
			} else if len(errs) != 1 {
				t.Errorf("generateInstanceConfigs(%q) [%s] errs = %v, want 1 error", scope, tc.name, errs)
			}
			if generated == nil {
				t.Fatalf("generateInstanceConfigs(%q) [%s] = nil, want non-nil artifacts", scope, tc.name)
			}
			if len(generated.Configs) != 0 {
				t.Errorf("generateInstanceConfigs(%q) [%s] configs = %v, want empty", scope, tc.name, slices.Sorted(maps.Keys(generated.Configs)))
			}
			if gotDelta := updatedMetric - initialMetric; gotDelta != 1 {
				t.Errorf("generateInstanceConfigs(%q) [%s] ZeroConfigsGeneratedForRule delta = %v, want 1", scope, tc.name, gotDelta)
			}
			if provider.getMachineTypeCallsQty != 0 {
				t.Errorf("generateInstanceConfigs(%q) [%s] GetMachineType call count = %d, want 0", scope, tc.name, provider.getMachineTypeCallsQty)
			}
		})
	}
}

// TestResolveCustomMachineGPU_Errors directly exercises every error category
// returned by resolveCustomMachineGPU, including the family-supported GPU guard
// that is normally pre-filtered upstream by AllMachineTypesWithCustom.
func TestResolveCustomMachineGPU_Errors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		machineType string
		family      machinetypes.MachineFamily
		req         machinetypes.GpuRequest
		wantErr     error
	}{
		{
			name:        "partial_gpu_request",
			machineType: "g2-custom-24-98304",
			family:      machinetypes.G2,
			req:         machinetypes.GpuRequest{Config: machinetypes.GpuConfig{GpuType: "nvidia-l4"}},
			wantErr:     errInvalidCustomMachineGPURequest,
		},
		{
			name:        "unsupported_gpu_type",
			machineType: "g2-custom-4-16384",
			family:      machinetypes.G2,
			req:         machinetypes.GpuRequest{Config: machinetypes.GpuConfig{GpuType: "nvidia-tesla-t4"}, PhysicalGPUCount: 1},
			wantErr:     errUnsupportedCustomMachineGPU,
		},
		{
			name:        "invalid_gpu_count",
			machineType: "g2-custom-4-16384",
			family:      machinetypes.G2,
			req:         machinetypes.GpuRequest{Config: machinetypes.GpuConfig{GpuType: "nvidia-l4"}, PhysicalGPUCount: 3},
			wantErr:     errUnsupportedCustomMachineGPU,
		},
		{
			name:        "unknown_sibling_vcpu",
			machineType: "g2-custom-7-28672",
			family:      machinetypes.G2,
			wantErr:     errMissingDefaultCustomMachineGPU,
		},
		{
			name:        "missing_standard_sibling_family",
			machineType: "a2-custom-12-87040",
			family:      machinetypes.A2,
			wantErr:     errMissingDefaultCustomMachineGPU,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt, err := machinetypes.ToCustomMachineType(tc.machineType)
			if err != nil {
				t.Fatalf("ToCustomMachineType(%q) [%s] failed: %v", tc.machineType, tc.name, err)
			}
			gotType, gotCount, err := resolveCustomMachineGPU(tc.req, mt, tc.family)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("resolveCustomMachineGPU(%v, %q, %q) [%s] err = %v, want %v", tc.req, mt.Name, tc.family.Name(), tc.name, err, tc.wantErr)
			}
			if gotType != "" || gotCount != 0 {
				t.Errorf("resolveCustomMachineGPU(%v, %q, %q) [%s] = (%q, %d), want (\"\", 0)", tc.req, mt.Name, tc.family.Name(), tc.name, gotType, gotCount)
			}
		})
	}
}

// TestGenerateInstanceConfigs_G2CustomMatchesNodePoolReference verifies that
// generated InstanceConfig keys for g2-custom-* priorities match the cache
// lookup keys produced by ConstructInstanceReferenceForScope.
func TestGenerateInstanceConfigs_G2CustomMatchesNodePoolReference(t *testing.T) {
	registerOnce.Do(metrics.RegisterAll)

	const scope = "g2-custom-ref-ccc"
	zones := []string{"us-central1-a", "us-central1-b"}
	manager := experiments.NewMockManager()

	for _, tc := range []struct {
		name        string
		priority    v1.Priority
		accelerator *container.AcceleratorConfig
	}{
		{
			name:     "omitted_gpu_matches_sibling_count",
			priority: v1.Priority{MachineType: ptr.To("g2-custom-24-98304")},
			accelerator: &container.AcceleratorConfig{
				AcceleratorType:  "nvidia-l4",
				AcceleratorCount: 2,
			},
		},
		{
			name: "explicit_gpu_with_time_sharing_matches_physical_count",
			priority: v1.Priority{
				MachineType: ptr.To("g2-custom-24-98304"),
				Gpu: &v1.GPU{
					Type:  "nvidia-l4",
					Count: 1,
					GpuSharing: &v1.GpuSharing{
						SharingStrategy:        "TIME_SHARING",
						MaxSharedClientsPerGPU: 4,
					},
				},
			},
			accelerator: &container.AcceleratorConfig{
				AcceleratorType:  "nvidia-l4",
				AcceleratorCount: 1,
				GpuSharingConfig: &container.GPUSharingConfig{
					GpuSharingStrategy:     "TIME_SHARING",
					MaxSharedClientsPerGpu: 4,
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			computeClassCRD := ccc.NewCccCrd(&v1.ComputeClass{
				ObjectMeta: metav1.ObjectMeta{Name: scope},
				Spec:       v1.ComputeClassSpec{Priorities: []v1.Priority{tc.priority}},
			}, "", false, crd.TestDefaultDataProvider(), nil)

			provider := newMockInstanceConfigCloudProvider(zones, nil, machinetypes.N2, false, nil)
			tracker := optstracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, manager)
			generator := NewInstanceConfigGenerator(t.Context(), lister.NewMockCrdLister([]crd.CRD{computeClassCRD}), provider, tracker)

			generated, errs := generator.generateInstanceConfigs(scope)
			if len(errs) != 0 {
				t.Errorf("generateInstanceConfigs(%q) [%s] errs = %v, want empty", scope, tc.name, errs)
			}
			if generated == nil {
				t.Fatalf("generateInstanceConfigs(%q) [%s] = nil, want non-nil artifacts", scope, tc.name)
			}

			mig := newTestMig(zones[0], *tc.priority.MachineType, map[string]string{gkelabels.ComputeClassLabel: scope}, false, false, []*container.AcceleratorConfig{tc.accelerator}, EmptyTpuType, EmptyTpuTopology, api.EmptyMaxRunDuration)
			ref, err := ConstructInstanceReferenceForScope(mig, scope, manager)
			if err != nil {
				t.Fatalf("ConstructInstanceReferenceForScope(%q) [%s] failed: %v", *tc.priority.MachineType, tc.name, err)
			}
			cfg, ok := generated.Configs[ref.InstanceConfigKey]
			if !ok {
				t.Fatalf("generateInstanceConfigs(%q) [%s] produced keys %v, want key %q", scope, tc.name, slices.Sorted(maps.Keys(generated.Configs)), ref.InstanceConfigKey)
			}
			if !cfg.Zones().Has(ref.Zone) {
				t.Errorf("generateInstanceConfigs(%q) [%s] config zones = %v, want zone %q", scope, tc.name, slices.Sorted(maps.Keys(cfg.Zones())), ref.Zone)
			}
		})
	}
}
