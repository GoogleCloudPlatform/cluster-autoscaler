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

package gkeclient

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
)

func TestMTGKEClient(t *testing.T) {
	testCases := []struct {
		name                      string
		providerConfigsToAdd      []*multitenancy.ProviderConfig
		providerConfigsToDelete   []*multitenancy.ProviderConfig
		createNodepoolSpec        *NodePoolSpec
		expectCreateNodepoolError bool
		mockValidation            func(spec *NodePoolSpec) error
		experimentsManager        experiments.Manager
	}{
		{
			name: "happy_case",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			mockValidation: ensureMTNodepoolSpec(t, "projects/gketenancy-e2e-testing/global/networks/test-network", "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork", "test-pod-range"),
		},
		{
			// At the moment, we don't necessarily require the full resource
			// paths in Network and Subnet, so allow things to be flexible and
			// ensure resource names without complete path also work.
			name: "happy_case_having_subnetwork_without_complete_path",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "test-subnetwork", // Subnetwork does not specify the complete path.
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			mockValidation: ensureMTNodepoolSpec(t, "projects/gketenancy-e2e-testing/global/networks/test-network", "test-subnetwork", "test-pod-range"),
		},
		{
			name: "add_delete_same_provider_config",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
			},
			providerConfigsToDelete: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "test-subnetwork",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			expectCreateNodepoolError: true,
		},
		{
			name: "add_same_twice",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network2",
						Subnetwork: "test-subnetwork2",
						PodRange:   "test-pod-range2",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			mockValidation: ensureMTNodepoolSpec(t, "projects/gketenancy-e2e-testing/global/networks/test-network2", "test-subnetwork2", "test-pod-range2"),
		},
		{
			name: "create_nodepool_no_providerconfig",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{},
			mockValidation:     ensureNoMTLabels(t),
		},
		{
			name: "flag_false_network_subnet_exist",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag: false}, map[string]string{}),
			mockValidation:     ensureLegacyMTNodepoolSpec(t, "projects/gketenancy-e2e-testing/global/networks/test-network", "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork", "test-pod-range"),
		},
		{
			name: "flag_true_network_subnet_exist",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork",
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag: true}, map[string]string{}),
			mockValidation:     ensureMTNodepoolSpec(t, "projects/gketenancy-e2e-testing/global/networks/test-network", "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork", "test-pod-range"),
		},
		{
			// Shared VPC: network and subnetwork live in a host project; the full
			// paths must be preserved on the CreateNodePool spec while labels keep
			// short names.
			name: "flag_true_shared_vpc_preserves_full_paths",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/shared-vpc-host/global/networks/shared-network",
						Subnetwork: "projects/shared-vpc-host/regions/us-central1/subnetworks/shared-subnetwork",
						PodRange:   "shared-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			},
			experimentsManager: experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag: true}, map[string]string{}),
			mockValidation:     ensureMTNodepoolSpec(t, "projects/shared-vpc-host/global/networks/shared-network", "projects/shared-vpc-host/regions/us-central1/subnetworks/shared-subnetwork", "shared-pod-range"),
		},
		{
			name: "gke_managed_tenant_subnet_overrides_cluster_subnetwork",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-managed",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/tenant-proj/global/networks/gke-my-tenant-123-vpc",
						Subnetwork: "projects/tenant-proj/regions/us-central1/subnetworks/gke-my-tenant-123",
						PodRange:   "gke-my-tenant-123-pods",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				ClusterSubnetwork: "cluster-default-subnet",
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-managed",
				},
			},
			mockValidation: ensureMTNodepoolSpec(t, "projects/tenant-proj/global/networks/gke-my-tenant-123-vpc", "projects/tenant-proj/regions/us-central1/subnetworks/gke-my-tenant-123", "gke-my-tenant-123-pods"),
		},
		{
			name: "byos_tenant_subnet_overrides_cluster_subnetwork",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-byos",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/tenant-proj/global/networks/tenant-vpc",
						Subnetwork: "projects/tenant-proj/regions/us-central1/subnetworks/custom-byos-subnet",
						PodRange:   "byos-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				ClusterSubnetwork: "cluster-default-subnet",
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-byos",
				},
			},
			mockValidation: ensureMTNodepoolSpec(t, "projects/tenant-proj/global/networks/tenant-vpc", "projects/tenant-proj/regions/us-central1/subnetworks/custom-byos-subnet", "byos-pod-range"),
		},
		{
			name: "empty_providerconfig_subnetwork_preserves_cluster_subnetwork",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-empty-subnet",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/tenant-proj/global/networks/tenant-vpc",
						Subnetwork: "",
						PodRange:   "byos-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				ClusterSubnetwork: "cluster-default-subnet",
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-empty-subnet",
				},
			},
			mockValidation: checkMTNodepoolSpec(t, mtNodepoolSpecWant{
				network:           "projects/tenant-proj/global/networks/tenant-vpc",
				subnetwork:        "",
				podRange:          "byos-pod-range",
				clusterSubnetwork: "cluster-default-subnet",
			}),
		},
		{
			name: "create_nodepool_no_providerconfig_preserves_cluster_subnetwork",
			providerConfigsToAdd: []*multitenancy.ProviderConfig{
				{
					Name: "t1234-tenant1",
					NetworkConfig: &multitenancy.ProviderNetworkConfig{
						Network:    "projects/gketenancy-e2e-testing/global/networks/test-network",
						Subnetwork: "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/custom-byos-subnet",
						PodRange:   "test-pod-range",
					},
				},
			},
			createNodepoolSpec: &NodePoolSpec{
				ClusterSubnetwork: "cluster-default-subnet",
			},
			mockValidation: ensureNoMTLabelsWithClusterSubnetwork(t, "cluster-default-subnet"),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expManager := tc.experimentsManager
			if expManager == nil {
				expManager = experiments.NewMockManager()
			}
			mtGKEClient := &multitenancyGkeClientV1beta1{
				autoscalingGkeClient: &fakeGKEClient{
					createNodePoolMockValidation: tc.mockValidation,
				},
				providerConfigToNetworkConfig: map[string]*multitenancy.ProviderNetworkConfig{},
				experimentsManager:            expManager,
				mutex:                         sync.Mutex{},
			}
			for _, providerConfig := range tc.providerConfigsToAdd {
				assert.NoError(t, mtGKEClient.AddProviderConfig(providerConfig))
			}
			for _, providerConfig := range tc.providerConfigsToDelete {
				assert.NoError(t, mtGKEClient.DeleteProviderConfig(providerConfig))
			}
			err := mtGKEClient.CreateNodePool("test", tc.createNodepoolSpec)
			if tc.expectCreateNodepoolError != (err != nil) {
				t.Error(err.Error())
			}
		})
	}
}

type mtNodepoolSpecWant struct {
	network           string
	subnetwork        string
	podRange          string
	clusterSubnetwork string
}

func ensureMTNodepoolSpec(t *testing.T, network, subnetwork, podRange string) func(*NodePoolSpec) error {
	t.Helper()
	return checkMTNodepoolSpec(t, mtNodepoolSpecWant{
		network:           network,
		subnetwork:        subnetwork,
		podRange:          podRange,
		clusterSubnetwork: resourceNameFromFullPath(subnetwork),
	})
}

func checkMTNodepoolSpec(t *testing.T, want mtNodepoolSpecWant) func(*NodePoolSpec) error {
	t.Helper()
	return func(spec *NodePoolSpec) error {
		if spec.Network != want.network {
			return fmt.Errorf("got network: %v, want: %v", spec.Network, want.network)
		}
		if spec.Subnetwork != want.subnetwork {
			return fmt.Errorf("got subnetwork: %v, want: %v", spec.Subnetwork, want.subnetwork)
		}
		if spec.PodRange != want.podRange {
			return fmt.Errorf("got pod range: %v, want: %v", spec.PodRange, want.podRange)
		}
		vpcLabel := spec.Labels[multitenancy.VPCLabel]
		if vpcLabel != resourceNameFromFullPath(want.network) {
			return fmt.Errorf("got VPC label: %v, want: %v", vpcLabel, resourceNameFromFullPath(want.network))
		}
		subnetLabel := spec.Labels[multitenancy.SubnetLabel]
		if subnetLabel != resourceNameFromFullPath(want.subnetwork) {
			return fmt.Errorf("got Subnet label: %v, want: %v", subnetLabel, resourceNameFromFullPath(want.subnetwork))
		}
		if spec.ClusterSubnetwork != want.clusterSubnetwork {
			return fmt.Errorf("got cluster subnetwork: %v, want: %v", spec.ClusterSubnetwork, want.clusterSubnetwork)
		}
		return nil
	}
}

func ensureNoMTLabels(t *testing.T) func(*NodePoolSpec) error {
	t.Helper()
	return func(spec *NodePoolSpec) error {
		t.Helper()
		for label := range spec.Labels {
			if label == multitenancy.VPCLabel || label == multitenancy.SubnetLabel {
				return fmt.Errorf("got label: %v, want: no MT labels", label)
			}
		}
		if spec.PodIpv4CidrBlock != "" {
			return fmt.Errorf("got: %v, want: empty", spec.PodIpv4CidrBlock)
		}
		if spec.PodRange != "" {
			return fmt.Errorf("got: %v, want: empty", spec.PodRange)
		}
		return nil
	}
}

func ensureNoMTLabelsWithClusterSubnetwork(t *testing.T, want string) func(*NodePoolSpec) error {
	t.Helper()
	return func(spec *NodePoolSpec) error {
		t.Helper()
		if err := ensureNoMTLabels(t)(spec); err != nil {
			return err
		}
		if spec.ClusterSubnetwork != want {
			return fmt.Errorf("got cluster subnetwork: %v, want: %v", spec.ClusterSubnetwork, want)
		}
		return nil
	}
}

// TODO(go/big-unit-tests): Delete fakeGKEClient and migrate these tests to the
// shared fake in pkg/cloudprovider/gke/gkeclient/fake.
type fakeGKEClient struct {
	createNodePoolMockValidation func(spec *NodePoolSpec) error
}

var _ AutoscalingGkeClient = &fakeGKEClient{}

func (f *fakeGKEClient) GetCluster() (Cluster, error) {
	return Cluster{}, nil
}

func (f *fakeGKEClient) DeleteNodePool(pool string) error {
	return nil
}

func (f *fakeGKEClient) CreateNodePool(name string, spec *NodePoolSpec) error {
	return f.createNodePoolMockValidation(spec)
}

func (f *fakeGKEClient) UpdateNodePoolLabels(name string, labels map[string]string) error {
	return nil
}

func ensureLegacyMTNodepoolSpec(t *testing.T, network, subnetwork, podRange string) func(*NodePoolSpec) error {
	t.Helper()
	return func(spec *NodePoolSpec) error {
		t.Helper()
		if spec.Network != "" {
			return fmt.Errorf("got network: %v, want: empty", spec.Network)
		}
		if spec.Subnetwork != "" {
			return fmt.Errorf("got subnetwork: %v, want: empty", spec.Subnetwork)
		}
		if spec.PodRange != podRange {
			return fmt.Errorf("got pod range: %v, want: %v", spec.PodRange, podRange)
		}
		vpcLabel := spec.Labels[multitenancy.VPCLabel]
		if vpcLabel != resourceNameFromFullPath(network) {
			return fmt.Errorf("got VPC label: %v, want: %v", vpcLabel, resourceNameFromFullPath(network))
		}
		subnetLabel := spec.Labels[multitenancy.SubnetLabel]
		if subnetLabel != resourceNameFromFullPath(subnetwork) {
			return fmt.Errorf("got Subnet label: %v, want: %v", subnetLabel, resourceNameFromFullPath(subnetwork))
		}
		if spec.ClusterSubnetwork != resourceNameFromFullPath(subnetwork) {
			return fmt.Errorf("got cluster subnetwork: %v, want: %v", spec.ClusterSubnetwork, resourceNameFromFullPath(subnetwork))
		}
		return nil
	}
}

func TestAddProviderConfigRace(t *testing.T) {
	network := "projects/gketenancy-e2e-testing/global/networks/test-network"
	subnetwork := "projects/gketenancy-e2e-testing/regions/us-central1/subnetworks/test-subnetwork"
	podRange := "test-pod-range"

	mtGKEClient := &multitenancyGkeClientV1beta1{
		autoscalingGkeClient: &fakeGKEClient{
			createNodePoolMockValidation: ensureMTNodepoolSpec(t, network, subnetwork, podRange),
		},
		providerConfigToNetworkConfig: map[string]*multitenancy.ProviderNetworkConfig{},
		experimentsManager:            experiments.NewMockManager(),
		mutex:                         sync.Mutex{},
	}

	baseProviderConfig := &multitenancy.ProviderConfig{
		Name: "t1234-tenant1",
		NetworkConfig: &multitenancy.ProviderNetworkConfig{
			Network:    network,
			Subnetwork: subnetwork,
			PodRange:   podRange,
		},
	}
	assert.NoError(t, mtGKEClient.AddProviderConfig(baseProviderConfig))

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start
		for i := range 25 {
			pc := &multitenancy.ProviderConfig{
				Name: fmt.Sprintf("tenant-%d", i),
				NetworkConfig: &multitenancy.ProviderNetworkConfig{
					Network:    network,
					Subnetwork: subnetwork,
					PodRange:   podRange,
				},
			}
			assert.NoError(t, mtGKEClient.AddProviderConfig(pc))
			runtime.Gosched()
			assert.NoError(t, mtGKEClient.DeleteProviderConfig(pc))
			runtime.Gosched()
		}
	}()

	go func() {
		defer wg.Done()
		<-start
		for range 25 {
			spec := &NodePoolSpec{
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: "t1234-tenant1",
				},
			}
			err := mtGKEClient.CreateNodePool("test", spec)
			assert.NoError(t, err)
			assert.Equal(t, podRange, spec.PodRange)
			runtime.Gosched()
		}
	}()

	close(start)
	wg.Wait()
}
