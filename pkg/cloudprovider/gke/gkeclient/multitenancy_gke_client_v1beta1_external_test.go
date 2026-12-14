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

package gkeclient_test

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	fakegke "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
)

func TestMTGKEClient_BYOSAdditionalNetworkConfigs(t *testing.T) {
	const (
		providerConfigName = "t1234-byos"
		tenantVPC          = "tenant-vpc"
		byosSubnet         = "custom-byos-subnet"
		extraSubnet        = "extra-subnet"
	)

	providerConfig := &multitenancy.ProviderConfig{
		Name: providerConfigName,
		NetworkConfig: &multitenancy.ProviderNetworkConfig{
			Network:    "projects/tenant-proj/global/networks/" + tenantVPC,
			Subnetwork: "projects/tenant-proj/regions/us-central1/subnetworks/" + byosSubnet,
			PodRange:   "byos-pod-range",
		},
	}

	for _, tc := range []struct {
		name               string
		acceptNetAPIField  bool
		wantPoolNetwork    string
		wantPoolSubnetwork string
	}{
		{
			name:               "network api fields enabled",
			acceptNetAPIField:  true,
			wantPoolNetwork:    providerConfig.NetworkConfig.Network,
			wantPoolSubnetwork: providerConfig.NetworkConfig.Subnetwork,
		},
		{
			name:               "network api fields disabled",
			acceptNetAPIField:  false,
			wantPoolNetwork:    "",
			wantPoolSubnetwork: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mtClient, apiClient := setupMTClient(t, tc.acceptNetAPIField, providerConfig)

			spec := &gkeclient.NodePoolSpec{
				ClusterSubnetwork: "cluster-default-subnet",
				Labels: map[string]string{
					multitenancy.ProviderConfigLabel: providerConfigName,
				},
				NetworkConfigs: []gkeclient.AdditionalNetworkConfig{
					{
						VPCNetName:     tenantVPC,
						VPCSubnetName:  byosSubnet,
						SubRange:       "extra-byos-pods",
						MaxPodsPerNode: 16,
					},
					{
						VPCNetName:     tenantVPC,
						VPCSubnetName:  extraSubnet,
						SubRange:       "extra-subnet-pods",
						MaxPodsPerNode: 32,
					},
				},
			}
			require.NoError(t, mtClient.CreateNodePool("nap-byos-pool", spec))

			gotPool := apiClient.MustGetNodePool(t, "nap-byos-pool")
			require.NotNil(t, gotPool.NetworkConfig)
			assert.Equal(t, tc.wantPoolNetwork, gotPool.NetworkConfig.Network)
			assert.Equal(t, tc.wantPoolSubnetwork, gotPool.NetworkConfig.Subnetwork)
			assert.Equal(t, providerConfig.NetworkConfig.PodRange, gotPool.NetworkConfig.PodRange)

			wantNodeNetworks := []*container.AdditionalNodeNetworkConfig{
				{
					Network:    tenantVPC,
					Subnetwork: extraSubnet,
				},
			}
			assert.Empty(t, cmp.Diff(wantNodeNetworks, gotPool.NetworkConfig.AdditionalNodeNetworkConfigs), "created node pool %q AdditionalNodeNetworkConfigs mismatch (-want +got)", "nap-byos-pool")

			wantPodNetworks := []*container.AdditionalPodNetworkConfig{
				{
					Subnetwork:        byosSubnet,
					SecondaryPodRange: "extra-byos-pods",
					MaxPodsPerNode:    &container.MaxPodsConstraint{MaxPodsPerNode: 16},
				},
				{
					Subnetwork:        extraSubnet,
					SecondaryPodRange: "extra-subnet-pods",
					MaxPodsPerNode:    &container.MaxPodsConstraint{MaxPodsPerNode: 32},
				},
			}
			assert.Empty(t, cmp.Diff(wantPodNetworks, gotPool.NetworkConfig.AdditionalPodNetworkConfigs), "created node pool %q AdditionalPodNetworkConfigs mismatch (-want +got)", "nap-byos-pool")
		})
	}
}

func setupMTClient(t *testing.T, acceptNetAPIField bool, providerConfig *multitenancy.ProviderConfig) (gkeclient.MultitenancyGKEClient, *fakegke.Client) {
	t.Helper()
	const testNapMaxNodes = 1000

	apiClient, err := fakegke.NewClient(nil, nil).
		WithProject("cluster-project").
		WithLocation("us-central1").
		WithCluster(&container.Cluster{
			Name:       "cluster-1",
			Network:    "cluster-vpc",
			Subnetwork: "cluster-default-subnet",
		})
	require.NoError(t, err)
	apiClient.DisableOperationDelay(true)

	expManager := experiments.NewMockManagerWithOptions(
		version.Version{},
		map[string]bool{experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag: acceptNetAPIField},
		map[string]string{},
	)
	mtClient, err := gkeclient.NewMultitenancyGkeClientV1beta1(
		apiClient,
		nil,
		"cluster-project",
		"us-central1",
		"cluster-1",
		machinetypes.NewMachineConfigProvider(nil),
		testNapMaxNodes,
		expManager,
		selfservice.NewRegistry(expManager),
	)
	require.NoError(t, err)

	require.NoError(t, mtClient.AddProviderConfig(providerConfig))
	return mtClient, apiClient
}
