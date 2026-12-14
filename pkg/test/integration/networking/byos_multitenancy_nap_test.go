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

package networking

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	netapi "github.com/GoogleCloudPlatform/gke-networking-api/apis/network/v1"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/pod"
	integration_synctest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/synctest"
	tu "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	providerConfigName  = "t1234-byos"
	tenantUID           = "tenant-uid-1"
	tenantVPC           = "tenant-vpc"
	byosSubnet          = "custom-byos-subnet"
	byosExtraPodNetName = "byos-extra-pod-net"
	extraSubnet         = "extra-subnet"
	extraSubnetNetName  = "extra-subnet-net"
)

func TestBYOSMultitenancyNapCreatesPoolOnProviderConfigSubnet(t *testing.T) {
	providerConfig := &multitenancy.ProviderConfig{
		Name:          providerConfigName,
		ProjectID:     "tenant-proj",
		ProjectNumber: 1234,
		NetworkConfig: &multitenancy.ProviderNetworkConfig{
			Network:    "projects/tenant-proj/global/networks/" + tenantVPC,
			Subnetwork: "projects/tenant-proj/regions/us-central1/subnetworks/" + byosSubnet,
			PodRange:   "byos-pod-range",
		},
	}
	testConfig := newBYOSMultitenancyTestConfig(
		providerConfig,
		newPodNetworkParamSet(podNetworkParamSetSpec{
			name:     byosExtraPodNetName,
			vpc:      tenantVPC,
			subnet:   byosSubnet,
			podRange: "extra-byos-pods",
		}),
		newPodNetworkParamSet(podNetworkParamSetSpec{
			name:     extraSubnetNetName,
			vpc:      tenantVPC,
			subnet:   extraSubnet,
			podRange: "extra-subnet-pods",
		}),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		p := tu.BuildTestPod("byos-pod-1", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{
				multitenancy.ProviderConfigLabel: providerConfigName,
				multitenancy.TenantUIDLabel:      tenantUID,
			}),
			withMultiNetworks(byosExtraPodNetName, extraSubnetNetName),
		)
		infra.Fakes.K8s.AddPod(p)

		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		cluster := integration.GetTestCluster(t, infra, testConfig)
		require.Len(t, cluster.NodePools, 1, "expected exactly one NAP-created BYOS node pool")
		np := cluster.NodePools[0]
		require.NotNil(t, np.NetworkConfig, "expected NetworkConfig on the autoprovisioned BYOS node pool")
		assert.Equal(t, providerConfig.NetworkConfig.Subnetwork, np.NetworkConfig.Subnetwork)

		wantNodeNetworks := []*container.AdditionalNodeNetworkConfig{
			{
				Network:    tenantVPC,
				Subnetwork: extraSubnet,
			},
		}
		assert.Empty(t, cmp.Diff(wantNodeNetworks, np.NetworkConfig.AdditionalNodeNetworkConfigs), "BYOS primary subnet must be excluded from AdditionalNodeNetworkConfigs (-want +got)")
	})
}

func TestBYOSMultitenancyScaleUpExistingPoolAfterRefresh(t *testing.T) {
	providerConfig := &multitenancy.ProviderConfig{
		Name:          providerConfigName,
		ProjectID:     "tenant-proj",
		ProjectNumber: 1234,
		NetworkConfig: &multitenancy.ProviderNetworkConfig{
			Network:    "projects/tenant-proj/global/networks/" + tenantVPC,
			Subnetwork: "projects/tenant-proj/regions/us-central1/subnetworks/" + byosSubnet,
			PodRange:   "byos-pod-range",
		},
	}
	testConfig := newBYOSMultitenancyTestConfig(
		providerConfig,
		newPodNetworkParamSet(podNetworkParamSetSpec{
			name:     byosExtraPodNetName,
			vpc:      tenantVPC,
			subnet:   byosSubnet,
			podRange: "extra-byos-pods",
		}),
		newPodNetworkParamSet(podNetworkParamSetSpec{
			name:     extraSubnetNetName,
			vpc:      tenantVPC,
			subnet:   extraSubnet,
			podRange: "extra-subnet-pods",
		}),
	)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer integration_synctest.TearDown(cancel)
		infra := integration.SetupInfrastructure(ctx, t)
		autoscaler := integration.MustSetupAutoscaler(ctx, t, testConfig, infra)

		pod1 := tu.BuildTestPod("byos-pod-1", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{
				multitenancy.ProviderConfigLabel: providerConfigName,
				multitenancy.TenantUIDLabel:      tenantUID,
			}),
			withMultiNetworks(byosExtraPodNetName, extraSubnetNetName),
		)
		infra.Fakes.K8s.AddPod(pod1)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		firstNode := mustScheduleOntoMultiNetworkNode(ctx, t, infra, pod1, byosExtraPodNetName, extraSubnetNetName)
		firstNodeZone := firstNode.Labels[apiv1.LabelTopologyZone]
		cluster := integration.GetTestCluster(t, infra, testConfig)
		require.Len(t, cluster.NodePools, 1, "expected exactly one NAP-created BYOS node pool")
		existingPoolName := cluster.NodePools[0].Name

		// Advance past the node template cache TTL so Refresh reloads the pool via
		// GetCluster -> toInternalNetworkConfig and rebuilds zero-size zone templates.
		time.Sleep(nodetemplate.ShortTTL + time.Second)
		require.NoError(t, autoscaler.CloudProvider.Refresh(ctx))

		zeroSizeZone := otherZone(t, firstNodeZone)
		// TODO(b/517092928): Drop GkeNodePoolLabel once PredictKubeReserved moves into
		// pkg/cloudprovider/gke/nodeprediction and fake/instancetemplateprediction.go
		// reuses it; currently fake refreshed MIGs hardcode 100m/256Mi kube-reserved vs.
		// 70m/460Mi on n1-highcpu-2 NAP candidates, causing flaky duplicate NAP pools.
		pod2 := tu.BuildTestPod("byos-pod-2", 1000, 1000,
			tu.MarkUnschedulable(),
			pod.WithNodeSelector(map[string]string{
				multitenancy.ProviderConfigLabel: providerConfigName,
				multitenancy.TenantUIDLabel:      tenantUID,
				apiv1.LabelTopologyZone:          zeroSizeZone,
				gkelabels.GkeNodePoolLabel:       existingPoolName,
			}),
			withMultiNetworks(byosExtraPodNetName, extraSubnetNetName),
		)
		infra.Fakes.K8s.AddPod(pod2)
		integration_synctest.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		clusterAfter := integration.GetTestCluster(t, infra, testConfig)
		assert.Len(t, clusterAfter.NodePools, 1, "expected CA to scale up the existing BYOS node pool instead of creating a duplicate pool")
		nodesAfter := infra.Fakes.K8s.Nodes().Items
		require.Len(t, nodesAfter, 2, "expected existing BYOS node pool to scale to 2 nodes")
		var gotZones []string
		for _, n := range nodesAfter {
			gotZones = append(gotZones, n.Labels[apiv1.LabelTopologyZone])
		}
		assert.ElementsMatch(t, []string{firstNodeZone, zeroSizeZone}, gotZones, "expected second node to scale up in the zero-size zone")
	})
}

func newBYOSMultitenancyTestConfig(pc *multitenancy.ProviderConfig, paramSets ...*netapi.GKENetworkParamSet) *integration.TestConfig {
	return integration.NewTestConfig().
		WithOverrides(
			integration.WithAutoProvisioningEnabled(),
			integration.WithMultiNetworkSupportEnabled(),
			integration.WithMultitenancyEnabled(),
			integration.WithAllowlistedSystemLabels(strings.Join([]string{
				multitenancy.ProviderConfigLabel,
				multitenancy.TenantUIDLabel,
			}, ",")),
		).
		WithClusterOverrides(
			integration.WithClusterAutoProvisioningEnabled(),
			integration.WithClusterNetwork("cluster-vpc", "cluster-default-subnet"),
		).
		WithExperiments(experiments.MultitenancyKCPEnableServerAcceptNetworkApiFieldFlag).
		WithProviderConfigs(pc).
		WithGkeNetworkParamSets(paramSets...)
}

type podNetworkParamSetSpec struct {
	name, vpc, subnet, podRange string
}

func newPodNetworkParamSet(s podNetworkParamSetSpec) *netapi.GKENetworkParamSet {
	return &netapi.GKENetworkParamSet{
		ObjectMeta: metav1.ObjectMeta{Name: s.name},
		Spec: netapi.GKENetworkParamSetSpec{
			VPC:           s.vpc,
			VPCSubnet:     s.subnet,
			PodIPv4Ranges: &netapi.SecondaryRanges{RangeNames: []string{s.podRange}},
		},
		Status: netapi.GKENetworkParamSetStatus{NetworkName: s.name},
	}
}

func withMultiNetworks(networkNames ...string) func(*apiv1.Pod) {
	return func(p *apiv1.Pod) {
		interfaces := make([]string, 0, len(networkNames))
		p.Spec.Containers[0].Resources.Limits = apiv1.ResourceList{}
		qty := resource.MustParse("1")
		for i, netName := range networkNames {
			interfaces = append(interfaces, fmt.Sprintf(`{"interfaceName":"eth%d","network":%q}`, i+1, netName))
			resName := multiNetworkResourceName(netName)
			p.Spec.Containers[0].Resources.Requests[resName] = qty
			p.Spec.Containers[0].Resources.Limits[resName] = qty
		}
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[netapi.InterfaceAnnotationKey] = "[" + strings.Join(interfaces, ",") + "]"
	}
}

func mustScheduleOntoMultiNetworkNode(ctx context.Context, t *testing.T, infra *integration.TestInfrastructure, p *apiv1.Pod, netNames ...string) *apiv1.Node {
	t.Helper()
	nodes := infra.Fakes.K8s.Nodes().Items
	require.Len(t, nodes, 1, "expected NAP to register one node")

	node := nodes[0].DeepCopy()
	qty := resource.MustParse("1")
	for _, netName := range netNames {
		resName := multiNetworkResourceName(netName)
		node.Status.Capacity[resName] = qty
		node.Status.Allocatable[resName] = qty
	}
	infra.Fakes.K8s.UpdateNode(node)

	infra.Fakes.RunScheduler(ctx, t)
	scheduledPod, err := infra.Fakes.KubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, node.Name, scheduledPod.Spec.NodeName, "expected %q to schedule onto the BYOS node", p.Name)
	return node
}

func otherZone(t *testing.T, excludeZone string) string {
	t.Helper()
	for _, z := range integration.DefaultZones {
		if z != excludeZone {
			return z
		}
	}
	t.Fatalf("no zone in DefaultZones besides %q", excludeZone)
	return ""
}
