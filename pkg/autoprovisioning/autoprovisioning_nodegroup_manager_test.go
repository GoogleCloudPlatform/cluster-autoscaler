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

package autoprovisioning

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	kube_record "k8s.io/client-go/tools/record"
	gce_cloudprovider "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/reservation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/callbacks"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	base_backoff "sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/machineselection"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	gke_backoff "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/backoff"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	gkelocalssdsize "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/placement"
	gke_version "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	pkgcomputeclass "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	computeclass "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	computeclass_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	crd_rules "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/csn/metadata"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/daemonsetmutation"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gkedebuggingsnapshot"
	internal_customresources "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/processors/customresources"
)

func TestProcessNodeGroupList(t *testing.T) {
	for testName, machineType := range map[string]string{
		"predefined machine type": "n1-standard-4",
		"custom machine type":     "n2-custom-48-184320",
		"n1 custom machine type":  "custom-48-184320",
	} {
		t.Run(testName, func(t *testing.T) {
			p1 := test.BuildTestPod("p1", 100, 100)
			n1 := test.BuildTestNode("ng1-xxx", 4000, 1000000)
			ni1 := framework.NewTestNodeInfo(n1)

			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineTypes(machineType).
				WithAutoprovisioningLocations("us-central1-c").
				WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
				WithMachineTypesPerZone(map[string][]string{
					"us-central1-c": {machineType},
				}).
				WithAutoprovisioningEnabled(true).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()

			provider.AddNodeGroup("ng1", 1, 5, 3)

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider, DebuggingSnapshotter: debuggingSnapshotter})
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
			em := experiments.NewMockManager()

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				MaxAutoprovisionedNodeGroupCount: 1,
				Lister:                           computeClassLister,
				ExperimentsManager:               em,
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)

			var err error
			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{
				{ObjectMeta: v1.ObjectMeta{Name: "test-ds"}},
			})
			assert.NoError(t, err)

			autoscalingCtx := &ca_context.AutoscalingContext{
				CloudProvider:      provider,
				ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
				ClusterSnapshot:    testsnapshot.NewTestSnapshotOrDie(t),
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				DebuggingSnapshotter: debuggingSnapshotter,
			}
			nodeGroups := provider.NodeGroups(context.TODO())
			nodeInfos := map[string]*framework.NodeInfo{
				"ng1": ni1,
			}
			nodeGroups, nodeInfos, err = manager.Process(context.TODO(), autoscalingCtx, nodeGroups, nodeInfos, []*apiv1.Pod{p1})

			assert.NoError(t, err)
			assert.Equal(t, 2, len(nodeGroups))
			assert.Equal(t, 2, len(nodeInfos))

			nodeInfo := nodeInfos["autoprovisioned-"+machineType]
			assert.Equal(t, 1, len(nodeInfo.Pods()))
			assert.Contains(t, nodeInfo.Pods()[0].Name, "test-ds")
		})
	}
}

func TestProcessNodeGroupListTooMany(t *testing.T) {
	x1 := test.BuildTestNode("X1-cde", 4000, 1000000)
	xi1 := framework.NewTestNodeInfo(x1)
	p1 := test.BuildTestPod("p1", 100, 100)

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineTypes("n2-standard-4", "n2-standard-8").
		WithAutoprovisioningEnabled(true).
		Build()
	provider.AddAutoprovisionedNodeGroup("autoprovisioned-X1", 0, 1000, 0, "n2-standard-4")

	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	em := experiments.NewMockManager()
	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		MaxAutoprovisionedNodeGroupCount: 1,
		Lister:                           computeClassLister,
		ExperimentsManager:               em,
		OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)

	var err error
	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
	assert.NoError(t, err)

	autoscalingCtx := &ca_context.AutoscalingContext{
		CloudProvider:      provider,
		ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		DebuggingSnapshotter: debuggingSnapshotter,
	}
	nodeGroups := provider.NodeGroups(context.TODO())
	nodeInfos := map[string]*framework.NodeInfo{"X1": xi1}
	nodeGroups, nodeInfos, err = manager.Process(context.TODO(), autoscalingCtx, nodeGroups, nodeInfos, []*apiv1.Pod{p1})

	assert.NoError(t, err)
	assert.Equal(t, 1, len(nodeGroups))
	assert.Equal(t, 1, len(nodeInfos))
}

func TestProcessNodeGroupListWithDaemonSetMutation(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 100)
	n1 := test.BuildTestNode("ng1-xxx", 4000, 1000000)
	ni1 := framework.NewTestNodeInfo(n1)

	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

	machineType := "n1-standard-4"
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineTypes(machineType).
		WithAutoprovisioningLocations("us-central1-c").
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": {machineType},
		}).
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()

	provider.AddNodeGroup("ng1", 1, 5, 3)

	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider, DebuggingSnapshotter: debuggingSnapshotter})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	em := experiments.NewMockManager()

	// Set up the DaemonSet Mutation Cache and Injector
	cache := daemonsetmutation.NewMutationCache()

	// Create a mutated pod that we will cache.
	mutatedPodTemplate := &apiv1.Pod{
		ObjectMeta: v1.ObjectMeta{
			Name: "mutated-pod",
		},
		Spec: apiv1.PodSpec{
			Overhead: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("1500m")},
		},
	}
	cache.Set("ds-uid", 1, mutatedPodTemplate)

	informerFactory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	ctrl := daemonsetmutation.NewController(context.Background(), cache, nil, informerFactory)
	injector := daemonsetmutation.NewInjector(cache, ctrl)

	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		MaxAutoprovisionedNodeGroupCount: 1,
		Lister:                           computeClassLister,
		ExperimentsManager:               em,
		OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
		ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
		MutationInjector:                 injector,
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)
	t.Cleanup(manager.CleanUp)

	ds := &appsv1.DaemonSet{
		ObjectMeta: v1.ObjectMeta{
			Name:       "test-ds",
			UID:        "ds-uid",
			Generation: 1,
		},
		Spec: appsv1.DaemonSetSpec{
			Template: apiv1.PodTemplateSpec{
				ObjectMeta: v1.ObjectMeta{
					Labels: map[string]string{"app": "test-ds"},
				},
				Spec: apiv1.PodSpec{
					Containers: []apiv1.Container{
						{Name: "c1", Image: "img"},
					},
				},
			},
		},
	}

	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{ds})
	assert.NoError(t, err)

	asCtx := &ca_context.AutoscalingContext{
		CloudProvider:      provider,
		ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
		ClusterSnapshot:    testsnapshot.NewTestSnapshotOrDie(t),
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		DebuggingSnapshotter: debuggingSnapshotter,
	}
	nodeGroups := provider.NodeGroups(context.TODO())
	nodeInfos := map[string]*framework.NodeInfo{
		"ng1": ni1,
	}
	nodeGroups, nodeInfos, err = manager.Process(context.TODO(), asCtx, nodeGroups, nodeInfos, []*apiv1.Pod{p1})

	assert.NoError(t, err)
	assert.Equal(t, 2, len(nodeGroups))
	assert.Equal(t, 2, len(nodeInfos))

	nodeInfo := nodeInfos["autoprovisioned-"+machineType]
	assert.Equal(t, 1, len(nodeInfo.Pods()))
	podInfo := nodeInfo.Pods()[0]
	assert.Contains(t, podInfo.Name, "test-ds")

	// Check that the mutation (Overhead) was indeed injected!
	assert.Equal(t, resource.MustParse("1500m"), podInfo.Spec.Overhead[apiv1.ResourceCPU])
}

func TestCreateNodeGroup(t *testing.T) {
	tests := []struct {
		name               string
		createNodeGroupErr error
		wantError          bool
	}{
		{
			name: "create node group",
		},
		{
			name:               "failed to create node group",
			createNodeGroupErr: fmt.Errorf("some error"),
			wantError:          true,
		},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("Sync/%s", tc.name), func(t *testing.T) {
			manager, provider, autoscalingCtx := createNodeGroupTestContext(tc.createNodeGroupErr)
			nodeGroup, err := provider.NewNodeGroup(context.TODO(), "T1", nil, nil, nil, nil)
			assert.NoError(t, err)
			_, err = manager.CreateNodeGroup(autoscalingCtx, nodeGroup)
			if tc.wantError {
				if err == nil {
					klog.Errorf("%s: Got no error, want error", tc.name)
				}
			} else {
				if err != nil {
					klog.Errorf("%s: Unexpected error %v", tc.name, err)
				}
				if len(provider.NodeGroups(context.TODO())) != 1 {
					klog.Errorf("%s: Unexpected number of node groups %d, want 1", tc.name, len(provider.NodeGroups(context.TODO())))
				}
			}
		})
		t.Run(fmt.Sprintf("Async/%s", tc.name), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				manager, provider, autoscalingCtx := createNodeGroupTestContext(tc.createNodeGroupErr)
				nodeGroup, err := provider.NewNodeGroup(context.TODO(), "T1", nil, nil, nil, nil)
				assert.NoError(t, err)
				initializer := newAsyncNodeGroupInitializer(t)
				_, err = manager.CreateNodeGroupAsync(autoscalingCtx, nodeGroup, initializer)
				synctest.Wait()
				asyncResult := initializer.AwaitResultOrFail()
				if tc.wantError {
					if err == nil {
						klog.Errorf("%s: Got no error, want error", tc.name)
					}
					if asyncResult.Error == nil {
						klog.Errorf("%s: Got no async error, want error", tc.name)
					}
				} else {
					if err != nil {
						klog.Errorf("%s: Unexpected error %v", tc.name, err)
					}
					if asyncResult.Error != nil {
						klog.Errorf("%s: Unexpected async error %v", tc.name, err)
					}
					if len(provider.NodeGroups(context.TODO())) != 1 {
						klog.Errorf("%s: Unexpected number of node groups %d, want 1", tc.name, len(provider.NodeGroups(context.TODO())))
					}
				}
			})
		})
	}
}

func createNodeGroupTestContext(createNodeGroupErr error) (*AutoprovisioningNodeGroupManager, *gke.TestAutoprovisioningCloudProvider, *ca_context.AutoscalingContext) {
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return createNodeGroupErr }).
		WithAutoprovisioningEnabled(true).
		Build()
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	em := experiments.NewMockManager()
	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:      provider,
		Backoff:            gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		Lister:             computeClassLister,
		ExperimentsManager: em,
		OptionsTracker:     tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)

	autoscalingCtx := &ca_context.AutoscalingContext{
		CloudProvider: provider,
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			LogRecorder: fakeLogRecorder,
		},
		ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
	}
	return manager, provider, autoscalingCtx
}

func TestBackoffNodeGroup(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 100)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return fmt.Errorf("some error") }).
		WithMachineTypes("n2-standard-4", "n2-standard-8").
		WithAutoprovisioningLocations("us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": {"n2-standard-4", "n2-standard-8"},
		}).
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()

	// for sake of backoff test we replace backoff as the default one depends on fact that created node groups are of GkeMig type.
	testNodeGroupToBackoffKey := func(group cloudprovider.NodeGroup) string {
		return group.Id()
	}
	expBackoff := base_backoff.NewExponentialBackoff(gke_backoff.InitialNodeGroupBackoffDuration, gke_backoff.MaxNodeGroupBackoffDuration, gke_backoff.NodeGroupBackoffResetTimeout, testNodeGroupToBackoffKey)
	backoff := gke_backoff.NewCompositeBackoff([]base_backoff.Backoff{expBackoff}, nil)
	em := experiments.NewMockManager()
	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          backoff,
		MaxAutoprovisionedNodeGroupCount: 10,
		Lister:                           computeclass_lister.NewMockCrdLister([]computeclass.CRD{}),
		ExperimentsManager:               em,
		OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
		ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)
	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)
	assert.NoError(t, err)
	autoscalingCtx := &ca_context.AutoscalingContext{
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			LogRecorder:    fakeLogRecorder,
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		CloudProvider:        provider,
		ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
		DebuggingSnapshotter: debuggingSnapshotter,
	}

	nodeGroups, nodeInfos, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(nodeGroups))
	assert.Equal(t, 2, len(nodeInfos))
	_, err = manager.CreateNodeGroup(autoscalingCtx, nodeGroups[0])
	assert.Error(t, err)
	nodeGroups, nodeInfos, err = manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(nodeGroups))
	assert.Equal(t, 1, len(nodeInfos))
}

func TestAddDeletedNodeGroup(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 100)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return nil }).
		WithMachineTypes("n2-standard-4", "n2-standard-8").
		WithAutoprovisioningLocations("us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": {"n2-standard-4", "n2-standard-8"},
		}).
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	em := experiments.NewMockManager()

	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		MaxAutoprovisionedNodeGroupCount: 10,
		Lister:                           computeClassLister,
		ExperimentsManager:               em,
		OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
		ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)

	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
	assert.NoError(t, err)

	autoscalingCtx := &ca_context.AutoscalingContext{
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			LogRecorder:    fakeLogRecorder,
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		CloudProvider:        provider,
		ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
		DebuggingSnapshotter: debuggingSnapshotter,
	}

	nodeGroups, nodeInfos, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(nodeGroups))
	assert.Equal(t, 2, len(nodeInfos))
	_, err = manager.CreateNodeGroup(autoscalingCtx, nodeGroups[0])
	assert.NoError(t, err)
	nodeGroups, nodeInfos, err = manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(nodeGroups))
	assert.Equal(t, 2, len(nodeInfos))
}

func TestA100GPU(t *testing.T) {
	for _, gpuType := range []string{machinetypes.NvidiaTeslaA100.Name(), machinetypes.NvidiaA100_80gb.Name()} {
		t.Run(gpuType, func(t *testing.T) {
			p1 := test.BuildTestPod("p1", 100, 100)
			test.RequestGpuForPod(p1, 1)
			test.TolerateGpuForPod(p1)
			p1.Spec.NodeSelector = map[string]string{"cloud.google.com/gke-accelerator": gpuType}

			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

			maxLimits := make(map[string]int64)
			maxLimits[gpuType] = 1000000
			allA2Machines := []string{}
			for machineType := range machinetypes.A2.AllMachineTypes(machinetypes.NoConstraints) {
				allA2Machines = append(allA2Machines, machineType)
			}
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithOnNodeGroupCreate(func(string) error { return nil }).
				WithResourceLimiter(cloudprovider.NewResourceLimiter(nil, maxLimits)).
				WithAutoprovisioningLocations("us-central1-c").
				WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
				WithMachineTypesPerZone(map[string][]string{
					"us-central1-c": allA2Machines,
				}).
				WithAutoprovisioningEnabled(true).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
			em := experiments.NewMockManager()

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				Lister:                           computeClassLister,
				MaxAutoprovisionedNodeGroupCount: 10,
				ExperimentsManager:               em,
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)

			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				CloudProvider:        provider,
				ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
				DebuggingSnapshotter: debuggingSnapshotter,
				ClusterSnapshot:      testsnapshot.NewTestSnapshotOrDie(t),
			}

			nodeGroups, nodeInfos, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
			assert.NoError(t, err)
			wantMachineTypes := machinetypes.A2.AutoprovisionedMachineTypes(machinetypes.Constraints{CpuPlatform: machinetypes.AnyPlatform, GpuType: gpuType})
			assert.Equal(t, len(wantMachineTypes), len(nodeGroups))
			assert.Equal(t, len(wantMachineTypes), len(nodeInfos))
			for _, machineType := range wantMachineTypes {
				assert.Contains(t, nodeInfos, "autoprovisioned-"+machineType.Name)
			}
			for _, nodeGroup := range nodeGroups {
				assert.True(t, strings.Contains(nodeGroup.Id(), "a2-"))
				_, err = manager.CreateNodeGroup(autoscalingCtx, nodeGroup)
				assert.NoError(t, err)
			}
		})
	}
}

func TestGpuPartitioning(t *testing.T) {
	for _, tc := range []struct {
		gpuType       string
		partitionSize string
	}{
		{
			gpuType:       machinetypes.NvidiaTeslaA100.Name(),
			partitionSize: "1g.5gb",
		},
		{
			gpuType:       machinetypes.NvidiaA100_80gb.Name(),
			partitionSize: "1g.10gb",
		},
	} {
		t.Run(tc.gpuType, func(t *testing.T) {
			p1 := test.BuildTestPod("p1", 100, 100)
			test.RequestGpuForPod(p1, 1)
			test.TolerateGpuForPod(p1)
			p1.Spec.NodeSelector = map[string]string{
				labels.GPULabel:              tc.gpuType,
				labels.GPUPartitionSizeLabel: tc.partitionSize,
			}
			p1.Spec.Tolerations = append(p1.Spec.Tolerations, apiv1.Toleration{
				Key:      labels.GPUPartitionSizeLabel,
				Operator: apiv1.TolerationOpEqual,
				Value:    tc.partitionSize,
				Effect:   apiv1.TaintEffectNoSchedule,
			})

			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")
			allA2Machines := []string{}
			for machineType := range machinetypes.A2.AllMachineTypes(machinetypes.NoConstraints) {
				allA2Machines = append(allA2Machines, machineType)
			}
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithOnNodeGroupCreate(func(string) error { return nil }).
				WithResourceLimiter(cloudprovider.NewResourceLimiter(nil, map[string]int64{tc.gpuType: 100})).
				WithAutoprovisioningLocations("us-central1-c").
				WithMachineTypesPerZone(map[string][]string{
					"us-central1-c": allA2Machines,
				}).
				WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
				WithAutoprovisioningEnabled(true).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
			em := experiments.NewMockManager()

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				Lister:                           computeClassLister,
				MaxAutoprovisionedNodeGroupCount: 10,
				ExperimentsManager:               em,
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)
			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)

			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				CloudProvider:        provider,
				ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
				DebuggingSnapshotter: debuggingSnapshotter,
				ClusterSnapshot:      testsnapshot.NewTestSnapshotOrDie(t),
			}
			processor.SetContext(autoscalingCtx)

			nodeGroups, _, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
			assert.NoError(t, err)
			wantMachineTypes := machinetypes.A2.AutoprovisionedMachineTypes(machinetypes.Constraints{CpuPlatform: machinetypes.AnyPlatform, GpuType: tc.gpuType})
			assert.Equal(t, len(wantMachineTypes), len(nodeGroups))
			for _, nodeGroup := range nodeGroups {
				mig := nodeGroup.(*gke.TestGkeNodeGroup)
				assert.Nil(t, mig.Taints())
			}
		})
	}
}

func TestTPUv4(t *testing.T) {
	for tn, tc := range map[string]struct {
		tpuType              string
		topology             string
		expectedMachineTypes map[string]machinetypes.MachineType
	}{
		"tpu-v4-lite-device": {
			tpuType:              labels.TpuV4LiteDeviceValue,
			expectedMachineTypes: machinetypes.CT4L.AutoprovisionedMachineTypes(machinetypes.Constraints{CpuPlatform: machinetypes.AnyPlatform, TpuType: labels.TpuV4LiteDeviceValue}),
		},
		"tpu-v4-podslice": {
			tpuType:              labels.TpuV4PodsliceValue,
			topology:             "2x2x4",
			expectedMachineTypes: machinetypes.CT4P.AutoprovisionedMachineTypes(machinetypes.Constraints{CpuPlatform: machinetypes.AnyPlatform, TpuType: labels.TpuV4PodsliceValue}),
		},
	} {
		t.Run(tn, func(t *testing.T) {
			p1 := buildTpuPod("p1", tc.tpuType, 4, tc.topology)
			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")
			allMachineTypes := []string{}
			for machineType := range machinetypes.CT4L.AllMachineTypes(machinetypes.NoConstraints) {
				allMachineTypes = append(allMachineTypes, machineType)
			}
			for machineType := range machinetypes.CT4P.AllMachineTypes(machinetypes.NoConstraints) {
				allMachineTypes = append(allMachineTypes, machineType)
			}
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithOnNodeGroupCreate(func(string) error { return nil }).
				WithAutoprovisioningLocations("us-central1-c").
				WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
				WithMachineTypesPerZone(map[string][]string{
					"us-central1-c": allMachineTypes,
				}).
				WithResourceLimiter(cloudprovider.NewResourceLimiter(nil, map[string]int64{tc.tpuType: 32})).
				WithAutoprovisioningEnabled(true).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
			em := experiments.NewMockManager()

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				MaxAutoprovisionedNodeGroupCount: 10,
				Flags:                            AutoprovisioningNodeGroupManagerFlags{TpuAutoprovisioningEnabled: true},
				Lister:                           computeClassLister,
				ExperimentsManager:               em,
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)
			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)

			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				CloudProvider:        provider,
				ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
				DebuggingSnapshotter: debuggingSnapshotter,
				ClusterSnapshot:      testsnapshot.NewTestSnapshotOrDie(t),
			}
			processor.SetContext(autoscalingCtx)

			nodeGroups, nodeInfos, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
			assert.NoError(t, err)
			assert.Equal(t, len(tc.expectedMachineTypes), len(nodeGroups))
			assert.Equal(t, len(tc.expectedMachineTypes), len(nodeInfos))
			for _, nodeGroup := range nodeGroups {
				mig := nodeGroup.(*gke.TestGkeNodeGroup)
				assert.Nil(t, mig.Taints())
			}
			for _, machineType := range tc.expectedMachineTypes {
				assert.Contains(t, nodeInfos, "autoprovisioned-"+machineType.Name)
			}
			for _, nodeGroup := range nodeGroups {
				assert.True(t, strings.Contains(nodeGroup.Id(), "ct4p-") || strings.Contains(nodeGroup.Id(), "ct4l-"))
				_, err = manager.CreateNodeGroup(autoscalingCtx, nodeGroup)
				assert.NoError(t, err)
			}
		})
	}
}

func TestConfidentialNodesEnabled(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 100)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

	allMachineTypes := []string{}
	for machineType := range machinetypes.N2D.AllMachineTypes(machinetypes.NoConstraints) {
		allMachineTypes = append(allMachineTypes, machineType)
	}

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return nil }).
		WithAutoprovisioningLocations("us-central1-c").
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": allMachineTypes,
		}).
		WithConfidentialInstanceType(labels.SEVConfidentialNodeTypeValue).
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	em := experiments.NewMockManager()
	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		MaxAutoprovisionedNodeGroupCount: 10,
		Lister:                           computeClassLister,
		ExperimentsManager:               em,
		OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
		ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)
	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
	assert.NoError(t, err)

	autoscalingCtx := &ca_context.AutoscalingContext{
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			LogRecorder:    fakeLogRecorder,
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		CloudProvider:        provider,
		ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
		DebuggingSnapshotter: debuggingSnapshotter,
	}

	nodeGroups, nodeInfos, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p1})
	assert.NoError(t, err)
	wantMachineTypes := machinetypes.N2D.AutoprovisionedMachineTypes(machinetypes.NoConstraints)
	assert.Equal(t, len(wantMachineTypes), len(nodeGroups))
	assert.Equal(t, len(wantMachineTypes), len(nodeInfos))
	for _, machineType := range wantMachineTypes {
		assert.Contains(t, nodeInfos, "autoprovisioned-"+machineType.Name)
	}
	for _, ng := range nodeGroups {
		assert.Contains(t, ng.Id(), "n2d-")
		_, err = manager.CreateNodeGroup(autoscalingCtx, ng)
		assert.NoError(t, err)
	}
}

func TestExtendedDurationPodAndPPVM(t *testing.T) {
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")
	allResizableMachineTypes := []string{
		"ek-standard-2",
		"e4a-standard-8",
	}

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return nil }).
		WithMachineTypes("e2-standard-2", "ek-standard-2", "e4a-standard-8").
		WithAutoprovisioningLocations("us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": {"e2-standard-2"},
		}).
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithAutopilotEnabled(true).
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	opts := AutoprovisioningNodeGroupManagerOptions{
		CloudProvider:                    provider,
		Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
		MaxAutoprovisionedNodeGroupCount: 10,
		Flags:                            AutoprovisioningNodeGroupManagerFlags{},
		PodLister:                        kube_util.NewTestPodLister([]*apiv1.Pod{}),
		Lister:                           computeClassLister,
		ExperimentsManager:               experiments.NewMockManager(),
		ResizableMachineTypesProvider:    config.NewSimpleStringSetProvider(allResizableMachineTypes),
		OptionsTracker: tracking.StaticOptionsTracker(options.AutoscalingOptions{
			InternalOptions: options.InternalOptions{
				ResizableVmEdpEnabled: true,
			},
		}),
		ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
	}
	manager := NewAutoprovisioningNodeGroupManager(opts)
	debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

	dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
	assert.NoError(t, err)

	ctx := &ca_context.AutoscalingContext{
		AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
			LogRecorder:    fakeLogRecorder,
			ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
		},
		CloudProvider:        provider,
		ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
		DebuggingSnapshotter: debuggingSnapshotter,
	}

	for tn, tc := range map[string]struct {
		pod                         *apiv1.Pod
		expectedNodeGroups          int
		wantNodeGroupsWithLabels    []map[string]string
		wantNodeGroupsWithoutLabels [][]string
	}{
		"extended duration pods get EDP and non EDP nodegroups": {
			pod:                addExtendedDurationPodLabel(test.BuildTestPod("p1", 100, 100), "100m"),
			expectedNodeGroups: 6,
			wantNodeGroupsWithLabels: []map[string]string{
				{labels.ExtendedDurationPodsLabel: "100m"},
				{labels.ExtendedDurationPodsLabel: "X"},
			},
			wantNodeGroupsWithoutLabels: [][]string{
				{labels.ExtendedDurationPodsLabel},
				{labels.PodPerVMSizeLabel, labels.PodCapacityLabel},
			},
		},
		"pod-per-vms only get ppvm node group": {
			pod:                addPodPerVMInfo(test.BuildTestPod("p1", 100, 100), "100m"),
			expectedNodeGroups: 3,
			wantNodeGroupsWithLabels: []map[string]string{
				{labels.PodPerVMSizeLabel: "100m", labels.PodCapacityLabel: "1"},
			},
			wantNodeGroupsWithoutLabels: [][]string{
				{labels.ExtendedDurationPodsLabel},
			},
		},
		"pod-per-vms with EDP get ppvm + (ppvm edp) nodegroups": {
			pod:                addExtendedDurationPodLabel(addPodPerVMInfo(test.BuildTestPod("p1", 100, 100), "100m"), "100m"),
			expectedNodeGroups: 6,
			wantNodeGroupsWithLabels: []map[string]string{
				{labels.ExtendedDurationPodsLabel: "100m", labels.PodPerVMSizeLabel: "100m", labels.PodCapacityLabel: "1"},
				{labels.ExtendedDurationPodsLabel: "X", labels.PodPerVMSizeLabel: "100m", labels.PodCapacityLabel: "1"},
				{labels.PodPerVMSizeLabel: "100m", labels.PodCapacityLabel: "1"},
			},
			wantNodeGroupsWithoutLabels: [][]string{
				{labels.ExtendedDurationPodsLabel},
			},
		},
	} {
		t.Run(tn, func(t *testing.T) {
			nodeGroups, _, err := manager.Process(context.TODO(), ctx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{tc.pod})
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedNodeGroups, len(nodeGroups))
			foundNodeGroupsWithLabel := make(map[int]bool)
			foundNodeGroupsWithoutLabel := make(map[int]bool)
			for _, ng := range nodeGroups {
				templateNode, err := ng.TemplateNodeInfo(context.TODO())
				assert.NoError(t, err)
				assert.NotNil(t, templateNode.Node())
				// Check if this node group satisfies one of the wanted node groups with labels.
				for i, wantLabels := range tc.wantNodeGroupsWithLabels {
					foundAll := true
					for key, value := range wantLabels {
						foundValue, foundLabel := templateNode.Node().Labels[key]
						if !foundLabel || foundValue != value {
							foundAll = false
							break
						}
					}
					if foundAll {
						foundNodeGroupsWithLabel[i] = true
					}
				}
				// Check if this node group satisfies one of wanted node groups without labels.
				for i, wantWithoutLabels := range tc.wantNodeGroupsWithoutLabels {
					foundAny := false
					for _, label := range wantWithoutLabels {
						_, foundLabel := templateNode.Node().Labels[label]
						if foundLabel {
							foundAny = true
							break
						}
					}
					if !foundAny {
						foundNodeGroupsWithoutLabel[i] = true
					}
				}
				_, err = manager.CreateNodeGroup(ctx, ng)
				assert.NoError(t, err)
			}
			for i, wantLabels := range tc.wantNodeGroupsWithLabels {
				assert.Equal(t, true, foundNodeGroupsWithLabel[i], "Expected node group with labels %v", wantLabels)
			}
			for i, wantWithoutLabels := range tc.wantNodeGroupsWithoutLabels {
				assert.Equal(t, true, foundNodeGroupsWithoutLabel[i], "Expected node group without labels %v", wantWithoutLabels)
			}
		})
	}
}

func TestCSNPod(t *testing.T) {
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithOnNodeGroupCreate(func(string) error { return nil }).
		WithMachineTypes("e2-standard-2", "ek-standard-2").
		WithAutoprovisioningLocations("us-central1-c").
		WithMachineTypesPerZone(map[string][]string{
			"us-central1-c": {"e2-standard-2"},
		}).
		WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
		WithAutoprovisioningEnabled(true).
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()
	processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
	processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
	computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
	for tn, tc := range map[string]struct {
		pod                      *apiv1.Pod
		experimentDisabled       bool
		wantCSNLabelAndSoftTaint bool
	}{
		"CSN pod": {
			pod:                      createCSNPod("csn-pod", 100, 100),
			wantCSNLabelAndSoftTaint: true,
		},
		"CSN pod - experiment disabled": {
			pod:                      createCSNPod("csn-pod", 100, 100),
			experimentDisabled:       true,
			wantCSNLabelAndSoftTaint: false,
		},
		"non CSN pod": {
			pod:                      test.BuildTestPod("normal-pod", 100, 100),
			wantCSNLabelAndSoftTaint: false,
		},
	} {
		t.Run(tn, func(t *testing.T) {
			var enabledFlags []string
			if !tc.experimentDisabled {
				enabledFlags = append(enabledFlags, experiments.ColdStandbyNodesInternalMinCAVersionFlag)
			}
			gm := experiments.NewMockManager(enabledFlags...)

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				MaxAutoprovisionedNodeGroupCount: 10,
				Flags:                            AutoprovisioningNodeGroupManagerFlags{},
				PodLister:                        kube_util.NewTestPodLister([]*apiv1.Pod{}),
				Lister:                           computeClassLister,
				ExperimentsManager:               gm,
				ResizableMachineTypesProvider:    config.NewSimpleStringSetProvider(nil),
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, gm),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)
			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)

			ctx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				CloudProvider:        provider,
				ProcessorCallbacks:   callbacks.NewTestProcessorCallbacks(),
				DebuggingSnapshotter: debuggingSnapshotter,
			}
			nodeGroups, _, err := manager.Process(context.TODO(), ctx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{tc.pod})
			assert.NoError(t, err)

			for _, ng := range nodeGroups {
				templateNodeInfo, err := ng.TemplateNodeInfo(context.TODO())
				assert.NoError(t, err)
				node := templateNodeInfo.Node()
				assert.NotNil(t, node, "Node shouldn't be nil")

				foundTaint := slices.ContainsFunc(node.Spec.Taints, func(t apiv1.Taint) bool {
					return t == csn.SoftWorkloadSeparationTaint
				})

				if tc.wantCSNLabelAndSoftTaint {
					assert.Equal(t, metadata.SoftWorkloadSeparationValue, node.Labels[metadata.SoftWorkloadSeparationKey])
					assert.True(t, foundTaint, "Expected to find taint %v")
				} else {
					assert.NotEqual(t, metadata.SoftWorkloadSeparationValue, node.Labels[metadata.SoftWorkloadSeparationKey])
					assert.False(t, foundTaint, "Did not expect to find taint %v")
				}

				_, err = manager.CreateNodeGroup(ctx, ng)
				assert.NoError(t, err)
			}
		})
	}
}

func TestInjectedLocations(t *testing.T) {
	for _, tc := range []struct {
		desc                       string
		enableUserAnyZoneSelection bool
		zoneAgnosticShard          bool
		podOpts                    []func(*apiv1.Pod)
		reservations               []*reservation.Reservation
		apZones                    []string
		allZones                   []string
		wantInjectedZones          []string
	}{
		{
			desc:                       "injects one AP location a for zone-agnostic shard",
			enableUserAnyZoneSelection: true,
			zoneAgnosticShard:          true,
			apZones:                    []string{"us-central1-a", "us-central1-b"},
			// use autoprovisioning locations exclusive with allZones
			// to make sure that injected zone is selected only from autoprovisioning locations.
			allZones:          []string{"us-central1-x", "us-central1-y", "us-central1-z"},
			wantInjectedZones: []string{"us-central1-a"},
		},
		{
			desc:                       "injects AP locations for zone-agnostic shard with reservations",
			enableUserAnyZoneSelection: true,
			zoneAgnosticShard:          true,
			reservations: []*reservation.Reservation{{
				SelfLink: "https://www.googleapis.com/compute/v1/projects/proj/zones/us-central1-a/reservations/my-res",
			}},
			apZones:           []string{"us-central1-a", "us-central1-b"},
			allZones:          []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			wantInjectedZones: []string{"us-central1-a", "us-central1-b"},
		},
		{
			desc:                       "injects AP locations for non-zone-agnostic shard with AI Zones disabled",
			enableUserAnyZoneSelection: false,
			zoneAgnosticShard:          false,
			apZones:                    []string{"us-central1-a", "us-central1-b"},
			allZones:                   []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			wantInjectedZones:          []string{"us-central1-a", "us-central1-b"},
		},
		{
			desc:                       "injects specified AI zones outside AP locations",
			enableUserAnyZoneSelection: true,
			zoneAgnosticShard:          false,
			podOpts:                    []func(*apiv1.Pod){withNodeAffinity(apiv1.LabelTopologyZone, "us-central1-aib")},
			apZones:                    []string{"us-central1-a"},
			allZones:                   []string{"us-central1-a", "us-central1-aib"},
			wantInjectedZones:          []string{"us-central1-aib"},
		},
		// TODO(b/431688185): add unit tests for other AI Zone cases, examples:
		// * AI zones disabled and pod has a node selector for zone - we may expect that NAP injects
		//   no options, but actually the current implementation defaults to injecting autoprovisioning zones.
		//   That's because SpecifiedZonesGenerator ignores apiv1.LabelTopologyZone node selector
		//   and only looks at "ccc-specified-zones" label.
	} {
		t.Run(tc.desc, func(t *testing.T) {
			p := test.BuildTestPod("test-pod", 100, 100, tc.podOpts...)
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "test-configmap")

			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineTypes("n2-standard-4").
				WithOnNodeGroupCreate(func(string) error { return nil }).
				WithAutoprovisioningLocations(tc.apZones...).
				WithAllZones(tc.allZones...).
				WithMachineTypesPerZone(map[string][]string{
					"us-central1-a":   {"n2-standard-4"},
					"us-central1-b":   {"n2-standard-4"},
					"us-central1-aib": {"n2-standard-4"},
				}).
				WithAutoprovisioningEnabled(true).
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				Build()

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})

			fakeRP := gceclient.NewReservationsPuller(nil, nil, nil, nil, "proj", false)
			fakeRP.SetReservations(tc.reservations)
			em := experiments.NewMockManager()

			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				MaxAutoprovisionedNodeGroupCount: 10,
				Flags: AutoprovisioningNodeGroupManagerFlags{
					EnableUserAnyZoneSelection: tc.enableUserAnyZoneSelection,
				},
				Lister:               computeClassLister,
				ExperimentsManager:   em,
				ReservationsPuller:   fakeRP,
				OptionsTracker:       tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)
			manager.randInt = func(_ int) int { return 0 }
			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)

			pc := callbacks.NewTestProcessorCallbacks()
			pc.SetExtraValue("unschedulable-pods-zone-agnostic.podsharding.gke-autoscaler", tc.zoneAgnosticShard)
			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				CloudProvider:        provider,
				ProcessorCallbacks:   pc,
				DebuggingSnapshotter: debuggingSnapshotter,
				ClusterSnapshot:      testsnapshot.NewTestSnapshotOrDie(t),
			}
			processor.SetContext(autoscalingCtx)

			nodeGroups, _, err := manager.Process(context.TODO(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{p})
			assert.NoError(t, err)
			assert.ElementsMatch(t, tc.wantInjectedZones, getInjectedZones(t, nodeGroups))
		})
	}
}

func withNodeAffinity(key string, values ...string) func(*apiv1.Pod) {
	return func(pod *apiv1.Pod) {
		if pod.Spec.Affinity == nil {
			pod.Spec.Affinity = &apiv1.Affinity{}
		}
		if pod.Spec.Affinity.NodeAffinity == nil {
			pod.Spec.Affinity.NodeAffinity = &apiv1.NodeAffinity{}
		}
		if pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &apiv1.NodeSelector{}
		}
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms = append(
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms,
			apiv1.NodeSelectorTerm{
				MatchExpressions: []apiv1.NodeSelectorRequirement{
					{
						Key:      key,
						Operator: apiv1.NodeSelectorOpIn,
						Values:   values,
					},
				},
			},
		)
	}
}

func getInjectedZones(t *testing.T, nodeGroups []cloudprovider.NodeGroup) []string {
	zones := []string{}
	for _, ng := range nodeGroups {
		tng, ok := ng.(*gke.TestGkeNodeGroup)
		if !ok {
			t.Fatalf("expected TestGkeNodeGroup, got %+v", ng)
		}
		zones = append(zones, tng.Zone())
	}
	return zones
}

// Helper struct since Go doesn't like nested anonymous structs.
type nodeGroupDef struct {
	nodePoolName    string
	id              string
	size            int
	autoprovisioned bool
	exist           bool
	isAutopilot     bool
	isStable        bool
}

type unqueriableBlockedNodeGroup struct {
	*gke.TestGkeNodeGroup
	t *testing.T
}

func (g *unqueriableBlockedNodeGroup) Autoprovisioned(ctx context.Context) bool {
	g.t.Helper()
	g.t.Errorf("unexpected Autoprovisioned() call on error-blocked node group %q", g.Id())
	return false
}

func (g *unqueriableBlockedNodeGroup) TargetSize(ctx context.Context) (int, error) {
	g.t.Helper()
	g.t.Errorf("unexpected TargetSize() call on error-blocked node group %q", g.Id())
	return 0, fmt.Errorf("node group %q is blocked by server/forbidden error", g.Id())
}

func (g *unqueriableBlockedNodeGroup) IsStable(ctx context.Context) (bool, error) {
	g.t.Helper()
	g.t.Errorf("unexpected IsStable() call on error-blocked node group %q", g.Id())
	return false, fmt.Errorf("node group %q is blocked by server/forbidden error", g.Id())
}

type unqueriableBlockedNodeGroupsProvider struct {
	*gke.TestAutoprovisioningCloudProvider
	t            *testing.T
	blockedPools map[string]bool
}

func newUnqueriableBlockedNodeGroupsProvider(t *testing.T, base *gke.TestAutoprovisioningCloudProvider) *unqueriableBlockedNodeGroupsProvider {
	t.Helper()
	blockedPools := make(map[string]bool)
	for _, ng := range base.NodeGroupsBlockedByServerError() {
		testNG, ok := ng.(*gke.TestGkeNodeGroup)
		if !ok {
			t.Fatalf("base.NodeGroupsBlockedByServerError() element has type %T, want *gke.TestGkeNodeGroup", ng)
		}
		blockedPools[testNG.NodePoolName()] = true
	}
	return &unqueriableBlockedNodeGroupsProvider{
		TestAutoprovisioningCloudProvider: base,
		t:                                 t,
		blockedPools:                      blockedPools,
	}
}

func (p *unqueriableBlockedNodeGroupsProvider) wrapBlocked(groups []cloudprovider.NodeGroup) []cloudprovider.NodeGroup {
	p.t.Helper()
	wrapped := make([]cloudprovider.NodeGroup, len(groups))
	for i, ng := range groups {
		testNG, ok := ng.(*gke.TestGkeNodeGroup)
		if !ok {
			p.t.Fatalf("wrapBlocked(groups[%d]) has type %T, want *gke.TestGkeNodeGroup", i, ng)
		}
		if p.blockedPools[testNG.NodePoolName()] {
			wrapped[i] = &unqueriableBlockedNodeGroup{TestGkeNodeGroup: testNG, t: p.t}
		} else {
			wrapped[i] = ng
		}
	}
	return wrapped
}

func (p *unqueriableBlockedNodeGroupsProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	return p.wrapBlocked(p.TestAutoprovisioningCloudProvider.NodeGroups(ctx))
}

func (p *unqueriableBlockedNodeGroupsProvider) NodeGroupsBlockedByServerError() []cloudprovider.NodeGroup {
	return p.wrapBlocked(p.TestAutoprovisioningCloudProvider.NodeGroupsBlockedByServerError())
}

func (p *unqueriableBlockedNodeGroupsProvider) NodeGroupsBlockedByNotFoundError() []cloudprovider.NodeGroup {
	return p.wrapBlocked(p.TestAutoprovisioningCloudProvider.NodeGroupsBlockedByNotFoundError())
}

func (p *unqueriableBlockedNodeGroupsProvider) UseAutoprovisioningFeaturesForNodeGroup(ng cloudprovider.NodeGroup) bool {
	p.t.Helper()
	if _, ok := ng.(*unqueriableBlockedNodeGroup); ok {
		p.t.Errorf("unexpected UseAutoprovisioningFeaturesForNodeGroup() call on error-blocked node group %q", ng.Id())
	}
	return p.TestAutoprovisioningCloudProvider.UseAutoprovisioningFeaturesForNodeGroup(ng)
}

func TestRemoveUnneededNodeGroups(t *testing.T) {
	// Node autoprovisioning disabled for one of the migs
	autoprovisioningEligibility := &gke.MockAutoprovisioningEligibility{}
	autoprovisioningEligibility.On("IsNodeAutoprovisioningEnabled").Return(true)
	autoprovisioningEligibility.On("UseAutoprovisioningFeaturesForNodeGroup", mock.MatchedBy(func(nodeGroup cloudprovider.NodeGroup) bool {
		return nodeGroup.Id() == "no-autoprovisioning"
	})).Return(false)
	autoprovisioningEligibility.On("UseAutoprovisioningFeaturesForNodeGroup", mock.Anything).Return(true)

	testCases := []struct {
		desc                             string
		nodeGroups                       []nodeGroupDef
		nodeGroupsBlockedByServerError   []nodeGroupDef
		nodeGroupsBlockedByNotFoundError []nodeGroupDef
		deleteError                      error
		allowedDeleted                   []string
		expectedDelete                   bool
	}{
		{
			desc: "Empty node pool with autoprovisioning disabled",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "no-autoprovisioning", id: "no-autoprovisioning", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			allowedDeleted: []string{},
			expectedDelete: false,
		},
		{
			desc: "Delete only one empty single-zone node pool",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np2", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			allowedDeleted: []string{"ng1", "ng2"},
			expectedDelete: true,
		},
		{
			desc: "One of the empty node pool with autoprovisioning disabled",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "no-autoprovisioning", id: "no-autoprovisioning", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np2", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			allowedDeleted: []string{"ng1", "ng2"},
			expectedDelete: true,
		},
		{
			desc: "Delete only one empty multi-zone node pool",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np1", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np2", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np2", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			allowedDeleted: []string{"ng1", "ng2", "ng3", "ng4"},
			expectedDelete: true,
		},
		{
			desc: "Not delete non-autoprovisioned node pool",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: false, exist: true, isAutopilot: false, isStable: true},
			},
		},
		{
			desc: "Not delete node pool with 0 size and ongoing operations",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: false},
			},
		},
		{
			desc: "Not delete node pool with non-zero size and no nodes",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 1, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
		},
		{
			desc: "Not delete blocked node pool with zero size and no nodes",
			nodeGroupsBlockedByServerError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			expectedDelete: false,
		},
		{
			desc: "Delete healthy unneeded node pool while another pool has a server-error blocked node group",
			nodeGroupsBlockedByServerError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np2", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			expectedDelete: true,
			allowedDeleted: []string{"ng2"},
		},
		{
			desc: "Delete node-pool with missing node groups",
			nodeGroupsBlockedByNotFoundError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np1", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			expectedDelete: true,
			allowedDeleted: []string{"ng1", "ng2"},
		},
		{
			desc: "Not delete node-pool with node group blocked by server error containing node",
			nodeGroupsBlockedByServerError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 1, autoprovisioned: true, exist: true, isAutopilot: false, isStable: false},
			},
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng2", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
		},
		{
			desc: "Not delete node-pool with one healthy node group and one missing node group",
			nodeGroupsBlockedByNotFoundError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng2", size: 1, autoprovisioned: true, exist: true, isAutopilot: false, isStable: false},
			},
		},
		{
			desc: "Not delete node-pool with one missing non-autoprovisioned node group",
			nodeGroupsBlockedByNotFoundError: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np1", id: "ng2", size: 0, autoprovisioned: false, exist: true, isAutopilot: false, isStable: true},
			},
			expectedDelete: false,
		},
		{
			desc: "Not delete multi-zone node pool with only one empty MIG",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
				{nodePoolName: "np1", id: "ng2", size: 1, autoprovisioned: true, exist: true, isAutopilot: false, isStable: false},
			},
		},
		{
			desc: "Return original error on failed delete",
			nodeGroups: []nodeGroupDef{
				{nodePoolName: "np1", id: "ng1", size: 0, autoprovisioned: true, exist: true, isAutopilot: false, isStable: true},
			},
			allowedDeleted: []string{"ng1"},
			deleteError:    fmt.Errorf("cloud provider delete failed"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			// Set up test cloud provider.
			deleted := []string{}
			onDelete := func(id string) error {
				if tc.deleteError == nil {
					deleted = append(deleted, id)
				}
				return tc.deleteError
			}

			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithOnNodeGroupDelete(onDelete).
				WithAutoprovisioningEligibility(autoprovisioningEligibility).
				Build()
			// Set up each node group.
			for _, group := range tc.nodeGroups {
				provider.AddAutoprovisionedGkeNodeGroup(group.nodePoolName, group.id, group.size, group.exist, group.autoprovisioned, "", group.isAutopilot, group.isStable)
			}
			for _, group := range tc.nodeGroupsBlockedByServerError {
				provider.AddBlockedNodeGroupBlockedByServerError(group.nodePoolName, group.id, group.size, group.exist, group.autoprovisioned, "", group.isAutopilot, group.isStable)
			}
			for _, group := range tc.nodeGroupsBlockedByNotFoundError {
				provider.AddNodeGroupBlockedByNotFoundError(group.nodePoolName, group.id, group.size, group.exist, group.autoprovisioned, "", group.isAutopilot, group.isStable)
			}
			cloudProvider := newUnqueriableBlockedNodeGroupsProvider(t, provider)
			// Set up autoprovisioning manager.
			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: cloudProvider})
			computeClassLister := computeclass_lister.NewMockCrdLister([]computeclass.CRD{})
			em := experiments.NewMockManager()
			opts := AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:        cloudProvider,
				Backoff:              gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: computeClassLister}),
				Lister:               computeClassLister,
				ExperimentsManager:   em,
				OptionsTracker:       tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
			}
			manager := NewAutoprovisioningNodeGroupManager(opts)
			// Set up fake autoscalingCtx.
			fakeClient := &fake.Clientset{}
			fakeRecorder := kube_util.CreateEventRecorder(context.TODO(), fakeClient, false)
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, false, "test-configmap")
			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder: fakeLogRecorder,
				},
				ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
			}

			removedNodeGroups, err := manager.RemoveUnneededNodeGroups(context.TODO(), autoscalingCtx)

			removedNodeGroupIds := make([]string, len(removedNodeGroups))
			for i, nodeGroup := range removedNodeGroups {
				removedNodeGroupIds[i] = nodeGroup.Id()
			}
			assert.ElementsMatch(t, deleted, removedNodeGroupIds)

			// Assert expected node groups are removed.
			assert.Equal(t, tc.deleteError, err)
			if tc.expectedDelete {
				if assert.Equal(t, 1, len(deleted), "Unexpected node groups deleted: %v", deleted) {
					assert.True(t, oneOf(deleted[0], tc.allowedDeleted), "Unexpected node group deleted, got: %s, want one of: %v", deleted[0], tc.allowedDeleted)
				}
			} else {
				assert.Equal(t, 0, len(deleted), "Unexpected node groups deleted, got: %v, want: []", deleted)
			}
		})
	}
}

func TestRemoveUnneededNodeGroups_DeletedCccCleanup(t *testing.T) {
	cccs := []computeclass.CRD{
		computeclass.NewTestCrd(computeclass.WithLabel(labels.ComputeClassLabel), computeclass.WithCrdType(ccc.CrdType), computeclass.WithName("ccc-ap"), computeclass.WithAutoprovisioningEnabled()),
		computeclass.NewTestCrd(computeclass.WithLabel(labels.ComputeClassLabel), computeclass.WithCrdType(ccc.CrdType), computeclass.WithName("ccc-no-ap")),
	}

	notFoundErr := apierrors.NewNotFound(cccv1.Resource("computeclass"), "deleted-ccc")
	transientErr := errors.New("transient lookup error")
	templateNotFoundErr := apierrors.NewNotFound(cccv1.Resource("computeclass"), "template")

	testCases := []struct {
		name               string
		clusterNapEnabled  bool
		cccNapEnabled      bool
		cleanupFlagOn      bool
		giraffeFlagOff     bool
		autoscalerNames    []string
		lookupErr          error
		templateErr        error
		hasLabel           bool
		cccLabel           string
		nonAutoprovisioned bool
		size               int
		wantDeleted        bool
	}{
		{
			name:          "deleted ccc with cleanup CLI flag and Giraffe enabled",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "deleted-ccc",
			wantDeleted:   true,
		},
		{
			name:          "deleted ccc with cleanup CLI flag disabled",
			cccNapEnabled: true,
			cleanupFlagOn: false,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "deleted-ccc",
			wantDeleted:   false,
		},
		{
			name:           "deleted ccc with Giraffe kill switch disabled",
			cccNapEnabled:  true,
			cleanupFlagOn:  true,
			giraffeFlagOff: true,
			lookupErr:      notFoundErr,
			hasLabel:       true,
			cccLabel:       "deleted-ccc",
			wantDeleted:    false,
		},
		{
			name:          "deleted ccc with ccc NAP disabled",
			cccNapEnabled: false,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "deleted-ccc",
			wantDeleted:   false,
		},
		{
			name:              "deleted ccc with cluster NAP enabled and cleanup CLI flag disabled",
			clusterNapEnabled: true,
			cccNapEnabled:     true,
			cleanupFlagOn:     false,
			lookupErr:         notFoundErr,
			hasLabel:          true,
			cccLabel:          "deleted-ccc",
			wantDeleted:       true,
		},
		{
			name:          "transient lookup error does not allow deletion",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     transientErr,
			hasLabel:      true,
			cccLabel:      "deleted-ccc",
			wantDeleted:   false,
		},
		{
			name:          "label extraction NotFound error with empty crd name does not allow deletion",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			templateErr:   templateNotFoundErr,
			wantDeleted:   false,
		},
		{
			name:          "node group without compute class label is not deleted",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			wantDeleted:   false,
		},
		{
			name:          "node group with empty compute class label value is not deleted",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "",
			wantDeleted:   false,
		},
		{
			name:          "predefined compute class node group is not deleted",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "Balanced",
			wantDeleted:   false,
		},
		{
			name:          "existing ccc with NAP disabled is not deleted",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "ccc-no-ap",
			wantDeleted:   false,
		},
		{
			name:          "existing ccc with NAP enabled remains eligible",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "ccc-ap",
			wantDeleted:   true,
		},
		{
			name:               "non-autoprovisioned node group of deleted ccc is not deleted",
			cccNapEnabled:      true,
			cleanupFlagOn:      true,
			lookupErr:          notFoundErr,
			hasLabel:           true,
			cccLabel:           "deleted-ccc",
			nonAutoprovisioned: true,
			wantDeleted:        false,
		},
		{
			name:          "non-empty node group of deleted ccc is not deleted",
			cccNapEnabled: true,
			cleanupFlagOn: true,
			lookupErr:     notFoundErr,
			hasLabel:      true,
			cccLabel:      "deleted-ccc",
			size:          1,
			wantDeleted:   false,
		},
		{
			name:            "multi-instance CA handling unannotated cleans up deleted ccc",
			cccNapEnabled:   true,
			cleanupFlagOn:   true,
			autoscalerNames: []string{options.UnannotatedAutoscalerName, options.StandardAutoscalerName},
			lookupErr:       notFoundErr,
			hasLabel:        true,
			cccLabel:        "deleted-ccc",
			wantDeleted:     true,
		},
		{
			name:            "multi-instance CA not handling unannotated skips deleted ccc",
			cccNapEnabled:   true,
			cleanupFlagOn:   true,
			autoscalerNames: []string{options.SolverAutoscalerName},
			lookupErr:       notFoundErr,
			hasLabel:        true,
			cccLabel:        "deleted-ccc",
			wantDeleted:     false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubCrdLister{
				MockCrdLister: computeclass_lister.NewMockCrdListerWithLabel(cccs, labels.ComputeClassLabel),
				lookupErr:     tc.lookupErr,
			}
			crdLister := computeclass_lister.NewFilteredCccLister(stub, tc.autoscalerNames)

			eligibility := pkgcomputeclass.NewAutoprovisioningEligibility(crdLister, tc.cccNapEnabled)
			eligibility.SetClusterAutoprovisioningEnabled(tc.clusterNapEnabled)

			var deleted []string
			provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithOnNodeGroupDelete(func(id string) error {
					deleted = append(deleted, id)
					return nil
				}).
				WithAutoprovisioningEligibility(eligibility).
				Build()

			var spec *gkeclient.NodePoolSpec
			if tc.hasLabel {
				spec = &gkeclient.NodePoolSpec{
					Labels: map[string]string{
						labels.ComputeClassLabel: tc.cccLabel,
					},
				}
			}
			ng := &testComputeClassNodeGroup{
				TestGkeNodeGroup: provider.NewTestGkeNodeGroup("np1", "ng1", tc.size, true, !tc.nonAutoprovisioned, "", false, false, true),
				spec:             spec,
				templateErr:      tc.templateErr,
			}
			provider.InsertNodeGroup(ng)

			boolFlags := map[string]bool{}
			if tc.giraffeFlagOff {
				boolFlags[experiments.DeletedCccNodePoolCleanupFlag] = false
			}
			em := experiments.NewMockManagerWithOptions(gke_version.Version{}, boolFlags, map[string]string{})

			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider})
			manager := NewAutoprovisioningNodeGroupManager(AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:        provider,
				Backoff:              gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: crdLister}),
				Lister:               crdLister,
				ExperimentsManager:   em,
				OptionsTracker:       tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
				ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
				Flags: AutoprovisioningNodeGroupManagerFlags{
					CccNodeAutoprovisioningEnabled:   tc.cccNapEnabled,
					DeletedCccNodePoolCleanupEnabled: tc.cleanupFlagOn,
				},
			})

			fakeClient := &fake.Clientset{}
			fakeRecorder := kube_util.CreateEventRecorder(t.Context(), fakeClient, false)
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, false, "test-configmap")
			autoscalingCtx := &ca_context.AutoscalingContext{
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder: fakeLogRecorder,
				},
				ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
			}

			removed, err := manager.RemoveUnneededNodeGroups(t.Context(), autoscalingCtx)
			assert.NoError(t, err)
			if tc.wantDeleted {
				assert.Equal(t, []string{"ng1"}, deleted)
				assert.Len(t, removed, 1)
			} else {
				assert.Empty(t, deleted)
				assert.Empty(t, removed)
			}
		})
	}
}

func TestRecognizeFailedScaleUpReason(t *testing.T) {
	testCases := []struct {
		desc         string
		error        error
		wantedReason metrics.FailedScaleUpReason
	}{
		{
			desc:         "Account deleted error",
			error:        errors.New("Service account xyz does not exist"),
			wantedReason: gkeclient.ServiceAccountDeleted,
		},
		{
			desc:         "GKE Account permissions error returned by GKE API",
			error:        errors.New("The Kubernetes Engine service account is missing required permissions  on this project. See https://cloud.google.com/kubernetes-engine/docs/troubleshooting#gke_service_account_deleted for more info: required \"container.hostServiceAgent.use\" permission(s) for \"projects/xx\"., forbidden"),
			wantedReason: GKEServiceAccountPermissionError,
		},
		{
			desc:         "GKE Account permissions error returned by GCE API",
			error:        errors.New("Google Compute Engine: Required 'compute.instanceGroupManagers.create' permission for 'projects/xx'"),
			wantedReason: GKEServiceAccountPermissionError,
		},
		{
			desc:         "Out of quota error",
			error:        errors.New("CPU quota exceeded"),
			wantedReason: gce_cloudprovider.ErrorCodeQuotaExceeded,
		},
		{
			desc:         "Account named 'quota' deleted error",
			error:        errors.New("Service account quota does not exist"),
			wantedReason: gkeclient.ServiceAccountDeleted,
		},
		{
			desc:         "Project metadata conflict in statup script URL",
			error:        errors.New("Error occurred: clusters/node pools cannot be created while \"script-url\" is specified in the project metadata"),
			wantedReason: StartupScriptUrlConflict,
		},
		{
			desc:         "Any other error",
			error:        errors.New("Some error occurred while scaling up"),
			wantedReason: metrics.CloudProviderError,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			actual := recognizeFailedScaleUpReason(tc.error)
			if actual != tc.wantedReason {
				t.Errorf("recognizeFailedScaleUpReason(%v) = %v, want %v", tc.error, actual, tc.wantedReason)
			}
		})
	}
}

func TestNodeGroupManagerResourceLabels(t *testing.T) {
	pod := test.BuildTestPod("test-pod", 100, 100)
	pod.Spec.NodeSelector = map[string]string{"cloud.google.com/resourcelabel_annotation": ""}
	wantSystemLabels := map[string]string{"cloud.google.com/resourcelabel_annotation": ""}

	t.Run("check resource labels", func(t *testing.T) {
		provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
			WithAutoprovisioningLocations("us-central1-c").
			WithAllZones("us-central1-a", "us-central1-b", "us-central1-c").
			WithAutoprovisioningDefaultFamily(machinetypes.E2).
			WithAutoprovisioningEnabled(true).
			Build()
		em := experiments.NewMockManager()
		manager := NewAutoprovisioningNodeGroupManager(AutoprovisioningNodeGroupManagerOptions{
			CloudProvider:        provider,
			Flags:                AutoprovisioningNodeGroupManagerFlags{},
			Lister:               computeclass_lister.NewMockCrdLister([]computeclass.CRD{}),
			ExperimentsManager:   em,
			OptionsTracker:       tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
			ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
		})

		reqs, err := manager.extractRequirements([]*apiv1.Pod{pod}, machinetypes.GpuRequest{}, TpuRequest{})
		assert.Empty(t, err)
		assert.Len(t, reqs, 1)
		assert.Equal(t, wantSystemLabels, reqs[0].systemLabels)
	})

}

// TestNewAutoprovisioningNodeGroupManagerGeneratorsOrder - logic in autoprovisioning/injection.go depends on the
// expected spec generators order specified in the tests
func TestNewAutoprovisioningNodeGroupManagerGeneratorsOrder(t *testing.T) {
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().
		WithMachineTypes("test-machine-type").
		WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
		Build()

	slMatcher, err := labels.NewMatcher([]string{"test"})
	assert.NoError(t, err)

	expectedSpecGenerators := []NodePoolSpecGenerator{
		NewGpuRequestGenerator(provider),
		NewTpuRequestGenerator(provider),
		NewBootDiskConfigGenerator(provider),
		NewReservationGenerator(nil, ReservationFlags{
			SpecificTypeReservationMatchEnabled: true,
		}, "", nil, nil, nil),
		NewWorkloadSeparationGenerator(slMatcher),
		NewCSNGenerator(true),
		NewMachineSelectionGenerator(nil, machineselection.Selector{}, nil),
		NewPlacementGroupGenerator(provider, placement.NewFakeResourcePolicyPullerProvider([]*gceclient.GceResourcePolicy{}, nil)),
		NewSandboxTypeGenerator(),
		NewPreemeptionOptionGenerator(true),
		NewConsolidationDelayGenerator(nil),
		NewExtendedDurationPodGenerator(provider, nil),
		NewComputeClassGenerator(provider, computeclass_lister.NewMockCrdListerWithLabel(nil, ""), true, true, nil),
		NewSelfServiceGenerator(provider.SelfService()),
		NewPodIsolationLabelGenerator(provider),
		NewPodCapacityLabelGenerator(provider),
		NewLocalSSDConfigGenerator(provider, gkelocalssdsize.NewDynamicLocalSSDDiskSizeProvider(machinetypes.LocalSSDDiskSizes)),
		NewMultiNetworkingGenerator(nil),
		NewSystemLabelsGenerator(slMatcher),
		NewFlexStartGenerator(nil),
		NewMaxRunDurationGenerator(nil, provider),
		NewLinuxNodeConfigGenerator(),
		NewKubeletConfigGenerator(),
		NewMaxPodsPerNodeGenerator(provider, nil),
		NewSpecifiedZonesGenerator(provider, true, nil),
		NewResourceLabelsGenerator(),
		NewProvisioningRequestGenerator(experiments.NewMockManager(), provider),
		NewAcceleratorSliceGenerator(provider),
		NewNodeVersionGenerator(),
		NewConfidentialNodeGenerator(provider),
	}

	t.Run("check order of manager's generators", func(t *testing.T) {
		em := experiments.NewMockManager()
		manager := NewAutoprovisioningNodeGroupManager(AutoprovisioningNodeGroupManagerOptions{
			CloudProvider:      provider,
			ReservationsPuller: nil,
			Flags: AutoprovisioningNodeGroupManagerFlags{
				TpuAutoprovisioningEnabled: true,
				ReservationFlags: ReservationFlags{
					SpecificTypeReservationMatchEnabled: true,
				},
				ProvisioningLabelEnabled: true,
				MultiNetworkingEnabled:   true,
				BootDiskConfigEnabled:    true,
			},
			AllowlistedSystemLabelsMatcher: slMatcher,
			Lister:                         computeclass_lister.NewMockCrdListerWithLabel(nil, ""),
			ExperimentsManager:             em,
			OptionsTracker:                 tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
			ResourcePolicyPuller:           &placement.FakeResourcePolicyPullerProvider{},
		})
		assert.Equal(t, len(expectedSpecGenerators), len(manager.specGenerators))
		for i, generator := range manager.specGenerators {
			assert.Equal(t, reflect.TypeOf(expectedSpecGenerators[i]), reflect.TypeOf(generator), fmt.Sprintf("%s is not equal to %s", reflect.TypeOf(expectedSpecGenerators[i]), reflect.TypeOf(generator)))
		}
	})
}

func TestIsDraTpuPod(t *testing.T) {
	draTpuCC := computeclass.NewTestCrd(
		computeclass.WithLabel(labels.ComputeClassLabel),
		computeclass.WithName("dra-tpu-cc"),
		computeclass.WithTpuDriverMode(computeclass.TpuDriverModeDynamicResourceAllocation),
	)

	devicePluginTpuCC := computeclass.NewTestCrd(
		computeclass.WithLabel(labels.ComputeClassLabel),
		computeclass.WithName("device-plugin-tpu-cc"),
		computeclass.WithTpuDriverMode(computeclass.TpuDriverModeDevicePlugin),
	)

	draPod := buildTpuPod("dra-tpu", "", 0, "")
	draPod.Spec.ResourceClaims = []apiv1.PodResourceClaim{{Name: "tpu"}}
	draPod = addSeparation(draPod, labels.ComputeClassLabel, draTpuCC.Name(), true)

	draPodNoResourceClaims := buildTpuPod("dra-tpu-no-resource-claims", "", 0, "")
	draPodNoResourceClaims = addSeparation(draPodNoResourceClaims, labels.ComputeClassLabel, draTpuCC.Name(), false)

	devicePluginPod := buildTpuPod("dp-tpu", "", 4, "")
	devicePluginPod = addSeparation(devicePluginPod, labels.ComputeClassLabel, devicePluginTpuCC.Name(), true)

	noCCPod := buildTpuPod("no-cc-tpu", "", 4, "")

	lister := computeclass_lister.NewMockCrdListerWithLabel([]computeclass.CRD{draTpuCC, devicePluginTpuCC}, labels.ComputeClassLabel)
	provider := gke.NewTestAutoprovisioningCloudProviderBuilder().WithAutoprovisioningEnabled(true).Build()
	em := experiments.NewMockManager()
	manager := NewAutoprovisioningNodeGroupManager(AutoprovisioningNodeGroupManagerOptions{
		Lister:               lister,
		CloudProvider:        provider,
		ExperimentsManager:   em,
		OptionsTracker:       tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{}, em),
		ResourcePolicyPuller: &placement.FakeResourcePolicyPullerProvider{},
	})

	tests := []struct {
		name    string
		pod     *apiv1.Pod
		wantDra bool
	}{
		{
			name:    "DRATpuPod",
			pod:     draPod,
			wantDra: true,
		},
		{
			name:    "DRATpuPodNoResourceClaims",
			pod:     draPodNoResourceClaims,
			wantDra: false,
		},
		{
			name:    "DevicePluginTpuPod",
			pod:     devicePluginPod,
			wantDra: false,
		},
		{
			name:    "NoCCPod",
			pod:     noCCPod,
			wantDra: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantDra, manager.isDraTpuPod(tc.pod))
		})
	}
}

func oneOf(x string, ys []string) bool {
	for _, y := range ys {
		if x == y {
			return true
		}
	}
	return false
}

// asyncNodeGroupInitializerMock implements interfaces.AsyncNodeGroupFinalizer
// Used to await node pool initialization in tests.
type asyncNodeGroupInitializerMock struct {
	t        *testing.T
	sizes    map[string]int64
	executed chan struct{}
	mutex    sync.Mutex // guards result
	result   *nodegroups.AsyncNodeGroupCreationResult
}

func newAsyncNodeGroupInitializer(t *testing.T) *asyncNodeGroupInitializerMock {
	return &asyncNodeGroupInitializerMock{
		t:        t,
		executed: make(chan struct{}, 1),
	}
}

func (m *asyncNodeGroupInitializerMock) InitializeNodeGroup(result nodegroups.AsyncNodeGroupCreationResult) {
	m.mutex.Lock()
	if m.result != nil {
		m.mutex.Unlock()
		m.t.Fatalf("initializer was already executed")
		return
	}
	m.result = &result
	m.mutex.Unlock()
	m.executed <- struct{}{}
}

func (m *asyncNodeGroupInitializerMock) GetTargetSize(nodeGroup string) int64 {
	return m.sizes[nodeGroup]
}

func (m *asyncNodeGroupInitializerMock) SetTargetSize(nodeGroup string, size int64) {
	m.sizes[nodeGroup] = size
}

func (m *asyncNodeGroupInitializerMock) ChangeTargetSize(nodeGroup string, delta int64) {
	m.sizes[nodeGroup] = m.sizes[nodeGroup] + delta
}

func (m *asyncNodeGroupInitializerMock) AwaitResultOrFail() *nodegroups.AsyncNodeGroupCreationResult {
	select {
	case x := <-m.executed:
		m.executed <- x
	default:
		m.t.Fatalf("initializer was not executed within the timeout")
		return nil
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	return m.result
}

func createCSNPod(name string, cpu int64, mem int64, options ...func(*apiv1.Pod)) *apiv1.Pod {
	p := test.BuildTestPod(name, cpu, mem, options...)
	csn.MakePodCSN(p, "ns/buffer")
	return p
}

type edpTestGkeManager struct {
	*gke.GkeManagerMock
	mcp *machinetypes.MachineConfigProvider
}

func (m *edpTestGkeManager) GetMachineType(mtName, _ string) (gce_cloudprovider.MachineType, error) {
	mt, err := m.mcp.ToMachineType(mtName)
	if err != nil {
		return gce_cloudprovider.MachineType{Name: mtName, CPU: 4, Memory: 16 * 1024 * 1024 * 1024}, nil
	}
	return mt.MachineType, nil
}

func (m *edpTestGkeManager) GetMigTemplateNodeInfo(mig *gke.GkeMig) (*framework.NodeInfo, error) {
	mt, err := m.mcp.ToMachineType(mig.Spec().MachineType)
	cpuMillis := int64(4000)
	memBytes := int64(16 * 1024 * 1024 * 1024)
	if err == nil && mt.CPU > 0 {
		cpuMillis = mt.CPU * 1000
		memBytes = mt.Memory
	}
	n := test.BuildTestNode(mig.GceRef().Name+"-template", cpuMillis, memBytes)
	n.Labels = map[string]string{}
	for k, v := range mig.Spec().Labels {
		n.Labels[k] = v
	}
	n.Spec.Taints = append([]apiv1.Taint(nil), mig.Spec().Taints...)
	return framework.NewTestNodeInfo(n), nil
}

func TestExtendedDurationPodStandardManagedComputeClass(t *testing.T) {
	const (
		zone          = "us-central1-c"
		caVersionStr  = "1.37.1-gke.1000"
		minEnabledVer = "1.37.0-gke.0"
	)
	caVer, err := gke_version.FromString(caVersionStr)
	assert.NoError(t, err)

	ekFamily := "ek"
	n2Family := "n2"
	managedNodeTaint := apiv1.Taint{
		Key:    labels.ManagedNodeLabel,
		Value:  "true",
		Effect: apiv1.TaintEffectNoSchedule,
	}

	buildEdpPod := func(ccName string) *apiv1.Pod {
		p := test.BuildTestPod("edp-pod", 200, 256*1024*1024)
		p.Spec.NodeSelector = map[string]string{
			labels.ComputeClassLabel: ccName,
		}
		p.Spec.Tolerations = []apiv1.Toleration{
			{
				Key:      labels.ManagedNodeLabel,
				Operator: apiv1.TolerationOpEqual,
				Value:    "true",
				Effect:   apiv1.TaintEffectNoSchedule,
			},
		}
		p.Spec.Affinity = &apiv1.Affinity{
			NodeAffinity: &apiv1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
					NodeSelectorTerms: []apiv1.NodeSelectorTerm{
						{
							MatchExpressions: []apiv1.NodeSelectorRequirement{
								{
									Key:      labels.ExtendedDurationPodsLabel,
									Operator: apiv1.NodeSelectorOpIn,
									Values:   []string{"200m", "X"},
								},
							},
						},
					},
				},
			},
		}
		return p
	}

	testCases := []struct {
		name                 string
		cc                   computeclass.CRD
		flagEnabled          bool
		targetNodeVersion    string
		wantNodeGroupsInject bool
		wantEdpSpecValue     string
	}{
		{
			name: "managed resizable ComputeClass with flag enabled provisions X EDP managed pool",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("managed-ek"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithAutopilotManaged(),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(
						crd_rules.WithMachineFamilyRule(&ekFamily),
						crd_rules.WithAutopilotModeRule(),
					),
				}),
			),
			flagEnabled:          true,
			wantNodeGroupsInject: true,
			wantEdpSpecValue:     "X",
		},
		{
			name: "managed non-resizable ComputeClass with flag enabled provisions numeric EDP managed pool",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("managed-n2"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithAutopilotManaged(),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(
						crd_rules.WithMachineFamilyRule(&n2Family),
						crd_rules.WithAutopilotModeRule(),
					),
				}),
			),
			flagEnabled:          true,
			wantNodeGroupsInject: true,
			wantEdpSpecValue:     "200m",
		},
		{
			name: "managed ComputeClass with flag disabled does not inject EDP node groups",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("managed-flag-off"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithAutopilotManaged(),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(
						crd_rules.WithMachineFamilyRule(&n2Family),
						crd_rules.WithAutopilotModeRule(),
					),
				}),
			),
			flagEnabled:          false,
			wantNodeGroupsInject: false,
		},
		{
			name: "managed ComputeClass with pinned nodeVersion does not inject EDP node groups",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("managed-pinned-ver"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithAutopilotManaged(),
				computeclass.WithNodeVersion("1.36.6-gke.1000"),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(
						crd_rules.WithMachineFamilyRule(&n2Family),
						crd_rules.WithAutopilotModeRule(),
					),
				}),
			),
			flagEnabled:          true,
			wantNodeGroupsInject: false,
		},
		{
			name: "managed ComputeClass with cluster targetNodeVersion set still injects EDP node groups",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("managed-cluster-target-ver"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithAutopilotManaged(),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(
						crd_rules.WithMachineFamilyRule(&n2Family),
						crd_rules.WithAutopilotModeRule(),
					),
				}),
			),
			flagEnabled:          true,
			targetNodeVersion:    "1.36.5-gke.1000",
			wantNodeGroupsInject: true,
			wantEdpSpecValue:     "200m",
		},
		{
			name: "unmanaged ComputeClass with flag enabled does not inject EDP node groups",
			cc: computeclass.NewTestCrd(
				computeclass.WithLabel(labels.ComputeClassLabel),
				computeclass.WithName("unmanaged-n2"),
				computeclass.WithAutoprovisioningEnabled(),
				computeclass.WithRules([]crd_rules.Rule{
					crd_rules.NewRule(crd_rules.WithMachineFamilyRule(&n2Family)),
				}),
			),
			flagEnabled:          true,
			wantNodeGroupsInject: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mcp := machinetypes.NewMachineConfigProvider(nil)
			resourceLimiter := cloudprovider.NewResourceLimiter(
				map[string]int64{},
				map[string]int64{
					cloudprovider.ResourceNameCores:  10000,
					cloudprovider.ResourceNameMemory: 10000 * 1024 * 1024 * 1024,
				},
			)
			gkeManagerMock := &gke.GkeManagerMock{}
			gkeManagerMock.On("GetResourceLimiter", mock.Anything).Return(resourceLimiter, nil).Maybe()
			gkeManagerMock.On("GetProjectId").Return("test-project").Maybe()
			gkeManagerMock.On("GetLocation").Return(zone).Maybe()
			gkeManagerMock.On("GetClusterName").Return("test-cluster").Maybe()
			gkeManagerMock.On("IsNodeAutoprovisioningEnabled").Return(true).Maybe()
			gkeManagerMock.On("UseAutoprovisioningFeaturesForPodRequirements", mock.Anything).Return(true).Maybe()
			gkeManagerMock.On("UseAutoprovisioningFeaturesForNodeGroup", mock.Anything).Return(true).Maybe()
			gkeManagerMock.On("GetBlockedGkeMigs", gke.IrretrievableMigReasonNotFound).Return([]*gke.GkeMig{}).Maybe()
			gkeManagerMock.On("GetBlockedGkeMigs", gke.IrretrievableMigReasonServerError, gke.IrretrievableMigReasonForbidden).Return([]*gke.GkeMig{}).Maybe()
			gkeManagerMock.On("AreConfidentialNodesEnabled").Return(false).Maybe()
			gkeManagerMock.On("GetConfidentialInstanceType").Return("").Maybe()
			gkeManagerMock.On("GetDefaultNodePoolMinCpuPlatform").Return("").Maybe()
			gkeManagerMock.On("IsClusterUsingPSCInfrastructure").Return(false).Maybe()
			gkeManagerMock.On("IsMachineSerenityLabelsEnabled").Return(false).Maybe()
			gkeManagerMock.On("IsDefaultCCCEnabled").Return(false).Maybe()
			gkeManagerMock.On("GetDefaultEnablePrivateNodes").Return(false).Maybe()
			gkeManagerMock.On("GetAllNodePoolNames").Return(sets.New[string]()).Maybe()
			gkeManagerMock.On("IsArmMachineFallbacksEnabled").Return(false).Maybe()
			gkeManagerMock.On("GetAutoprovisioningLocations").Return([]string{zone}).Maybe()
			gkeManagerMock.On("GetAllZones").Return([]string{zone}, nil).Maybe()
			gkeManagerMock.On("GetStandardZones").Return([]string{zone}, nil).Maybe()
			gkeManagerMock.On("GetAIZones").Return([]string{}, nil).Maybe()
			gkeManagerMock.On("TrimLocationsForMachineConfig", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return([]string{zone}).Maybe()
			gkeManagerMock.On("ValidateLocationForDiskType", mock.Anything, mock.Anything).Return(true, "", nil).Maybe()
			gkeManagerMock.On("GetDefaultNodePoolDiskSizeGB").Return(int64(100)).Maybe()
			gkeManagerMock.On("GetDefaultNodePoolDiskType").Return("pd-balanced").Maybe()
			gkeManagerMock.On("GetAutoprovisioningDefaultFamily").Return(machinetypes.E2).Maybe()
			gkeManagerMock.On("GetGeneralPurposeMachineFamilies").Return([]string{"e2", "n2", "ek"}).Maybe()
			gkeManagerMock.On("ResizingEnabled", mock.Anything).Return(true).Maybe()
			gkeManagerMock.On("IsResizableVmEnabledInAutopilot", mock.Anything).Return(true).Maybe()
			gkeManagerMock.On("IsE4StatefulEnabledInAutopilot").Return(false).Maybe()
			gkeManagerMock.On("IsE4PrioritizationEnabledInAutopilot").Return(false).Maybe()
			gkeManagerMock.On("IsResizableVmWithinPodFamilyEnabled", mock.Anything).Return(true).Maybe()
			gkeManagerMock.On("IsExtendedFallbacksEnabled").Return(false).Maybe()
			gkeManagerMock.On("GetDeploymentType", mock.Anything, mock.Anything).Return(gke.DeploymentTypeNone).Maybe()
			gkeManagerMock.On("GetImageTypeForNap", mock.Anything).Return("COS_CONTAINERD").Maybe()
			gkeManagerMock.On("GetOsDistributionForNap", mock.Anything).Return(gce_cloudprovider.OperatingSystemDistributionCOS).Maybe()
			gkeManagerMock.On("GetNumberOfSurgeNodesInMig", mock.Anything).Return(0).Maybe()
			gkeManagerMock.On("GetGkeMigs").Return([]*gke.GkeMig{}).Maybe()
			gkeManagerMock.On("GetTargetNodeVersion").Return(tc.targetNodeVersion).Maybe()
			gkeManager := &edpTestGkeManager{GkeManagerMock: gkeManagerMock, mcp: mcp}

			stringFlags := map[string]string{
				experiments.EnableResizableVmEdpMinGKEVersionFlag: "1.29.0-gke.100",
			}
			if tc.flagEnabled {
				stringFlags[experiments.ExtendedDurationPodsOnManagedNodesMinCAVersionFlag] = minEnabledVer
			}
			em := experiments.NewMockManagerWithOptions(caVer, nil, stringFlags)

			debuggingSnapshotter, _ := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(true)
			provider, err := gke.BuildGkeCloudProvider(
				gkeManager,
				nil,
				nil,
				false, // Standard cluster (autopilotEnabled = false)
				zone,
				debuggingSnapshotter,
				false,
				false,
				nil,
				"",
				em,
				mcp,
				nil,
				1000,
				selfservice.NewRegistry(em),
			)
			assert.NoError(t, err)
			assert.Equal(t, tc.flagEnabled, provider.IsEdpOnManagedNodesEnabled())

			lister := computeclass_lister.NewMockCrdListerWithLabel([]computeclass.CRD{tc.cc}, labels.ComputeClassLabel)
			processor := internal_customresources.NewProcessor(nodetemplate.NewCache(100))
			processor.SetContext(&ca_context.AutoscalingContext{CloudProvider: provider, DebuggingSnapshotter: debuggingSnapshotter})

			manager := NewAutoprovisioningNodeGroupManager(AutoprovisioningNodeGroupManagerOptions{
				CloudProvider:                    provider,
				Backoff:                          gke_backoff.NewGkeBackoff(gke_backoff.Config{CustomResourceProcessor: processor, NpcLister: lister}),
				MaxAutoprovisionedNodeGroupCount: 10,
				Lister:                           lister,
				ExperimentsManager:               em,
				ResizableMachineTypesProvider:    config.NewSimpleStringSetProvider([]string{"ek-standard-2", "ek-standard-4", "ek-standard-8"}),
				OptionsTracker:                   tracking.TestOptionsTracker(options.AutoscalingOptions{}, gkeclient.Cluster{ClusterVersion: caVersionStr}, em),
				ResourcePolicyPuller:             &placement.FakeResourcePolicyPullerProvider{},
			})

			dsLister, err := kube_util.NewTestDaemonSetLister([]*appsv1.DaemonSet{})
			assert.NoError(t, err)
			fakeClient := fake.NewSimpleClientset()
			fakeRecorder := kube_util.CreateEventRecorder(t.Context(), fakeClient, false)
			fakeLogRecorder, err := utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, false, "test-configmap")
			assert.NoError(t, err)

			autoscalingCtx := &ca_context.AutoscalingContext{
				CloudProvider:      provider,
				ProcessorCallbacks: callbacks.NewTestProcessorCallbacks(),
				ClusterSnapshot:    testsnapshot.NewTestSnapshotOrDie(t),
				AutoscalingKubeClients: ca_context.AutoscalingKubeClients{
					LogRecorder:    fakeLogRecorder,
					ListerRegistry: kube_util.NewListerRegistry(nil, nil, nil, nil, dsLister, nil, nil, nil, nil),
				},
				DebuggingSnapshotter: debuggingSnapshotter,
			}

			pod := buildEdpPod(tc.cc.Name())
			nodeGroups, nodeInfos, err := manager.Process(t.Context(), autoscalingCtx, []cloudprovider.NodeGroup{}, map[string]*framework.NodeInfo{}, []*apiv1.Pod{pod})
			assert.NoError(t, err)

			if !tc.wantNodeGroupsInject {
				assert.Empty(t, nodeGroups)
				assert.Empty(t, nodeInfos)
				return
			}

			if assert.NotEmpty(t, nodeGroups) {
				edpMigCount := 0
				nonEdpMigCount := 0
				for _, ng := range nodeGroups {
					mig, ok := ng.(*gke.GkeMig)
					if !assert.True(t, ok, "expected *gke.GkeMig, got %T", ng) {
						continue
					}
					assert.True(t, mig.AutopilotManaged())
					assert.True(t, mig.Spec().AutopilotManaged)
					assert.Equal(t, "true", mig.Spec().Labels[labels.ManagedNodeLabel])
					assert.Contains(t, mig.Spec().Taints, managedNodeTaint)

					ni := nodeInfos[mig.Id()]
					if assert.NotNil(t, ni) {
						assert.Equal(t, "true", ni.Node().Labels[labels.ManagedNodeLabel])
						assert.Contains(t, ni.Node().Spec.Taints, managedNodeTaint)
					}

					if mig.Spec().ExtendedDurationPods == "" {
						nonEdpMigCount++
						assert.NotContains(t, mig.Spec().Labels, labels.ExtendedDurationPodsLabel)
						continue
					}

					edpMigCount++
					assert.Equal(t, tc.wantEdpSpecValue, mig.Spec().ExtendedDurationPods)
					assert.Equal(t, tc.wantEdpSpecValue, mig.Spec().Labels[labels.ExtendedDurationPodsLabel])
					if ni != nil {
						assert.Equal(t, tc.wantEdpSpecValue, ni.Node().Labels[labels.ExtendedDurationPodsLabel])
					}
				}
				assert.Greater(t, edpMigCount, 0, "expected EDP node groups to be injected")
				assert.Equal(t, nonEdpMigCount, edpMigCount, "ExtendedDurationGenerator pairs each regular option with an EDP option")
			}
		})
	}
}

type stubCrdLister struct {
	*computeclass_lister.MockCrdLister
	lookupErr error
}

func (s *stubCrdLister) NodeGroupCrd(nodeGroup cloudprovider.NodeGroup) (computeclass.CRD, string, error) {
	c, name, err := s.MockCrdLister.NodeGroupCrd(nodeGroup)
	if err != nil && s.lookupErr != nil {
		return nil, name, s.lookupErr
	}
	return c, name, err
}

type testComputeClassNodeGroup struct {
	*gke.TestGkeNodeGroup
	spec        *gkeclient.NodePoolSpec
	templateErr error
}

func (ng *testComputeClassNodeGroup) Spec() *gkeclient.NodePoolSpec {
	return ng.spec
}

func (ng *testComputeClassNodeGroup) TemplateNodeLabels() (map[string]string, error) {
	if ng.templateErr != nil {
		return nil, ng.templateErr
	}
	return map[string]string{}, nil
}
