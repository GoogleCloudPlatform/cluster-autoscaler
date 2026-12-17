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

package autoscaler

import (
	ctx "context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"golang.org/x/oauth2"
	cbv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	cr_v1alpha1 "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/capacityrequests/apis/internal.autoscaling.gke.io/v1alpha1"
	fakeapi "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"sigs.k8s.io/cluster-autoscaler/pkg/loop"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	rmfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	nsf "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodesnowflake"
	fakeclock "k8s.io/utils/clock/testing"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
)

const (
	project  = "test-project"
	location = "test-location"
)

func TestBuilder_Overrides(t *testing.T) {
	fakeOptions := internalopts.AutoscalingOptions{}
	fakeCAVersion, err := version.FromString("34.1.0")
	assert.NoError(t, err)
	// TODO(b/466598792): pass a fake evaluator.
	fakeExperimentManager := experiments.NewManager(fakeCAVersion, experiments.NewNoopEvaluator())
	tracker := optstracking.NewOptionsTracker(fakeOptions, fakeExperimentManager)

	fakeToken := &oauth2.Token{AccessToken: "fake-test-token"}
	fakeTokenSource := oauth2.StaticTokenSource(fakeToken)

	// TODO(b/456722077): introduce a fake client to wrap this logic.
	fakePR := provreqclient.ProvisioningRequestWrapperForTesting("my-namespace", "my-pr-name")
	fakePrClient := provreqclient.NewFakeProvisioningRequestClient(ctx.Background(), t, fakePR)
	fakePrInjector := provreq.NewFakePodsInjector(fakePrClient, fakeclock.NewFakePassiveClock(time.Now()))
	fakePrCache := MustCreatePRCache(fakePrClient)

	// TODO(b/481602752): Pass a fake source after refactoring it to be an interface.
	machineConfigProvider := machinetypes.NewMachineConfigProvider(nil)

	// Clients.
	kubeConfig := &rest.Config{}
	provConfigInformer := MustCreateProviderConfigInformer(fakeOptions, kubeConfig)
	httpClient := MustCreateHttpClient(fakeTokenSource)
	fakeGkeApiClient := fakeapi.NewClient(nil, nil).
		WithLocation(location).
		WithProject(project)

	selfService := selfservice.NewRegistry(fakeExperimentManager)
	gkeClient := MustCreateGKEClient(fakeGkeApiClient, nil, project, location, fakeOptions, provConfigInformer, machineConfigProvider, fakeExperimentManager, selfService)
	fakeInformerFactory := informers.NewSharedInformerFactory(nil, 0)
	fakeCbClient, err := cbclient.NewCapacityBufferClient(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	assert.NoError(t, err)
	fakeTagClient := rmfake.NewClient()

	// TODO(b/450181314): Refactor this test passing fake clients once are available.
	b := NewBuilder(tracker).
		WithSelfService(selfService).
		WithCAVersion(fakeCAVersion).
		WithProjectID(project).
		WithLocation(location).
		WithTokenSource(fakeTokenSource).
		WithProvReqClient(fakePrClient).
		WithProvReqInjector(fakePrInjector).
		WithHttpClient(httpClient).
		WithProvReqCache(fakePrCache).
		WithMachineConfigProvider(machineConfigProvider).
		WithKubeConfig(kubeConfig).
		WithKubeJSON(kubeConfig).
		WithProviderConfigInformer(provConfigInformer).
		WithGkeClient(gkeClient).
		WithResourceManagerTagClient(fakeTagClient).
		WithPodObserver(&loop.UnschedulablePodObserver{}).
		WithSnowflakeWatcher(nsf.NewNoOpWatcher()).
		WithInformerFactory(fakeInformerFactory).
		WithCapacityBufferClient(fakeCbClient)

	assert.Equal(t, fakeExperimentManager, b.optsTracker.ExperimentsManager())
	assert.Equal(t, &fakeCAVersion, b.caVersion)
	assert.Equal(t, "test-project", b.projectID)
	assert.Equal(t, "test-location", b.location)
	assert.Equal(t, fakeTokenSource, b.tokenSource)

	assert.Equal(t, fakePrClient, b.prClient, "ProvReqClient should match the injected pointer")
	assert.Equal(t, fakePrInjector, b.prInjector, "ProvReqInjector should match the injected pointer")
	assert.Equal(t, fakePrCache, b.prCache, "ProvReqCache should match the injected pointer")
	assert.Equal(t, machineConfigProvider, b.machineConfigProvider, "MachineConfigProvider should match the injected pointer")
	assert.Equal(t, provConfigInformer, b.provConfigInformer, "ProvConfigInformer client should match the injected pointer")
	assert.Equal(t, gkeClient, b.gkeClient, "GKE client should match the injected pointer")
	assert.Equal(t, fakeTagClient, b.resourceManagerTagClient, "ResourceManagerTagClient should match the injected pointer")
	assert.Equal(t, fakeInformerFactory, b.informerFactory, "InformerFactory should match the injected pointer")
	assert.Equal(t, fakeCbClient, b.capacityBufferClient, "CapacityBufferClient should match the injected pointer")

	assert.NotNil(t, b.podObserver, "PodObserver should be strictly injected")

	assert.NotNil(t, b.snowflakeWatcher, "SnowflakeWatcher should be strictly injected")
}

func TestIsSynchronizedBackoffEnabled(t *testing.T) {
	testCases := []struct {
		name                   string
		csnEnabled             bool
		asyncNodeGroupsEnabled bool
		expected               bool
	}{
		{
			name:                   "both disabled",
			csnEnabled:             false,
			asyncNodeGroupsEnabled: false,
			expected:               false,
		},
		{
			name:                   "CSN enabled",
			csnEnabled:             true,
			asyncNodeGroupsEnabled: false,
			expected:               true,
		},
		{
			name:                   "AsyncNodeGroups enabled",
			csnEnabled:             false,
			asyncNodeGroupsEnabled: true,
			expected:               true,
		},
		{
			name:                   "both enabled",
			csnEnabled:             true,
			asyncNodeGroupsEnabled: true,
			expected:               true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := internalopts.AutoscalingOptions{}
			opts.CSNEnabled = tc.csnEnabled
			opts.AsyncNodeGroupsEnabled = tc.asyncNodeGroupsEnabled

			got := isSynchronizedBackoffEnabled(opts)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestRegisterCapacityRequestAndBufferSchemes(t *testing.T) {
	RegisterCapacityRequestAndBufferSchemes()

	if _, _, err := scheme.Scheme.ObjectKinds(&cr_v1alpha1.CapacityRequest{}); err != nil {
		t.Errorf("scheme.Scheme.ObjectKinds(CapacityRequest) returned unexpected error: %v", err)
	}
	if _, _, err := scheme.Scheme.ObjectKinds(&cbv1beta1.CapacityBuffer{}); err != nil {
		t.Errorf("scheme.Scheme.ObjectKinds(CapacityBuffer) returned unexpected error: %v", err)
	}
}
