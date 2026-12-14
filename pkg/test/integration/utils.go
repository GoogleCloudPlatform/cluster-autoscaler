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

package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	netapi "github.com/GoogleCloudPlatform/gke-networking-api/apis/network/v1"
	netlister "github.com/GoogleCloudPlatform/gke-networking-api/client/network/listers/network/v1"
	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	cccfake "github.com/googlecloudplatform/compute-class-api/client/clientset/versioned/fake"
	"github.com/stretchr/testify/assert"
	"golang.org/x/oauth2"
	"google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cbv1beta1listers "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/listers/autoscaling.x-k8s.io/v1beta1"
	prv1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/kubernetes/pkg/features"

	mccfake "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/client/clientset/versioned/fake"
	mcv1 "k8s.io/gke-autoscaling/cluster-autoscaler/apis/machineconfig/cloud.google.com/v1"
	osconfig "k8s.io/gke-autoscaling/cluster-autoscaler/config"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoprovisioning/selfservice"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/autoscaler"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/bulkmig"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/consumablereservations"
	fakegce "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizablevms"
	resizablevmsfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizablevms/fake"
	resizerequest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/resizerequest/fake"
	gkeclientfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/nodetemplate"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
	rmfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	npc_client "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/client"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	nodesizerecommenderfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/nodesizerecommender/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	fakeflexadvisor "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gkedebuggingsnapshot"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/networking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodequota"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/nodesnowflake"
	prmanager "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/manager"
	integration_ccc "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/ccc"
	provreqtest "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/provreq"
	visibilityfake "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/visibility/fake"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	"sigs.k8s.io/cluster-autoscaler/pkg/loop"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	fake_k8s "sigs.k8s.io/cluster-autoscaler/pkg/utils/fake"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/test/integration/reactors"
	updateinfov1alpha1 "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/updateinfos/apis/nodemanagement.gke.io/v1alpha1"
	updateinfosclient "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/updateinfos/client/clientset/versioned/fake"
	updateinfosinformers "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/updateinfos/client/informers/externalversions"
	schedulerconfiglatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	fakeclock "k8s.io/utils/clock/testing"
)

var metricsRegisterOnce sync.Once

// TestInfrastructure holds the dependencies for a test.
type TestInfrastructure struct {
	// Fakes encapsulates all the fake clients and providers.
	Fakes *FakeSet
	// Snapshotter represents the debugging snapshotter.
	Snapshotter *gkedebuggingsnapshot.GkeDebuggingSnapshotter
	// MachineConfigProvider provides GKE machine hardware configuration specs.
	MachineConfigProvider *machinetypes.MachineConfigProvider
	// GkeCache holds the GKE cache instance.
	GkeCache *gke.GkeCache
	// GceCache holds the GCE cache instance.
	GceCache *gce.GceCache
}

// SetupInfrastructure initializes the standard set of test dependencies.
// It registers all metrics (once) and resets them to prevent cross-test contamination.
func SetupInfrastructure(ctx context.Context, t testing.TB) *TestInfrastructure {
	t.Helper()
	metricsRegisterOnce.Do(metrics.RegisterAll)
	metrics.ResetAllForTest()

	snapshotter, err := gkedebuggingsnapshot.NewGkeDebuggingSnapshotter(false)
	assert.NoError(t, err)

	fakes := NewFakeSet(ctx, t)

	mcp := machinetypes.NewMachineConfigProvider(nil)

	gceCache := gce.NewGceCache()
	gkeCache := gke.NewGkeCache(gceCache, nodetemplate.NewCache(1000))

	return &TestInfrastructure{
		Fakes:                 fakes,
		Snapshotter:           snapshotter,
		MachineConfigProvider: mcp,
		GkeCache:              gkeCache,
		GceCache:              gceCache,
	}
}

// FakeSet encapsulates all the fake clients and providers needed for
// interaction during an in-memory integration test.
type FakeSet struct {
	// KubeClient is the underlying Kubernetes fake clientset.
	KubeClient *fake.Clientset
	// K8s provides helper methods for tests.
	K8s *fake_k8s.Kubernetes
	// InformerFactory is the shared informer factory.
	InformerFactory informers.SharedInformerFactory

	UpdateInfosClient        *updateinfosclient.Clientset
	GceService               *fakegce.GceClient
	GkeService               *gkeclientfake.Client
	fwHandle                 *framework.Handle
	FlexAdvisorClient        fakeflexadvisor.FakeFlexAdvisorClient
	EventLogger              *visibilityfake.EventLogger
	CccClient                *cccfake.Clientset
	PRClientset              *provreqtest.FakeClientset
	ProvReqClient            *provreqclient.ProvisioningRequestClient
	ResizeRequestClient      *resizerequest.ResizeRequestClient
	MccClient                *mccfake.Clientset
	RecommendLocationsClient *fakegce.RecommendLocationsClient
	ResizableVmClient        *resizablevmsfake.Client
	NodeSizeRecommender      *nodesizerecommenderfake.Recommender
	BalloonPodReactor        *reactors.BalloonPodReactor
	TagClient                *rmfake.Client
	CapacityBufferIndexer    cache.Indexer
	CapacityBufferClient     *cbclient.CapacityBufferClient
}

// NewFakeSet initializes a coordinated set of fakes.
func NewFakeSet(ctx context.Context, t testing.TB) *FakeSet {
	kubeClient := fake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
	)
	balloonReactor := reactors.InstallBalloonPodReactor(kubeClient)
	informerFactory := informers.NewSharedInformerFactory(kubeClient, 0)
	k8s := fake_k8s.NewKubernetes(kubeClient, informerFactory)
	gceService := fakegce.NewGceClient(t, k8s).WithDefaultNetwork(defaultProject)
	rrClient := resizerequest.NewResizeRequestClient(gceService)
	mccClient := setupFakeMachineConfigClient()
	eventLogger := visibilityfake.NewEventLogger()
	rlClient := fakegce.NewRecommendLocationsClient()
	rvClient := resizablevmsfake.NewClient(resizablevmsfake.WithMachineTypeResolver(func(instance gce.GceRef) string {
		nodeList := k8s.Nodes()
		if nodeList == nil {
			return ""
		}
		providerID := instance.ToProviderId()
		for i := range nodeList.Items {
			n := &nodeList.Items[i]
			if n.Spec.ProviderID == providerID || n.Name == instance.Name {
				return n.Labels[corev1.LabelInstanceTypeStable]
			}
		}
		return ""
	}))
	cbIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	cbLister := cbv1beta1listers.NewCapacityBufferLister(cbIndexer)
	cbClient, err := cbclient.NewCapacityBufferClient(nil, kubeClient, cbLister, nil, nil, nil, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	return &FakeSet{
		KubeClient:               kubeClient,
		K8s:                      k8s,
		InformerFactory:          informerFactory,
		UpdateInfosClient:        updateinfosclient.NewSimpleClientset(),
		GceService:               gceService,
		GkeService:               gkeclientfake.NewClient(gceService, k8s),
		EventLogger:              eventLogger,
		CccClient:                cccfake.NewSimpleClientset(),
		PRClientset:              provreqtest.NewFakeClientset(),
		ResizeRequestClient:      rrClient,
		MccClient:                mccClient,
		RecommendLocationsClient: rlClient,
		ResizableVmClient:        rvClient,
		NodeSizeRecommender:      nodesizerecommenderfake.NewRecommender(nil),
		BalloonPodReactor:        balloonReactor,
		TagClient:                rmfake.NewClient(),
		CapacityBufferIndexer:    cbIndexer,
		CapacityBufferClient:     cbClient,
	}
}

// DefaultAutoscalingBuilder returns a production builder pre-configured with
// standard fakes and defaults for integration testing and an error if any.
func DefaultAutoscalingBuilder(
	ctx context.Context,
	t testing.TB,
	config *TestConfig,
	infra *TestInfrastructure,
) (*autoscaler.Builder, error) {

	fakeOptions := config.ResolveOptions()

	// Sync the InterPodAffinityHostnameFastPath feature gate
	if err := utilfeature.DefaultMutableFeatureGate.Set(fmt.Sprintf("%s=%t", features.InterPodAffinityHostnameFastPath, fakeOptions.InterPodAffinityHostnameFastPath)); err != nil {
		t.Fatalf("Couldn't set the InterPodAffinityHostnameFastPath feature gate: %v", err)
	}
	infra.Fakes.fwHandle = newSimulatorHandle(ctx, t, infra.Fakes.InformerFactory)

	cluster := config.ResolveCluster()

	fakeCAVersion, err := version.FromString(config.CaVersion)
	if err != nil {
		t.Fatalf("Failed to parse CA version: %v", err)
	}
	fakeExperimentsManager := experiments.NewManager(fakeCAVersion, config.ResolveExperimentEvaluator())
	tracker := optstracking.NewOptionsTracker(fakeOptions, fakeExperimentsManager)
	infra.Fakes.RecommendLocationsClient.WithExperimentsManager(fakeExperimentsManager)
	infra.Fakes.FlexAdvisorClient.WithExperimentsManager(fakeExperimentsManager)

	fakeToken := &oauth2.Token{AccessToken: "fake-test-token"}
	fakeTokenSource := oauth2.StaticTokenSource(fakeToken)

	kubeConfig := &rest.Config{}
	fakeKubeClient := infra.Fakes.KubeClient
	reactors.SimulateInitialListStreamForWatchCalls(&fakeKubeClient.Fake, fakeKubeClient.Tracker(), "deviceclasses", &resourceapi.DeviceClass{})
	fakeInformerFactory := autoscaler.NewSharedInformerFactory(tracker.Options(), fakeKubeClient, 0)

	mccClient := infra.Fakes.MccClient
	machineConfigProvider := autoscaler.CreateMachineConfigProvider(ctx, fakeOptions, mccClient, fakeExperimentsManager)
	infra.MachineConfigProvider = machineConfigProvider

	var provConfigInformer autoscaler.ProviderConfigManager
	if fakeOptions.MultitenancyEnabled {
		provConfigInformer = &fakeProviderConfigManager{providerConfigs: config.ProviderConfigs}
	}
	httpClient := autoscaler.MustCreateHttpClient(fakeTokenSource)

	fakeGceClient := infra.Fakes.GceService.
		WithMachineConfigProvider(machineConfigProvider).
		WithZones(config.RegionToZones, config.RegionToAiZones).
		WithDefaultDiskTypes().
		WithDefaultAccelerators().
		WithDefaultMachineTypes().
		WithDefaultNetwork(config.ProjectID).
		WithTemplates(config.InstanceTemplates...).
		WithReservations(config.Reservations)
	if len(config.AcceleratorTypes) > 0 {
		fakeGceClient = fakeGceClient.WithAcceleratorTypes(&compute.AcceleratorTypeList{
			Items: config.AcceleratorTypes,
		})
	}

	fakeGkeService, err := infra.Fakes.GkeService.
		WithProject(config.ProjectID).
		WithLocation(config.Location).
		WithCluster(&cluster)
	if err != nil {
		return nil, err
	}
	for _, dc := range config.DeviceClasses {
		_, err = infra.Fakes.KubeClient.ResourceV1().DeviceClasses().Create(
			context.Background(),
			&resourceapi.DeviceClass{ObjectMeta: metav1.ObjectMeta{Name: dc}},
			metav1.CreateOptions{},
		)
		if err != nil {
			return nil, fmt.Errorf("creating device class %q: %w", dc, err)
		}
	}

	selfService := selfservice.NewRegistry(fakeExperimentsManager)
	gkeClient := autoscaler.MustCreateGKEClient(fakeGkeService, nil, config.ProjectID, config.Location, fakeOptions, provConfigInformer, machineConfigProvider, fakeExperimentsManager, selfService)

	// Use the shared fake so that tests can create UpdateInfo objects.
	fakeUpdateInfosClient := infra.Fakes.UpdateInfosClient
	reactors.SimulateInitialListStreamForWatchCalls(&fakeUpdateInfosClient.Fake, fakeUpdateInfosClient.Tracker(), "*", &updateinfov1alpha1.UpdateInfo{})
	updateInfosInformerFactory := updateinfosinformers.NewSharedInformerFactory(fakeUpdateInfosClient, 0)
	updateInfoLister := updateInfosInformerFactory.Nodemanagement().V1alpha1().UpdateInfos().Lister()

	cccClient := infra.Fakes.CccClient
	reactors.SimulateInitialListStreamForWatchCalls(&cccClient.Fake, cccClient.Tracker(), "*", &cccv1.ComputeClass{})
	for _, cc := range config.CccCrds {
		if _, err := cccClient.CloudV1().ComputeClasses().Create(ctx, cc, metav1.CreateOptions{}); err != nil {
			panic(fmt.Sprintf("failed to create compute class: %v", err))
		}
	}

	fakeNpcCrdClient := npc_client.NewClientFromClientsets(cccClient)

	npcLister := autoscaler.MustCreateNpcCrdLister(ctx, tracker, fakeNpcCrdClient)

	gkeCache := infra.GkeCache
	gceCache := infra.GceCache

	var networkMatcher networking.Matcher
	if len(config.GkeNetworkParamSets) > 0 {
		networkMatcher = networking.GetMatcher(&mockNetworkParamSetLister{paramSets: config.GkeNetworkParamSets})
	}

	var resizableVmClientToUse resizablevms.Client
	if infra.Fakes.ResizableVmClient != nil {
		resizableVmClientToUse = infra.Fakes.ResizableVmClient
	} else {
		resizableVmClientToUse = resizablevms.NewNoOpClient()
	}

	var gceClientToUse gceclient.AutoscalingInternalGceClient = fakeGceClient
	if config.GceClient != nil {
		gceClientToUse = config.GceClient
	}

	if infra.Fakes.NodeSizeRecommender == nil {
		infra.Fakes.NodeSizeRecommender = nodesizerecommenderfake.NewRecommender(machineConfigProvider)
	} else {
		infra.Fakes.NodeSizeRecommender.WithMachineConfigProvider(machineConfigProvider)
	}

	var tagClientToUse resourcemanager.TagClient
	if config.tagClientSet || config.TagClient != nil {
		tagClientToUse = config.TagClient
	} else if infra.Fakes.TagClient != nil {
		tagClientToUse = infra.Fakes.TagClient
	}

	b := autoscaler.NewBuilder(tracker).
		WithSelfService(selfService).
		WithCAVersion(fakeCAVersion).
		WithKubeConfig(kubeConfig).
		WithKubeJSON(kubeConfig).
		WithKubeClient(fakeKubeClient).
		WithControllerRuntimeClient(integration_ccc.NewFakeStatusClient(cccClient)).
		WithInformerFactory(fakeInformerFactory).
		WithNodeTemplateCache(nodetemplate.NewCache(1000)).
		WithGCECache(gceCache).
		WithGKECache(gkeCache).
		WithUpdateInfoLister(updateInfoLister, updateInfosInformerFactory).
		WithNpcCrdClient(fakeNpcCrdClient).
		WithNpcCrdLister(npcLister).
		WithProjectID(config.ProjectID).
		WithLocation(config.Location).
		WithTokenSource(fakeTokenSource).
		WithHttpClient(httpClient).
		WithGCEClient(gceClientToUse).
		WithGkeClient(gkeClient).
		WithResizableVmClient(resizableVmClientToUse).
		WithConsumableReservationsClient(consumablereservations.NewNoOpClient()).
		WithRecommendLocationsClient(infra.Fakes.RecommendLocationsClient).
		WithAtomicResizeRequestClient(infra.Fakes.ResizeRequestClient).
		WithFlexResizeRequestClient(infra.Fakes.ResizeRequestClient).
		WithFlexAdvisorClient(&infra.Fakes.FlexAdvisorClient).
		WithResourceManagerTagClient(tagClientToUse).
		WithEventLogger(infra.Fakes.EventLogger).
		WithMachineConfigProvider(machineConfigProvider).
		WithProviderConfigInformer(provConfigInformer).
		WithNodeSizeRecommenderFactory(infra.Fakes.NodeSizeRecommender.Factory()).
		WithCapacityBufferClient(infra.Fakes.CapacityBufferClient).
		// TODO(b/457181524): Refactor NodeSnowflakeWatcher to accept an injectable HTTP client.
		// Currently, it creates a real REST client, preventing the use of fake clients in tests.
		WithSnowflakeWatcher(nodesnowflake.NewNoOpWatcher()).
		WithNodeQuotaWatcher(nodequota.NewNoOpWatcher()).
		// TODO(b/457174984): Update PodObserver usage once StartPodObserver accepts cache.ListerWatcher.
		// This requires an OSS Kubernetes change. The current signature makes it hard to substitute with a fake informer/lister.
		WithPodObserver(&loop.UnschedulablePodObserver{}).
		WithNetworkMatcher(networkMatcher)

	if fakeOptions.ProvisioningRequestEnabled {
		// TODO(b/456722077): follow dependency injection deprecating NewFakeProvisioningRequestClient usage.
		fakePR := provreqclient.ProvisioningRequestWrapperForTesting("my-namespace", "my-pr-name")
		prs := append([]*provreqwrapper.ProvisioningRequest{fakePR}, config.ProvisioningRequests...)
		fakePrClient := provreqtest.NewFakeClientForTB(ctx, t, infra.Fakes.PRClientset, fakeKubeClient, prs...)
		reactors.SimulateInitialListStreamForWatchCalls(&infra.Fakes.PRClientset.Fake, infra.Fakes.PRClientset.Tracker(), "*", &prv1.ProvisioningRequest{})
		infra.Fakes.ProvReqClient = fakePrClient
		fakePrInjector := provreq.NewFakePodsInjector(fakePrClient, fakeclock.NewFakePassiveClock(time.Now()))
		fakePrCache := autoscaler.MustCreatePRCache(fakePrClient)
		bulkMigClient, err := bulkmig.NewBulkMigClientBeta(httpClient, config.ProjectID, fakeOptions.UserAgent, fakeOptions.GceEndpoint, fakeGceClient, gceCache)
		if err != nil {
			t.Fatalf("failed to create bulkMigClient: %v", err)
		}
		prManager, err := prmanager.NewProvisioningRequestManager(
			fakePrClient,
			infra.Fakes.ResizeRequestClient,
			bulkMigClient,
			config.ProjectID,
			fakePrCache,
			fakeExperimentsManager,
		)
		if err != nil {
			t.Fatalf("failed to create ProvisioningRequestManager: %v", err)
		}
		b.
			WithProvReqClient(fakePrClient).
			WithProvReqInjector(fakePrInjector).
			WithProvReqCache(fakePrCache).
			WithProvReqManager(prManager)
	}

	return b, nil
}

// SetupAutoscaler constructs a fully functional StaticAutoscaler using the provided configuration, returning the autoscaler instance and an error if any.
func SetupAutoscaler(ctx context.Context, t testing.TB, config *TestConfig, infra *TestInfrastructure) (*core.StaticAutoscaler, error) {

	builder, err := DefaultAutoscalingBuilder(ctx, t, config, infra)
	if err != nil {
		return nil, err
	}

	a, _, err := builder.Build(
		ctx,
		infra.Snapshotter,
		osconfig.OsReservedContent,
	)
	if err != nil {
		return nil, err
	}

	return a, nil
}

// MustSetupAutoscaler constructs a fully functional StaticAutoscaler, failing the test if an error occurs.
func MustSetupAutoscaler(ctx context.Context, t testing.TB, config *TestConfig, infra *TestInfrastructure) *core.StaticAutoscaler {
	t.Helper()
	a, err := SetupAutoscaler(ctx, t, config, infra)
	if err != nil {
		t.Fatalf("Failed to setup autoscaler: %v", err)
	}
	return a
}

// GetTestCluster retrieves the cluster object from the test environment.
func GetTestCluster(t *testing.T, infra *TestInfrastructure, config *TestConfig) *gke_api_beta.Cluster {
	t.Helper()
	clusterPath := fmt.Sprintf("projects/%s/locations/%s/clusters/%s", config.ProjectID, config.Location, config.Cluster.Name)
	cluster, err := infra.Fakes.GkeService.GetCluster(clusterPath)
	assert.NoError(t, err)
	return cluster
}

// UpdateComputeClass stores updated in the fake API server the way the API
// server applies a user's update of the spec: it keeps the stored status and
// bumps the generation and the resource version, which the fake does not track
// but the autoscaler relies on.
func UpdateComputeClass(ctx context.Context, t testing.TB, infra *TestInfrastructure, updated *cccv1.ComputeClass) {
	t.Helper()
	client := infra.Fakes.CccClient.CloudV1().ComputeClasses()
	existing, err := client.Get(ctx, updated.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get(%q) failed: %v", updated.Name, err)
	}
	updated = updated.DeepCopy()
	updated.Status = existing.Status
	updated.Generation = existing.Generation + 1
	updated.ResourceVersion = fmt.Sprintf("%d", updated.Generation+1)
	if _, err := client.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Update(%q) failed: %v", updated.Name, err)
	}
}

// newSimulatorHandle creates a framework handle for testing.
func newSimulatorHandle(ctx context.Context, t testing.TB, informerFactory informers.SharedInformerFactory) *framework.Handle {
	t.Helper()
	defaultConfig, err := schedulerconfiglatest.Default()
	if err != nil {
		t.Fatalf("Failed to get default scheduler config: %v", err)
	}
	fwHandle, err := framework.NewHandle(ctx, informerFactory, defaultConfig, true, true)
	if err != nil {
		t.Fatalf("Failed to create framework handle: %v", err)
	}
	return fwHandle
}

func setupFakeMachineConfigClient() *mccfake.Clientset {
	mccClient := mccfake.NewSimpleClientset()
	reactors.SimulateInitialListStreamForWatchCalls(&mccClient.Fake, mccClient.Tracker(), "*", &mcv1.MachineConfig{})
	return mccClient
}

type mockNetworkParamSetLister struct {
	paramSets []*netapi.GKENetworkParamSet
	netlister.GKENetworkParamSetListerExpansion
}

func (m *mockNetworkParamSetLister) List(_ labels.Selector) ([]*netapi.GKENetworkParamSet, error) {
	return m.paramSets, nil
}

func (m *mockNetworkParamSetLister) Get(_ string) (*netapi.GKENetworkParamSet, error) {
	return nil, nil
}

// TODO(go/big-unit-tests): Replace fakeProviderConfigManager with
// k8s.io/client-go/dynamic/fake passed into multitenancy.NewProviderConfigInformer
// once dynamic/fake is added to go.mod.
type fakeProviderConfigManager struct {
	providerConfigs []*multitenancy.ProviderConfig
}

func (f *fakeProviderConfigManager) RegisterEventHandlers(_ string, onAdd func(*multitenancy.ProviderConfig) error, _ func(*multitenancy.ProviderConfig) error) error {
	for _, pc := range f.providerConfigs {
		if err := onAdd(pc); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeProviderConfigManager) Run(context.Context) {}
