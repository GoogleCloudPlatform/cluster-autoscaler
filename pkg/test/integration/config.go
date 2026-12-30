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
	"fmt"
	"maps"
	"math"
	"time"

	netapi "github.com/GoogleCloudPlatform/gke-networking-api/apis/network/v1"
	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	"google.golang.org/api/compute/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/resourcemanager"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/tpu"
	config "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments/fake"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
	ossconfig "sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
)

const (
	defaultCluster  = "test-cluster"
	defaultProject  = "test-project"
	defaultLocation = "us-central1"

	// DefaultMaxCoresResourceLimit is 64k CPU cores
	DefaultMaxCoresResourceLimit = 64_000
	// DefaultMaxMemoryResourceLimit is 256k GiB memory
	DefaultMaxMemoryResourceLimit = 256_000
)

var DefaultZones = []string{"us-central1-a", "us-central1-b", "us-central1-c"}

// DefaultInternalOptions provides GKE-specific autoscaler backend defaults.
var DefaultInternalOptions = config.InternalOptions{
	Location:                    defaultLocation,
	ClusterHash:                 "12345678",
	EkAutoprovisioning:          "EK_AUTOPROVISIONING_UNSPECIFIED",
	EkvmsMinVmSize:              apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("250m"), apiv1.ResourceMemory: resource.MustParse("2Gi")},
	EkvmsIncrementStep:          apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("50m"), apiv1.ResourceMemory: resource.MustParse("1Mi")},
	TpuAutoprovisioningEnabled:  true,
	NapDefaultMachineTypeFamily: "e2",
	DefragCandidateLimit:        10,
	DefragCandidateNodeLimit:    1,
	DefragMaxDelay:              5 * time.Minute,
	DefragScaleUpTimeout:        10 * time.Minute,
	DefragScaleDownTimeout:      5 * time.Minute,
	MaxLoopsBeforeAdmission:     5,
}

// DefaultAutoscalingOptions provides the baseline configuration for all tests.
var DefaultAutoscalingOptions = ossconfig.AutoscalingOptions{
	NodeGroupDefaults: ossconfig.NodeGroupAutoscalingOptions{
		ScaleDownUnneededTime:         time.Second,
		ScaleDownUnreadyTime:          time.Minute,
		ScaleDownUtilizationThreshold: 0.5,
		MaxNodeProvisionTime:          10 * time.Second,
		MaxNodeStartupTime:            15 * time.Minute,
	},
	EstimatorName:              estimator.BinpackingEstimatorName,
	EnforceNodeGroupMinSize:    true,
	ScaleDownSimulationTimeout: 24 * time.Hour,
	ScaleDownDelayAfterAdd:     0,
	ScaleDownDelayAfterDelete:  0,
	ScaleDownDelayAfterFailure: 0,
	ScaleDownDelayTypeLocal:    true,
	MaxScaleDownParallelism:    10,
	MaxConcurrentNodesTainting: 5,
	MaxNodesTotal:              100,
	MaxCoresTotal:              1000,
	MaxMemoryTotal:             1000 * 1024 * 1024 * 1024, // 1 TB
	// TODO(b/516735931): Add priority expander to the list to match CA manifest.
	ExpanderNames:        "edp-filter,snowflake,mppn-filter,fleet-efficiency,gke-price",
	ScaleUpFromZero:      true,
	FrequentLoopsEnabled: true,
	ClusterName:          defaultCluster,
	MaxBinpackingTime:    10 * time.Second,
	OkTotalUnreadyCount:  10,
	PredicateParallelism: 1,
	GCEOptions: ossconfig.GCEOptions{
		LocalSSDDiskSizeProvider: localssdsize.NewDynamicLocalSSDDiskSizeProvider(machinetypes.LocalSSDDiskSizes),
	},
	ProvisioningRequestEnabled: true,
	ScaleDownEnabled:           true,
	PendingPodsBatchingTimeout: 4 * time.Minute,
}

// DefaultCluster provides a standard skeleton GKE regional cluster.
var DefaultCluster = gke_api_beta.Cluster{
	Name:                 defaultCluster,
	CreateTime:           time.Now().Format(time.RFC3339),
	CurrentMasterVersion: "1.35.1-gke.1510000",
	Autoscaling: &gke_api_beta.ClusterAutoscaling{
		ResourceLimits: []*gke_api_beta.ResourceLimit{
			{ResourceType: "cpu", Maximum: DefaultMaxCoresResourceLimit},
			{ResourceType: "memory", Maximum: DefaultMaxMemoryResourceLimit},
		},
	},
	Status:    "RUNNING",
	Location:  defaultLocation,
	Locations: DefaultZones,
	NodePools: []*gke_api_beta.NodePool{},
}

var DefaultDeviceClasses = []string{"gpu.nvidia.com", "tpu.google.com", "dra.net"}

// TestConfig is the "blueprint" for a test. It defines the entire
// initial state of the world before the test runs.
type TestConfig struct {
	// BaseOptions can be set to DefaultAutoscalingOptions + DefaultInternalOptions or a custom base.
	BaseOptions *config.AutoscalingOptions
	// OptionsOverrides allows adding options overrides.
	OptionsOverrides []Option[*config.AutoscalingOptions]

	CaVersion string
	ProjectID string
	Location  string

	Cluster          *gke_api_beta.Cluster
	ClusterOverrides []Option[*gke_api_beta.Cluster]

	ExternalHardwareSoT bool

	RegionToZones   map[string][]string
	RegionToAiZones map[string][]string
	// Reservations are stored per project ID
	Reservations      map[string][]*compute.Reservation
	InstanceTemplates []*compute.InstanceTemplate
	// AcceleratorTypes overrides the default accelerator types on the fake GCE client when non-empty.
	AcceleratorTypes []*compute.AcceleratorType
	// CccCrds are populated into the ComputeClass fake clientset during test initialization.
	CccCrds []*cccv1.ComputeClass
	// Names of the Device Classes that will be deployed in the cluster.
	DeviceClasses []string
	// ExperimentEvaluator allows overriding the default experiment evaluator.
	// When non-nil, it takes precedence over WithExperiments/WithoutExperiments/WithExperimentOverrides.
	ExperimentEvaluator experiments.Evaluator
	boolExperiments     map[string]bool
	stringExperiments   map[string]string
	// ProvisioningRequests to inject into the fake client.
	ProvisioningRequests []*provreqwrapper.ProvisioningRequest
	// GkeNetworkParamSets are populated into the networking matcher during test initialization.
	GkeNetworkParamSets []*netapi.GKENetworkParamSet
	// ProviderConfigs are populated into the multitenancy ProviderConfig observer during test initialization.
	ProviderConfigs []*multitenancy.ProviderConfig
	// GceClient allows overriding the default fake GCE client.
	GceClient gceclient.AutoscalingInternalGceClient
	// TagClient overrides FakeSet.TagClient when set (including nil via WithTagClient(nil)).
	TagClient    resourcemanager.TagClient
	tagClientSet bool
}

// deepCopyClusterAutoscaling returns an independent deep copy of a
// ClusterAutoscaling value. This prevents cross-test contamination when
// overrides (e.g. WithAutoprovisioningLocations) mutate pointer fields
// that would otherwise be shared with the global DefaultCluster.
func deepCopyClusterAutoscaling(src *gke_api_beta.ClusterAutoscaling) *gke_api_beta.ClusterAutoscaling {
	if src == nil {
		return nil
	}
	dst := *src
	dst.ResourceLimits = make([]*gke_api_beta.ResourceLimit, len(src.ResourceLimits))
	for i, rl := range src.ResourceLimits {
		rlCopy := *rl
		dst.ResourceLimits[i] = &rlCopy
	}
	dst.AutoprovisioningLocations = append([]string(nil), src.AutoprovisioningLocations...)
	if src.AutoprovisioningNodePoolDefaults != nil {
		npDefaultsCopy := *src.AutoprovisioningNodePoolDefaults
		dst.AutoprovisioningNodePoolDefaults = &npDefaultsCopy
	}
	if src.DefaultComputeClassConfig != nil {
		cccCopy := *src.DefaultComputeClassConfig
		dst.DefaultComputeClassConfig = &cccCopy
	}
	return &dst
}

func deepCopyNetworkConfig(src *gke_api_beta.NetworkConfig) *gke_api_beta.NetworkConfig {
	if src == nil {
		return nil
	}
	dst := *src
	dst.ForceSendFields = append([]string(nil), src.ForceSendFields...)
	dst.NullFields = append([]string(nil), src.NullFields...)
	if src.DataplaneV2Config != nil {
		dpv2 := *src.DataplaneV2Config
		dpv2.ForceSendFields = append([]string(nil), src.DataplaneV2Config.ForceSendFields...)
		dpv2.NullFields = append([]string(nil), src.DataplaneV2Config.NullFields...)
		dst.DataplaneV2Config = &dpv2
	}
	if src.DefaultSnatStatus != nil {
		snat := *src.DefaultSnatStatus
		snat.ForceSendFields = append([]string(nil), src.DefaultSnatStatus.ForceSendFields...)
		snat.NullFields = append([]string(nil), src.DefaultSnatStatus.NullFields...)
		dst.DefaultSnatStatus = &snat
	}
	if src.DnsConfig != nil {
		dns := *src.DnsConfig
		dns.ForceSendFields = append([]string(nil), src.DnsConfig.ForceSendFields...)
		dns.NullFields = append([]string(nil), src.DnsConfig.NullFields...)
		dst.DnsConfig = &dns
	}
	if src.GatewayApiConfig != nil {
		gw := *src.GatewayApiConfig
		gw.ForceSendFields = append([]string(nil), src.GatewayApiConfig.ForceSendFields...)
		gw.NullFields = append([]string(nil), src.GatewayApiConfig.NullFields...)
		dst.GatewayApiConfig = &gw
	}
	if src.NetworkPerformanceConfig != nil {
		perf := *src.NetworkPerformanceConfig
		perf.ForceSendFields = append([]string(nil), src.NetworkPerformanceConfig.ForceSendFields...)
		perf.NullFields = append([]string(nil), src.NetworkPerformanceConfig.NullFields...)
		dst.NetworkPerformanceConfig = &perf
	}
	if src.ServiceExternalIpsConfig != nil {
		ext := *src.ServiceExternalIpsConfig
		ext.ForceSendFields = append([]string(nil), src.ServiceExternalIpsConfig.ForceSendFields...)
		ext.NullFields = append([]string(nil), src.ServiceExternalIpsConfig.NullFields...)
		dst.ServiceExternalIpsConfig = &ext
	}
	return &dst
}

// NewTestConfig creates a test config pre-populated with Default settings.
func NewTestConfig() *TestConfig {
	defaultOpts := config.AutoscalingOptions{
		InternalOptions:    DefaultInternalOptions,
		AutoscalingOptions: DefaultAutoscalingOptions,
	}
	defaultCluster := DefaultCluster
	defaultCluster.NodePools = make([]*gke_api_beta.NodePool, 0)
	defaultCluster.Locations = make([]string, len(DefaultCluster.Locations))
	copy(defaultCluster.Locations, DefaultCluster.Locations)
	defaultCluster.Autoscaling = deepCopyClusterAutoscaling(DefaultCluster.Autoscaling)
	defaultCluster.NetworkConfig = deepCopyNetworkConfig(DefaultCluster.NetworkConfig)

	return &TestConfig{
		BaseOptions:       &defaultOpts,
		OptionsOverrides:  []Option[*config.AutoscalingOptions]{},
		CaVersion:         "35.140.0",
		Cluster:           &defaultCluster,
		ClusterOverrides:  []Option[*gke_api_beta.Cluster]{},
		ProjectID:         defaultProject,
		Location:          defaultLocation,
		RegionToZones:     map[string][]string{defaultLocation: DefaultZones},
		Reservations:      make(map[string][]*compute.Reservation),
		InstanceTemplates: make([]*compute.InstanceTemplate, 0),
		CccCrds:           make([]*cccv1.ComputeClass, 0),
		DeviceClasses:     DefaultDeviceClasses,
		boolExperiments:   make(map[string]bool),
		stringExperiments: make(map[string]string),
	}
}

// DefaultNodePool provides a standard skeleton GKE node pool with options.
// The default machine type is n1-standard-2.
func DefaultNodePool(opts ...Option[*gke_api_beta.NodePool]) *gke_api_beta.NodePool {
	np := &gke_api_beta.NodePool{
		Name: "default-pool",
		Config: &gke_api_beta.NodeConfig{
			MachineType: "n1-standard-2",
			ImageType:   "cos_containerd",
		},
		InitialNodeCount: 1,
		Autoscaling: &gke_api_beta.NodePoolAutoscaling{
			Enabled:      true,
			MinNodeCount: 1,
			MaxNodeCount: 1000,
		},
		Locations: DefaultZones,
	}
	return Apply(np, opts...)
}

// --- Fluent Builder Methods on TestConfig ---

// WithCaVersion sets the Cluster Autoscaler version for the test environment.
func (c *TestConfig) WithCaVersion(version string) *TestConfig {
	c.CaVersion = version
	return c
}

// WithProjectID sets the cluster project ID.
func (c *TestConfig) WithProjectID(id string) *TestConfig {
	c.ProjectID = id
	return c
}

// WithLocation sets the cluster location.
func (c *TestConfig) WithLocation(loc string) *TestConfig {
	c.Location = loc
	return c
}

// WithClusterWideLimits sets aggregate global limits for the whole cluster.
func (c *TestConfig) WithClusterWideLimits(maxNodes int, maxCores int64, maxMemory int64) *TestConfig {
	c.WithOverrides(
		WithMaxNodesTotal(maxNodes),
		WithMaxCoresTotal(maxCores),
		WithMaxMemoryTotal(maxMemory),
	)
	return c
}

// WithProvisioningRequests sets the ProvisioningRequests for the test.
func (c *TestConfig) WithProvisioningRequests(prs ...*provreqwrapper.ProvisioningRequest) *TestConfig {
	c.ProvisioningRequests = prs
	return c
}

// WithOverrides allows adding options overrides to the config.
func (c *TestConfig) WithOverrides(overrides ...Option[*config.AutoscalingOptions]) *TestConfig {
	c.OptionsOverrides = append(c.OptionsOverrides, overrides...)
	return c
}

// WithClusterOverrides allows adding cluster configuration overrides.
func (c *TestConfig) WithClusterOverrides(overrides ...Option[*gke_api_beta.Cluster]) *TestConfig {
	c.ClusterOverrides = append(c.ClusterOverrides, overrides...)
	return c
}

// WithExperiments merges enabled experiment flags on top of any existing defaults.
func (c *TestConfig) WithExperiments(flags ...string) *TestConfig {
	for _, f := range flags {
		c.boolExperiments[f] = true
		c.stringExperiments[f] = "0.0.0" // By setting version to 0.0.0, the minimum version check will always pass
	}
	return c
}

// WithoutExperiments disables specific experiment flags (useful with prod presets).
func (c *TestConfig) WithoutExperiments(flags ...string) *TestConfig {
	for _, f := range flags {
		c.boolExperiments[f] = false
		c.stringExperiments[f] = "999.999.999"
	}
	return c
}

// WithNoExperiments clears all configured experiment overrides (reverts to NoopEvaluator).
func (c *TestConfig) WithNoExperiments() *TestConfig {
	clear(c.boolExperiments)
	clear(c.stringExperiments)
	return c
}

// WithExperimentOverrides merges explicit boolean and string values for experiment flags.
func (c *TestConfig) WithExperimentOverrides(boolFlags map[string]bool, stringFlags map[string]string) *TestConfig {
	for k, v := range boolFlags {
		c.boolExperiments[k] = v
	}
	for k, v := range stringFlags {
		c.stringExperiments[k] = v
	}
	return c
}

// ResolveExperimentEvaluator returns an explicitly injected ExperimentEvaluator,
// a fake.Evaluator built from merged experiment maps, or NoopEvaluator if none are set.
func (c *TestConfig) ResolveExperimentEvaluator() experiments.Evaluator {
	if c.ExperimentEvaluator != nil {
		return c.ExperimentEvaluator
	}
	if len(c.boolExperiments) == 0 && len(c.stringExperiments) == 0 {
		return experiments.NewNoopEvaluator()
	}
	return fake.NewEvaluator(maps.Clone(c.boolExperiments), maps.Clone(c.stringExperiments))
}

// WithExternalHardwareSoT configures the test to use the Kubernetes MachineConfig client as source of truth.
func (c *TestConfig) WithExternalHardwareSoT(externalHardwareSoT bool) *TestConfig {
	c.ExternalHardwareSoT = externalHardwareSoT
	return c
}

// WithMachineConfigEnabled enables the MachineConfig feature in the autoscaler options.
func (c *TestConfig) WithMachineConfigEnabled() *TestConfig {
	c.WithOverrides(WithMachineConfigEnabled())
	return c
}

// WithDefaultComputeClassEnabled enables Default Compute Class on the cluster configuration.
func (c *TestConfig) WithDefaultComputeClassEnabled() *TestConfig {
	return c.WithClusterOverrides(WithClusterDefaultComputeClassEnabled())
}

// WithReservations replaces the entire map of reservations.
func (c *TestConfig) WithReservations(reservations map[string][]*compute.Reservation) *TestConfig {
	c.Reservations = reservations
	return c
}

// WithReservationsForDefaultProject replaces the entire map of reservations
// with map of default project to reservations.
func (c *TestConfig) WithReservationsForDefaultProject(reservations []*compute.Reservation) *TestConfig {
	return c.WithReservations(map[string][]*compute.Reservation{
		defaultProject: reservations,
	})
}

// AddReservation adds a single reservation to a specific project.
func (c *TestConfig) AddReservation(projectID string, reservation *compute.Reservation) *TestConfig {
	if c.Reservations == nil {
		c.Reservations = make(map[string][]*compute.Reservation)
	}
	if c.Reservations[projectID] == nil {
		c.Reservations[projectID] = make([]*compute.Reservation, 0)
	}
	c.Reservations[projectID] = append(c.Reservations[projectID], reservation)
	return c
}

// WithInstanceTemplates replaces the entire list of instance templates.
func (c *TestConfig) WithInstanceTemplates(templates ...*compute.InstanceTemplate) *TestConfig {
	c.InstanceTemplates = templates
	return c
}

// WithAcceleratorTypes overrides the default accelerator types on the fake GCE client.
func (c *TestConfig) WithAcceleratorTypes(accelerators ...*compute.AcceleratorType) *TestConfig {
	c.AcceleratorTypes = accelerators
	return c
}

// AddInstanceTemplate appends a single instance template to the list.
func (c *TestConfig) AddInstanceTemplate(template *compute.InstanceTemplate) *TestConfig {
	c.InstanceTemplates = append(c.InstanceTemplates, template)
	return c
}

// AddCccCrd adds a ComputeClass to the list.
func (c *TestConfig) AddCccCrd(crd *cccv1.ComputeClass) *TestConfig {
	c.CccCrds = append(c.CccCrds, crd)
	return c
}

// WithCccCrds replaces the entire list of CccCrds.
func (c *TestConfig) WithCccCrds(crds ...*cccv1.ComputeClass) *TestConfig {
	c.CccCrds = crds
	return c
}

// WithGkeNetworkParamSets sets the GKENetworkParamSets for multi-networking.
func (c *TestConfig) WithGkeNetworkParamSets(paramSets ...*netapi.GKENetworkParamSet) *TestConfig {
	c.GkeNetworkParamSets = paramSets
	return c
}

// WithProviderConfigs sets the ProviderConfigs delivered to multitenancy clients.
func (c *TestConfig) WithProviderConfigs(providerConfigs ...*multitenancy.ProviderConfig) *TestConfig {
	c.ProviderConfigs = providerConfigs
	return c
}

// WithOkTotalUnreadyCount sets the OkTotalUnreadyCount in BaseOptions.
func (c *TestConfig) WithOkTotalUnreadyCount(count int) *TestConfig {
	c.BaseOptions.OkTotalUnreadyCount = count
	return c
}

// WithRegionToZones sets the RegionToZones map.
func (c *TestConfig) WithRegionToZones(regionToZones map[string][]string) *TestConfig {
	c.RegionToZones = regionToZones
	return c
}

// WithRegionToAiZones sets the RegionToAiZones map.
func (c *TestConfig) WithRegionToAiZones(regionToAiZones map[string][]string) *TestConfig {
	c.RegionToAiZones = regionToAiZones
	return c
}

// WithNodePools appends node pools to the cluster.
func (c *TestConfig) WithNodePools(nodePools ...*gke_api_beta.NodePool) *TestConfig {
	if c.Cluster == nil {
		c.Cluster = &gke_api_beta.Cluster{}
	}
	for _, np := range nodePools {
		if np == nil || np.Config == nil || np.Config.MachineType == "" {
			panic("cannot provision NodePool without a configured MachineType")
		}
		c.Cluster.NodePools = append(c.Cluster.NodePools, np)
	}
	return c
}

// ResolveOptions merges the base options with all registered overrides.
func (c *TestConfig) ResolveOptions() config.AutoscalingOptions {
	var opts config.AutoscalingOptions
	if c.BaseOptions != nil {
		opts = *c.BaseOptions
	}

	Apply(&opts, c.OptionsOverrides...)
	return opts
}

// ResolveCluster merges the base cluster with all registered overrides.
func (c *TestConfig) ResolveCluster() gke_api_beta.Cluster {
	var cluster gke_api_beta.Cluster
	if c.Cluster != nil {
		cluster = *c.Cluster
		cluster.NetworkConfig = deepCopyNetworkConfig(c.Cluster.NetworkConfig)
	}
	if c.ProjectID != "" {
		if cluster.NetworkConfig == nil {
			cluster.NetworkConfig = &gke_api_beta.NetworkConfig{}
		}
		if cluster.NetworkConfig.Network == "" {
			cluster.NetworkConfig.Network = fmt.Sprintf("projects/%s/global/networks/default", c.ProjectID)
		}
	}

	Apply(&cluster, c.ClusterOverrides...)
	return cluster
}

// --- Autoscaling Option Overrides ---

// WithMachineConfigEnabled enables the MachineConfig feature in the autoscaler options.
func WithMachineConfigEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MachineConfigEnabled = true
		return o
	}
}

// WithLocation overrides the Location setting in InternalOptions.
func WithLocation(location string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.Location = location
		return o
	}
}

// WithMaxNodesTotal overrides the MaxNodesTotal setting.
func WithMaxNodesTotal(max int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxNodesTotal = max
		return o
	}
}

// WithMaxNodesPerScaleUp overrides the MaxNodesPerScaleUp setting.
func WithMaxNodesPerScaleUp(max int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxNodesPerScaleUp = max
		return o
	}
}

// WithMaxScaleDownParallelism overrides the MaxScaleDownParallelism setting.
func WithMaxScaleDownParallelism(max int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxScaleDownParallelism = max
		return o
	}
}

// WithMaxConcurrentNodesTainting overrides the MaxConcurrentNodesTainting setting.
func WithMaxConcurrentNodesTainting(max int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxConcurrentNodesTainting = max
		return o
	}
}

// WithMaxCoresTotal overrides the MaxCoresTotal setting.
func WithMaxCoresTotal(max int64) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxCoresTotal = max
		return o
	}
}

// WithMaxMemoryTotal overrides the MaxMemoryTotal setting.
func WithMaxMemoryTotal(max int64) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxMemoryTotal = max
		return o
	}
}

// WithFlexAdvisorEnabled enables FlexAdvisor in CA.
func WithFlexAdvisorEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.GCEFlexAdvisorEnabled = true
		return o
	}
}

// WithGeneralPurposeMachineFamilies sets the general purpose machine families option.
func WithGeneralPurposeMachineFamilies(families ...string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.GeneralPurposeMachineFamilies = families
		return o
	}
}

// WithComputeClassMinCapacityEnabled enables ComputeClass minimum capacity support in CA.
func WithComputeClassMinCapacityEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnableComputeClassMinCapacity = true
		return o
	}
}

// WithScaleDownBlockingNodeLabels sets the node label keys that keep a node out of
// scale-down (e.g. the TPU dynamic-slicing Slice label). Passing at least one label
// enables blocking-label-aware scale-down.
func WithScaleDownBlockingNodeLabels(blockingLabels ...string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ScaleDownBlockingNodeLabels = blockingLabels
		return o
	}
}

// WithComputeClassScaleDownStatusEnabled enables reporting the consolidation (scale-down)
// status on the ComputeClass CRD. Only effective together with WithEnhancedCrdStatusReporting.
func WithComputeClassScaleDownStatusEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnableComputeClassScaleDownStatus = true
		return o
	}
}

// WithScaleDownPriorityTaintKey sets the node taint key used for scale-down priority.
func WithScaleDownPriorityTaintKey(taintKey string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ScaleDownPriorityTaintKey = taintKey
		return o
	}
}

// WithComputeClassConfigHashEnabled enables ComputeClass configuration hashing in CA.
func WithComputeClassConfigHashEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnableComputeClassConfigHash = true
		return o
	}
}

// WithEnhancedCrdStatusReportingEnabled enables EnhancedCrdStatusReporting in CA.
func WithEnhancedCrdStatusReportingEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnhancedCrdStatusReporting = true
		return o
	}
}

// WithComputeClassConfigDriftReportingEnabled enables reporting config drift
// migration progress in the ComputeClass status.
func WithComputeClassConfigDriftReportingEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ComputeClassConfigDriftReporting = true
		return o
	}
}

// WithDaemonSetMutationEnabled enables or disables DaemonSet mutation.
func WithDaemonSetMutationEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DaemonSetMutationEnabled = enabled
		return o
	}
}

// WithSpecificTypeReservationMatchEnabled sets SpecificTypeReservationMatchEnabled in InternalOptions.
func WithSpecificTypeReservationMatchEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.SpecificTypeReservationMatchEnabled = enabled
		return o
	}
}

// WithSpecificTypeReservationWithoutMatchEnabled sets SpecificTypeReservationWithoutMatchEnabled in InternalOptions.
func WithSpecificTypeReservationWithoutMatchEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.SpecificTypeReservationWithoutMatchEnabled = enabled
		return o
	}
}

// WithReservationsAnyLocationPolicyOverride sets ReservationsAnyLocationPolicyOverride in InternalOptions.
func WithReservationsAnyLocationPolicyOverride(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ReservationsAnyLocationPolicyOverride = enabled
		return o
	}
}

// WithUnremovableNodeRecheckTimeout overrides how long CA caches a failed drain simulation
// before re-evaluating the node. The default of zero re-evaluates every loop.
func WithUnremovableNodeRecheckTimeout(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.UnremovableNodeRecheckTimeout = d
		return o
	}
}

// WithScaleDownDelayAfterAdd overrides the ScaleDownDelayAfterAdd setting.
func WithScaleDownDelayAfterAdd(delay time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ScaleDownDelayAfterAdd = delay
		return o
	}
}

// WithNodeDeletionBatcherInterval overrides the NodeDeletionBatcherInterval setting.
func WithNodeDeletionBatcherInterval(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NodeDeletionBatcherInterval = d
		return o
	}
}

// WithEnforceNodeGroupMinSize overrides the EnforceNodeGroupMinSize setting.
func WithEnforceNodeGroupMinSize(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnforceNodeGroupMinSize = enabled
		return o
	}
}

// WithScaleDownUnneededTime overrides the ScaleDownUnneededTime in NodeGroupDefaults.
func WithScaleDownUnneededTime(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NodeGroupDefaults.ScaleDownUnneededTime = d
		return o
	}
}

// WithIgnoreDaemonSetsUtilization overrides IgnoreDaemonSetsUtilization in NodeGroupDefaults.
func WithIgnoreDaemonSetsUtilization(ignore bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NodeGroupDefaults.IgnoreDaemonSetsUtilization = ignore
		return o
	}
}

// WithMaxNodeProvisionTime overrides the MaxNodeProvisionTime in NodeGroupDefaults.
func WithMaxNodeProvisionTime(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NodeGroupDefaults.MaxNodeProvisionTime = d
		return o
	}
}

// WithScaleDownUtilizationThreshold overrides the ScaleDownUtilizationThreshold in NodeGroupDefaults.
func WithScaleDownUtilizationThreshold(t float64) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NodeGroupDefaults.ScaleDownUtilizationThreshold = t
		return o
	}
}

// WithScaleDownSimulationTimeout overrides the ScaleDownSimulationTimeout setting.
func WithScaleDownSimulationTimeout(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ScaleDownSimulationTimeout = d
		return o
	}
}

// WithExpanderNames overrides the ExpanderNames setting.
func WithExpanderNames(names string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ExpanderNames = names
		return o
	}
}

// WithClusterName overrides the ClusterName setting.
func WithClusterName(name string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ClusterName = name
		return o
	}
}

// WithMaxBinpackingTime overrides the MaxBinpackingTime setting.
func WithMaxBinpackingTime(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxBinpackingTime = d
		return o
	}
}

// WithBalanceSimilarNodeGroups overrides the BalanceSimilarNodeGroups setting.
func WithBalanceSimilarNodeGroups() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.BalanceSimilarNodeGroups = true
		return o
	}
}

// WithAutoProvisioningEnabled enables Node Auto-Provisioning (NAP) and sets a default machine type family.
func WithAutoProvisioningEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NapMaxNodes = math.MaxInt32
		o.MaxAutoprovisionedNodeGroupCount = 999
		o.NapDefaultMachineTypeFamily = "n1"
		return o
	}
}

// WithNapMaxNodes sets the max size for NAP MIGs
func WithNapMaxNodes(napMaxNodes int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.NapMaxNodes = napMaxNodes
		return o
	}
}

// WithUserAnyZoneSelection sets EnableUserAnyZoneSelection in AutoscalingOptions.
func WithUserAnyZoneSelection(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnableUserAnyZoneSelection = enabled
		return o
	}
}

// WithBootDiskSelectorEnabled enables boot disk selector support in AutoscalingOptions.
func WithBootDiskSelectorEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.BootDiskSelectorEnabled = true
		return o
	}
}

// WithMultiNetworkSupportEnabled enables multi-network support in autoscaling options.
func WithMultiNetworkSupportEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MultiNetworkSupportEnabled = true
		return o
	}
}

// WithMultitenancyEnabled enables multitenancy mode in autoscaling options.
func WithMultitenancyEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MultitenancyEnabled = true
		return o
	}
}

// WithAllowlistedSystemLabels sets allowlisted system labels propagated by NAP.
func WithAllowlistedSystemLabels(labels string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.AllowlistedSystemLabels = labels
		return o
	}
}

// WithInterPodAffinityHostnameFastPath toggles the InterPodAffinityHostnameFastPath feature gate for integration tests.
func WithInterPodAffinityHostnameFastPath(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.InterPodAffinityHostnameFastPath = enabled
		return o
	}
}

// WithPredicateParallelism sets the parallelism for scheduler predicates.
func WithPredicateParallelism(parallelism int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.PredicateParallelism = parallelism
		return o
	}
}

// WithHighThroughputNAPEnabled enables async node groups and sets control plane operation limits.
func WithHighThroughputNAPEnabled(maxParallelOps, maxQueuedOps int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.AsyncNodeGroupsEnabled = true
		o.CpMaxParallelOps = maxParallelOps
		o.CpMaxQueuedOps = maxQueuedOps
		return o
	}
}

// WithGceEndpoint overrides the compute endpoint used by the autoscaler. This is
// the only special ingredient needed to set up the sovereign-endpoint scenario:
// NAP-created MIG URLs (and therefore synthesized "upcoming" node names) embed
// this host.
func WithGceEndpoint(endpoint string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.GceEndpoint = endpoint
		return o
	}
}

// WithDraEnabled enables DRA support.
func WithDraEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DynamicResourceAllocationEnabled = true
		return o
	}
}

// WithEnhancedCrdStatusReporting enables or disables Enhanced CRD Status Reporting.
func WithEnhancedCrdStatusReporting(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EnhancedCrdStatusReporting = enabled
		return o
	}
}

// WithCccNodeAutoprovisioningEnabled enables CCC Node Autoprovisioning.
func WithCccNodeAutoprovisioningEnabled() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.CccNodeAutoprovisioningEnabled = true
		return o
	}
}

// WithDeletedCccNodePoolCleanupEnabled enables or disables cleanup of empty autoprovisioned
// node pools whose ComputeClass was deleted when cluster-level NAP is disabled.
func WithDeletedCccNodePoolCleanupEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DeletedCccNodePoolCleanupEnabled = enabled
		return o
	}
}

// WithAutoscalerVisibility enables or disables CA visibility events.
func WithAutoscalerVisibility(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.UseAutoscalerVisibility = enabled
		return o
	}
}

// WithEmitNoScaleUpCAVizEvents enables or disables emitting NoScaleUp visibility events.
func WithEmitNoScaleUpCAVizEvents(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EmitNoScaleUpCAVizEvents = enabled
		return o
	}
}

// WithEmitNoScaleDownCAVizEvents enables or disables emitting NoScaleDown visibility events.
func WithEmitNoScaleDownCAVizEvents(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EmitNoScaleDownCAVizEvents = enabled
		return o
	}
}

// WithScaleUpSimulationForSkippedNodeGroups enables or disables scale up simulation for skipped node groups.
func WithScaleUpSimulationForSkippedNodeGroups(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ScaleUpSimulationForSkippedNodeGroupsEnabled = enabled
		return o
	}
}

// WithInitialNodeGroupBackoffDuration sets the InitialNodeGroupBackoffDuration setting.
func WithInitialNodeGroupBackoffDuration(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.InitialNodeGroupBackoffDuration = d
		return o
	}
}

// WithEdpAutopilotOptions enables Autopilot with Extended Duration Pods upgrade tainting and disables EK autoprovisioning.
func WithEdpAutopilotOptions() Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.AutopilotEnabled = true
		o.EkAutoprovisioning = "EK_AUTOPROVISIONING_DISABLED"
		o.ExtendedDurationPodsUpgradeNodesTaintPerLoop = 10
		return o
	}
}

// --- Cluster Option Overrides ---

// WithClusterZones sets the cluster's locations.
func WithClusterZones(zones ...string) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.Locations = zones
		return c
	}
}

// WithClusterNetwork sets the cluster's default network and subnetwork.
func WithClusterNetwork(network, subnetwork string) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.Network = network
		c.Subnetwork = subnetwork
		return c
	}
}

// WithAutoprovisioningLocations sets the AutoprovisioningLocations.
func WithAutoprovisioningLocations(locations ...string) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		if c.Autoscaling == nil {
			c.Autoscaling = &gke_api_beta.ClusterAutoscaling{}
		}
		c.Autoscaling.AutoprovisioningLocations = locations
		return c
	}
}

// WithClusterAutoProvisioningEnabled enables Node Auto-Provisioning (NAP) on the internal cluster configuration.
func WithClusterAutoProvisioningEnabled() Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		if c.Autoscaling == nil {
			c.Autoscaling = &gke_api_beta.ClusterAutoscaling{}
		}
		c.Autoscaling.EnableNodeAutoprovisioning = true
		return c
	}
}

// WithClusterDefaultComputeClassEnabled enables Default Compute Class on the internal cluster configuration.
func WithClusterDefaultComputeClassEnabled() Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		if c.Autoscaling == nil {
			c.Autoscaling = &gke_api_beta.ClusterAutoscaling{}
		}
		c.Autoscaling.DefaultComputeClassConfig = &gke_api_beta.DefaultComputeClassConfig{Enabled: true}
		return c
	}
}

// WithClusterResourceLimits sets the ResourceLimits.
func WithClusterResourceLimits(limits []*gke_api_beta.ResourceLimit) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		if c.Autoscaling == nil {
			c.Autoscaling = &gke_api_beta.ClusterAutoscaling{}
		}
		c.Autoscaling.ResourceLimits = limits
		return c
	}
}

// WithCurrentMasterVersion sets the cluster's CurrentMasterVersion.
func WithCurrentMasterVersion(version string) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.CurrentMasterVersion = version
		return c
	}
}

// WithCurrentEmulatedVersion sets the cluster's CurrentEmulatedVersion.
func WithCurrentEmulatedVersion(version string) Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.CurrentEmulatedVersion = version
		return c
	}
}

// WithKubernetesAlphaEnabled marks the cluster as a Kubernetes alpha cluster.
func WithKubernetesAlphaEnabled() Option[*gke_api_beta.Cluster] {
	return func(c *gke_api_beta.Cluster) *gke_api_beta.Cluster {
		c.EnableKubernetesAlpha = true
		return c
	}
}

// --- Node Pool Option Overrides ---

// WithNodePoolName sets the name for the pool.
func WithNodePoolName(name string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.Name = name
		return np
	}
}

// WithNodePoolSize sets the initial and minimum node count for the pool.
// When total limits are already configured (TotalMaxNodeCount > 0), per-zone MinNodeCount is left unset.
func WithNodePoolSize(size int64) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.InitialNodeCount = size
		if np.Autoscaling != nil && np.Autoscaling.TotalMaxNodeCount == 0 {
			np.Autoscaling.MinNodeCount = size
		}
		return np
	}
}

// WithNodePoolMachineType sets the machine type for the pool.
func WithNodePoolMachineType(machineType string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.MachineType = machineType
		return np
	}
}

// WithNodePoolLocations sets the locations (zones) for the pool.
func WithNodePoolLocations(locations ...string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.Locations = locations
		return np
	}
}

// WithNodePoolSpot configures the node pool to use Spot VMs.
func WithNodePoolSpot() Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.Spot = true
		if np.Config.Labels == nil {
			np.Config.Labels = make(map[string]string)
		}
		np.Config.Labels[gkelabels.ProvisioningLabel] = gkelabels.SpotProvisioningValue
		np.Config.Labels[gkelabels.SpotLabel] = gkelabels.PreemptionValue
		return np
	}
}

// WithNodePoolLocationPolicy sets the location policy for the pool.
func WithNodePoolLocationPolicy(policy string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.LocationPolicy = policy
		return np
	}
}

// WithNodePoolTotalLimits sets total min/max node count limits and zeroes per-zone limits.
func WithNodePoolTotalLimits(totalMin, totalMax int64) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.MinNodeCount = 0
		np.Autoscaling.MaxNodeCount = 0
		np.Autoscaling.TotalMinNodeCount = totalMin
		np.Autoscaling.TotalMaxNodeCount = totalMax
		return np
	}
}

// WithNodePoolAutoprovisioned sets whether the node pool is marked as autoprovisioned.
func WithNodePoolAutoprovisioned(enabled bool) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.Autoprovisioned = enabled
		return np
	}
}

// WithNodePoolLabels adds labels to the node pool config.
func WithNodePoolLabels(labels map[string]string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		if np.Config.Labels == nil {
			np.Config.Labels = make(map[string]string)
		}
		for k, v := range labels {
			np.Config.Labels[k] = v
		}
		return np
	}
}

// WithFlexStartNodePool configures the node pool for Flex Start workloads.
func WithFlexStartNodePool(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
	if np.Config == nil {
		np.Config = &gke_api_beta.NodeConfig{}
	}
	np.Config.FlexStart = true
	if np.Config.Labels == nil {
		np.Config.Labels = make(map[string]string)
	}
	np.Config.Labels[gkelabels.FlexStartLabel] = gkelabels.FlexStartValue
	np.Config.Labels[gkelabels.ProvisioningLabel] = gkelabels.FlexStartProvisioningValue

	return np
}

// WithTPUConfig configures the node pool for TPU workloads.
func WithTPUConfig(machineType string, accelerator string, topology string, acceleratorCount string, maxNodeCount int64) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.MachineType = machineType
		if np.Config.Labels == nil {
			np.Config.Labels = make(map[string]string)
		}
		np.Config.Labels[gkelabels.TPULabel] = accelerator
		np.Config.Labels[gkelabels.TPUTopologyLabel] = topology
		np.Config.Labels[gkelabels.AcceleratorCountLabel] = acceleratorCount

		np.Config.Taints = append(np.Config.Taints, &gke_api_beta.NodeTaint{
			Key:    tpu.ResourceGoogleTPU,
			Value:  "present",
			Effect: "NO_SCHEDULE",
		})

		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.MaxNodeCount = maxNodeCount
		return np
	}
}

// WithNodePoolCCCLabel adds the ComputeClass label to the node pool config.
func WithNodePoolCCCLabel(cccName string) Option[*gke_api_beta.NodePool] {
	return WithNodePoolLabels(map[string]string{gkelabels.ComputeClassLabel: cccName})
}

// WithNodePoolTaints adds taints to the node pool config.
func WithNodePoolTaints(taints ...*gke_api_beta.NodeTaint) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.Taints = append(np.Config.Taints, taints...)
		return np
	}
}

// WithNodePoolMax sets the maximum autoscaling node count for the pool.
func WithNodePoolMax(max int64) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling != nil {
			np.Autoscaling.MaxNodeCount = max
		}
		return np
	}
}

// WithNodePoolAutoscalingEnabled configures the autoscaling enabled state for the pool.
func WithNodePoolAutoscalingEnabled(enabled bool) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.Enabled = enabled
		return np
	}
}

// WithNodePoolMin sets the minimum autoscaling node count for the pool.
func WithNodePoolMin(min int64) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.MinNodeCount = min
		return np
	}
}

// WithNodePoolCCCTaint adds the ComputeClass taint to the node pool config.
func WithNodePoolCCCTaint(cccName string) Option[*gke_api_beta.NodePool] {
	return WithNodePoolTaints(&gke_api_beta.NodeTaint{
		Key:    gkelabels.ComputeClassLabel,
		Value:  cccName,
		Effect: "NO_SCHEDULE",
	})
}

// NodePoolBuilder is a wrapper around GKE NodePool.
type NodePoolBuilder struct {
	*gke_api_beta.NodePool
}

// EmptyNodePool creates a NodePoolBuilder with size 0 and min size 0.
func EmptyNodePool(name string) NodePoolBuilder {
	return NodePoolBuilder{
		NodePool: &gke_api_beta.NodePool{
			Name: name,
			Config: &gke_api_beta.NodeConfig{
				MachineType: "n1-standard-2",
				ImageType:   "cos_containerd",
			},
			InitialNodeCount: 0,
			Autoscaling: &gke_api_beta.NodePoolAutoscaling{
				Enabled:      true,
				MinNodeCount: 0,
				MaxNodeCount: 1000,
			},
			Locations: []string{"us-central1-b"},
		},
	}
}

// DefaultNodePoolBuilder creates a NodePoolBuilder with size 1 and min size 1.
func DefaultNodePoolBuilder(name string) NodePoolBuilder {
	return EmptyNodePool(name).WithSize(1)
}

// WithName sets the name of the node pool.
func (b NodePoolBuilder) WithName(name string) NodePoolBuilder {
	b.Name = name
	return b
}

// WithSize sets the initial and minimum size of the node pool.
func (b NodePoolBuilder) WithSize(size int64) NodePoolBuilder {
	b.InitialNodeCount = size
	if b.Autoscaling != nil {
		b.Autoscaling.MinNodeCount = size
	}
	return b
}

// WithMax sets the maximum size of the node pool.
func (b NodePoolBuilder) WithMax(max int64) NodePoolBuilder {
	if b.Autoscaling != nil {
		b.Autoscaling.MaxNodeCount = max
	}
	return b
}

// WithMin sets the minimum size of the node pool.
func (b NodePoolBuilder) WithMin(min int64) NodePoolBuilder {
	if b.Autoscaling != nil {
		b.Autoscaling.MinNodeCount = min
	}
	return b
}

// WithMachineType sets the machine type of the node pool.
func (b NodePoolBuilder) WithMachineType(machineType string) NodePoolBuilder {
	if b.Config == nil {
		b.Config = &gke_api_beta.NodeConfig{}
	}
	b.Config.MachineType = machineType
	return b
}

// WithLocations sets the locations of the node pool.
func (b NodePoolBuilder) WithLocations(locations ...string) NodePoolBuilder {
	b.Locations = locations
	return b
}

// WithLabels adds labels to the node pool config.
func (b NodePoolBuilder) WithLabels(labels map[string]string) NodePoolBuilder {
	if b.Config == nil {
		b.Config = &gke_api_beta.NodeConfig{}
	}
	if b.Config.Labels == nil {
		b.Config.Labels = make(map[string]string)
	}
	for k, v := range labels {
		b.Config.Labels[k] = v
	}
	return b
}

// WithLabel sets a single label on the node pool config.
func (b NodePoolBuilder) WithLabel(k, v string) NodePoolBuilder {
	return b.WithLabels(map[string]string{k: v})
}

// WithCCCLabel adds the ComputeClass label to the node pool config.
func (b NodePoolBuilder) WithCCCLabel(cccName string) NodePoolBuilder {
	return b.WithLabel(gkelabels.ComputeClassLabel, cccName)
}

// WithTaints adds taints to the node pool config.
func (b NodePoolBuilder) WithTaints(taints ...*gke_api_beta.NodeTaint) NodePoolBuilder {
	if b.Config == nil {
		b.Config = &gke_api_beta.NodeConfig{}
	}
	b.Config.Taints = append(b.Config.Taints, taints...)
	return b
}

// WithCCCTaint adds the ComputeClass taint to the node pool config.
func (b NodePoolBuilder) WithCCCTaint(cccName string) NodePoolBuilder {
	return b.WithTaints(&gke_api_beta.NodeTaint{
		Key:    gkelabels.ComputeClassLabel,
		Value:  cccName,
		Effect: "NO_SCHEDULE",
	})
}

// WithSpot configures the node pool to use Spot VMs.
func (b NodePoolBuilder) WithSpot() NodePoolBuilder {
	if b.Config == nil {
		b.Config = &gke_api_beta.NodeConfig{}
	}
	b.Config.Spot = true
	if b.Config.Labels == nil {
		b.Config.Labels = make(map[string]string)
	}
	b.Config.Labels[gkelabels.ProvisioningLabel] = gkelabels.SpotProvisioningValue
	b.Config.Labels[gkelabels.SpotLabel] = gkelabels.PreemptionValue
	return b
}

// WithPreemptible configures the node pool to use legacy preemptible VMs.
func (b NodePoolBuilder) WithPreemptible() NodePoolBuilder {
	if b.Config == nil {
		b.Config = &gke_api_beta.NodeConfig{}
	}
	b.Config.Preemptible = true
	if b.Config.Labels == nil {
		b.Config.Labels = make(map[string]string)
	}
	b.Config.Labels[gkelabels.ProvisioningLabel] = gkelabels.PreemptibleProvisioningValue
	b.Config.Labels[gkelabels.PreemptibleLabel] = gkelabels.PreemptionValue
	return b
}

// WithOptions applies functional options to the node pool builder.
func (b NodePoolBuilder) WithOptions(opts ...Option[*gke_api_beta.NodePool]) NodePoolBuilder {
	Apply(b.NodePool, opts...)
	return b
}

// Build returns the underlying *gke_api_beta.NodePool.
func (b NodePoolBuilder) Build() *gke_api_beta.NodePool {
	return b.NodePool
}

// DefaultProject returns default project for the BUT config.
func DefaultProject() string {
	return defaultProject
}

// WithDefragEnabled enables defrag with specified plugins.
func WithDefragEnabled(plugins string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DefragEnabled = true
		o.DefragPlugins = plugins
		return o
	}
}

// WithDefragScaleDownDelay sets the DefragScaleDownDelay option.
func WithDefragScaleDownDelay(d time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DefragScaleDownDelay = d
		return o
	}
}

// WithDefragCandidateLimit sets the DefragCandidateLimit option.
func WithDefragCandidateLimit(limit int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DefragCandidateLimit = limit
		return o
	}
}

// WithDefragCandidateNodeLimit sets the DefragCandidateNodeLimit option.
func WithDefragCandidateNodeLimit(limit int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.DefragCandidateNodeLimit = limit
		return o
	}
}

// WithMaxGracefulTerminationSec sets how long scale-down waits for pods to terminate.
func WithMaxGracefulTerminationSec(seconds int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxGracefulTerminationSec = seconds
		return o
	}
}

// WithMaxDrainParallelism sets the MaxDrainParallelism option.
func WithMaxDrainParallelism(limit int) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.MaxDrainParallelism = limit
		return o
	}
}

func WithNodePoolInitialNodeCount(count int) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.InitialNodeCount = int64(count)
		return np
	}
}

func WithNodePoolMinNodeCount(count int) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.MinNodeCount = int64(count)
		return np
	}
}

func WithNodePoolMaxNodeCount(count int) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Autoscaling == nil {
			np.Autoscaling = &gke_api_beta.NodePoolAutoscaling{}
		}
		np.Autoscaling.MaxNodeCount = int64(count)
		return np
	}
}

func WithNodePoolLocation(location string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.Locations = append(np.Locations, location)
		return np
	}
}

func WithNodePoolQueuedProvisioning(enabled bool) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		np.QueuedProvisioning = &gke_api_beta.QueuedProvisioning{
			Enabled: enabled,
		}
		return np
	}
}

func WithNodePoolAccelerators(accelerators ...*gke_api_beta.AcceleratorConfig) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.Accelerators = append(np.Config.Accelerators, accelerators...)
		return np
	}
}

// WithReservationAffinity sets the node pool's reservation affinity consume type.
func WithReservationAffinity(consumeReservationType string) Option[*gke_api_beta.NodePool] {
	return func(np *gke_api_beta.NodePool) *gke_api_beta.NodePool {
		if np.Config == nil {
			np.Config = &gke_api_beta.NodeConfig{}
		}
		np.Config.ReservationAffinity = &gke_api_beta.ReservationAffinity{ConsumeReservationType: consumeReservationType}
		return np
	}
}

// WithCompactPlacementEnabled enables or disables compact placement in the
// autoscaler (e.g. required by dynamic slicing for the underlying
// instance-group growth to proceed even when capacity isn't fully available).
func WithCompactPlacementEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.CompactPlacementEnabled = enabled
		return o
	}
}

// WithProvisioningErrorDetailsEnabled enables or disables ProvisioningErrorDetailsEnabled.
func WithProvisioningErrorDetailsEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ProvisioningErrorDetailsEnabled = enabled
		return o
	}
}

// WithReservationSubBlockDeduplicationEnabled enables or disables ReservationSubBlockDeduplicationEnabled.
func WithReservationSubBlockDeduplicationEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ReservationSubBlockDeduplicationEnabled = enabled
		return o
	}
}

// WithGceClient sets a custom AutoscalingInternalGceClient on TestConfig.
func (c *TestConfig) WithGceClient(client gceclient.AutoscalingInternalGceClient) *TestConfig {
	c.GceClient = client
	return c
}

// WithTagClient sets a custom Resource Manager TagClient (or nil to disable tag
// validation) on TestConfig.
func (c *TestConfig) WithTagClient(client resourcemanager.TagClient) *TestConfig {
	c.TagClient = client
	c.tagClientSet = true
	return c
}

// WithCSNEnabled enables or disables Cold Standby Nodes (CSN) in the autoscaler options.
func WithCSNEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.CSNEnabled = enabled
		o.CapacitybufferPodInjectionEnabled = enabled
		if enabled {
			o.CSNCAFlag = config.CSNEnabled
		} else {
			o.CSNCAFlag = config.CSNDisabled
		}
		return o
	}
}

// WithEkvmsEnabled enables or disables EK VMs in the autoscaler options.
func WithEkvmsEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.EkvmsFixerEnabled = enabled
		o.EkOnManagedNodesEnabled = enabled
		if enabled {
			o.EkvmsFixerInterval = 15 * time.Second
			o.EkvmsConcurrentResizeWorkers = 5
			o.EkAutoprovisioning = "EK_AUTOPROVISIONING_ENABLED_COARSE_GRAINED_RESIZE"
		} else {
			o.EkAutoprovisioning = "EK_AUTOPROVISIONING_UNSPECIFIED"
		}
		return o
	}
}

// WithClusterScaleToZeroEnabled enables cluster scale-to-zero with the given delay and kube-system as a system namespace.
func WithClusterScaleToZeroEnabled(delay time.Duration) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ClusterScaleToZeroEnabled = true
		o.ClusterScaleToZeroDelay = delay
		o.SystemNamespaces = []string{"kube-system"}
		return o
	}
}

// WithAutoscalerNames configures the autoscaler names owned by this Cluster
// Autoscaler instance.
func WithAutoscalerNames(names ...string) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.AutoscalerNames = names
		return o
	}
}

// WithProvisioningRequestEnabled enables or disables ProvisioningRequest
// support in CA.
func WithProvisioningRequestEnabled(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.ProvisioningRequestEnabled = enabled
		return o
	}
}

// WithFilterPVStorageClassIndex enables or disables the filtered PV
// "storageclass" informer index in CA.
func WithFilterPVStorageClassIndex(enabled bool) Option[*config.AutoscalingOptions] {
	return func(o *config.AutoscalingOptions) *config.AutoscalingOptions {
		o.FilterPVStorageClassIndex = enabled
		return o
	}
}
