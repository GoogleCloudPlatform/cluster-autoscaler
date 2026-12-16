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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor/api"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/logging"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/provisioningrequests/queuedwrapper"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

const (
	machineErrorCacheTtl = 10 * time.Minute
)

type machineErrorCacheKey struct {
	machineType string
	zone        string
}

type machineErrorCache struct {
	cache          *cache.Expiring
	optionsTracker *optstracking.OptionsTracker
}

func (c *machineErrorCache) Get(key interface{}) (interface{}, bool) {
	if !isFlexAdvisorGeneratorMachineErrorsCacheEnabled(c.optionsTracker.ExperimentsManager()) {
		return nil, false
	}
	return c.cache.Get(key)
}

func (c *machineErrorCache) Set(key interface{}, val interface{}, ttl time.Duration) {
	if !isFlexAdvisorGeneratorMachineErrorsCacheEnabled(c.optionsTracker.ExperimentsManager()) {
		return
	}
	c.cache.Set(key, val, ttl)
}

type instanceConfigCloudProvider interface {
	ccc.DataProvider
	computeclass.PodFamilyProvider
	GetGkeMigs() []*gke.GkeMig
	ExistingMigsInNodePool(nodePoolName string) []*gke.GkeMig
	GetAutoprovisioningDefaultFamily() machinetypes.MachineFamily
	GetMachineType(machineType string, zone string) (gce.MachineType, error)
	GetClusterInfo() (projectId, location, clusterName string)
	IsAutopilotEnabled() bool
}

// instanceConfigGenerator generates all possible instance configurations(InstanceConfig) for a flexibility Scope (a.k.a. CCC)
type instanceConfigGenerator struct {
	cccLister          lister.Lister
	provider           instanceConfigCloudProvider
	optionsTracker     *optstracking.OptionsTracker
	maxInstanceConfigs int
	machineErrorCache  *machineErrorCache
}

type generatorOption func(*instanceConfigGenerator)

// NewInstanceConfigGenerator returns an instance of instanceConfigGenerator
func NewInstanceConfigGenerator(ctx context.Context, cccLister lister.Lister, provider instanceConfigCloudProvider, optionsTracker *optstracking.OptionsTracker, opts ...generatorOption) *instanceConfigGenerator {
	g := &instanceConfigGenerator{
		cccLister:          cccLister,
		provider:           provider,
		optionsTracker:     optionsTracker,
		maxInstanceConfigs: defaultMaxInstanceConfigs,
		machineErrorCache: &machineErrorCache{
			cache:          cache.NewExpiring(),
			optionsTracker: optionsTracker,
		},
	}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

// GeneratorArtifacts wraps generated instance configs and a map indicating capped keys.
type GeneratorArtifacts struct {
	Configs        map[string]*api.InstanceConfig
	CappedKeysMap  map[string]bool
	GeneratedUsing crd.CRD
}

// generateInstanceConfigs returns all possible instance configurations(InstanceConfig) for a flexibility Scope (a.k.a. CCC) wrapped in GeneratorArtifacts, and errors occurred during the generation process.
func (g *instanceConfigGenerator) generateInstanceConfigs(flexibilityScopeKey string) (*GeneratorArtifacts, []error) {

	startTime := time.Now()
	if isFlexAdvisorDebugLogsEnabled(g.optionsTracker.ExperimentsManager()) {
		klog.Infof("FlexAdvisor[async-worker]: starting key generation, flexibilityScopeKey=%v", flexibilityScopeKey)
	}
	crd, err := g.matchingCrd(flexibilityScopeKey)
	if err != nil {
		return nil, []error{err}
	}
	allInstanceConfigs := make(map[string]*api.InstanceConfig)
	var allErrors []error

	for idx, ruleGroup := range crd.GroupedRules() {
		for _, rule := range ruleGroup {
			rank := idx + 1

			instanceConfigsForRule, errorsForRule := g.generateInstanceConfigsForRule(rule, rank)
			allErrors = append(allErrors, errorsForRule...)

			g.validateGeneratedConfigsForRule(flexibilityScopeKey, instanceConfigsForRule, errorsForRule)
			allInstanceConfigs = mergeNewInstanceConfigs(allInstanceConfigs, instanceConfigsForRule)
		}
	}

	metrics.Metrics.UpdateFlexAdvisorGeneratedInstanceConfigCount(flexibilityScopeKey, len(allInstanceConfigs))

	klog.V(4).Infof("FlexAdvisor[async-worker]: generated %d instance configs for flexibility scope: %s, rulesCount=%d, latency=%v", len(allInstanceConfigs), flexibilityScopeKey, len(crd.GroupedRules()), time.Since(startTime))

	allInstanceConfigs, cappedKeysMap := g.capGeneratedInstanceConfigs(allInstanceConfigs, flexibilityScopeKey)

	return &GeneratorArtifacts{
		Configs:        allInstanceConfigs,
		CappedKeysMap:  cappedKeysMap,
		GeneratedUsing: crd,
	}, allErrors
}

// generateInstanceConfigsForRule generates all possible instance configurations (InstanceConfig) for a single rule.
func (g *instanceConfigGenerator) generateInstanceConfigsForRule(rule rules.Rule, rank int) ([]*api.InstanceConfig, []error) {
	if len(rule.NodePoolNames()) > 0 {
		configs, errs := g.instanceConfigsForNodePools(rule, rank)
		configs = g.expandConfigsByMinEstimatedUptime(rule, configs)
		return configs, errs
	}

	configs, err := g.deriveMachineConfigsFromRule(rule, rank)
	if err != nil {
		return nil, []error{fmt.Errorf("error when generating instance configs: %v", err)}
	}
	configs = g.expandConfigsByProvisioningMode(rule, configs)
	configs = g.expandConfigsByMaxRunDuration(rule, configs)
	configs = g.expandConfigsByMinEstimatedUptime(rule, configs)
	return g.assignZonesToConfigs(rule, configs)
}

func (g *instanceConfigGenerator) validateGeneratedConfigsForRule(flexibilityScopeKey string, configs []*api.InstanceConfig, errorsForRule []error) {
	if len(configs) > 0 {
		return
	}

	onlyIgnoredErrors := len(errorsForRule) > 0
	for _, err := range errorsForRule {
		var ignorableErr IgnorableGenerationError
		if !errors.As(err, &ignorableErr) || !ignorableErr.IsIgnoredGenerationError() {
			onlyIgnoredErrors = false
			break
		}
	}

	if !onlyIgnoredErrors {
		klog.Warningf("FlexAdvisor[async-worker]: 0 instance configurations generated for rule under ccc %q", flexibilityScopeKey)
		metrics.Metrics.RegisterFlexAdvisorGenerationError(metrics.ZeroConfigsGeneratedForRule)
	}
}

func (g *instanceConfigGenerator) getMaxInstanceConfigs(flexibilityScopeKey string) int {
	experimentsManager := g.experimentsManager()
	if experimentsManager == nil {
		return g.maxInstanceConfigs
	}
	limit := positiveIntFlagOr(experimentsManager, experiments.FlexAdvisorMaxInstanceConfigsFlag, g.maxInstanceConfigs)
	if g.isPayPerPodPodFamilyScope(flexibilityScopeKey) {
		limit = positiveIntFlagOr(experimentsManager, experiments.FlexAdvisorPayPerPodMaxInstanceConfigsFlag, limit)
	}
	return limit
}

func positiveIntFlagOr(experimentsManager experiments.Manager, flagName string, fallback int) int {
	value := experimentsManager.EvaluateIntFlagOrFailsafe(flagName, fallback)
	if value <= 0 {
		return fallback
	}
	return value
}

// capGeneratedInstanceConfigs returns input array limited to maxInstanceConfigs elements and cappedKeysMap (map indicating for each generated key whether it was capped from final array)
func (g *instanceConfigGenerator) capGeneratedInstanceConfigs(allInstanceConfigs map[string]*api.InstanceConfig, flexibilityScopeKey string) (map[string]*api.InstanceConfig, map[string]bool) {
	var instanceConfigSlice []*api.InstanceConfig
	var cappedKeysMap = make(map[string]bool, len(allInstanceConfigs))
	for _, config := range allInstanceConfigs {
		instanceConfigSlice = append(instanceConfigSlice, config)
	}
	slices.SortFunc(instanceConfigSlice, func(a, b *api.InstanceConfig) int {
		// If rank and subRank are equal, sort by signature as a deterministic tie-breaker.
		return cmp.Or(
			comparePriority(a, b),
			cmp.Compare(a.Signature(), b.Signature()),
		)
	})

	finalInstanceConfigs := make(map[string]*api.InstanceConfig)

	maxConfigs := g.getMaxInstanceConfigs(flexibilityScopeKey)
	n := min(len(instanceConfigSlice), maxConfigs)
	for i := 0; i < n; i += 1 {
		finalInstanceConfigs[instanceConfigSlice[i].Signature()] = instanceConfigSlice[i]
		cappedKeysMap[instanceConfigSlice[i].Signature()] = false
	}
	for i := n; i < len(instanceConfigSlice); i++ {
		cappedKeysMap[instanceConfigSlice[i].Signature()] = true
	}
	if len(allInstanceConfigs) > maxConfigs {
		klog.Infof("FlexAdvisor[async-worker]: capping generated instance configs for %v from %d to %d", flexibilityScopeKey, len(allInstanceConfigs), maxConfigs)
	}
	return finalInstanceConfigs, cappedKeysMap
}

func comparePriority(a, b *api.InstanceConfig) int {
	return cmp.Or(
		cmp.Compare(a.Rank(), b.Rank()),
		cmp.Compare(a.SubRank(), b.SubRank()),
	)
}

// On a signature collision (e.g. when a podFamily rule expanding to subRank = idx
// and an explicit rule at subRank = 0 share the same ruleGroup), the config with the
// lowest (rank, subRank) pair wins and the zones of both are unioned.
func mergeNewInstanceConfigs(allInstanceConfigs map[string]*api.InstanceConfig, newInstanceConfigs []*api.InstanceConfig) map[string]*api.InstanceConfig {
	for _, instanceConfig := range newInstanceConfigs {
		signature := instanceConfig.Signature()
		if existingConfig, found := allInstanceConfigs[signature]; found {
			if comparePriority(instanceConfig, existingConfig) < 0 {
				instanceConfig.MergeZones(existingConfig.Zones())
				allInstanceConfigs[signature] = instanceConfig
			} else {
				existingConfig.MergeZones(instanceConfig.Zones())
			}
			continue
		}
		allInstanceConfigs[signature] = instanceConfig
	}
	return allInstanceConfigs
}

func (g *instanceConfigGenerator) getRuleConstraintsForMachineDerivation(rule rules.Rule) (*machinetypes.Constraints, int64, error) {
	var constraint machinetypes.Constraints
	var requestedTpuCount int64

	constraint = machinetypes.NoConstraints
	constraint.DiskType = rule.BootDiskType()

	if rule.MinCpuPlatformString() != "" && isFlexAdvisorMinCpuPlatformSupportEnabled(g.optionsTracker.ExperimentsManager()) {
		platform, err := rule.MinCpuPlatform()

		if err != nil {
			return nil, 0, fmt.Errorf("could not determine min cpu platform err=%v", err)
		}
		constraint.CpuPlatform = platform
	}

	if rule.MachineType() != "" {
		if _, err := g.provider.MachineConfigProvider().ToMachineType(rule.MachineType()); err != nil {
			return nil, 0, fmt.Errorf("machine type not found for %s", rule.MachineType())
		}
		constraint.ExplicitMachineTypes = []string{rule.MachineType()}
	}

	if rule.GpuRequest().Config.GpuType != "" {
		constraint.GpuType = rule.GpuRequest().Config.GpuType
	}

	if rule.TpuType() != "" {
		if isFlexAdvisorTPUEnabled(g.optionsTracker.ExperimentsManager()) {
			constraint.TpuType = rule.TpuType()
		} else {
			return nil, 0, errors.New("tpu rules are not supported")
		}
	}

	if rule.TpuCount() != 0 {
		if isFlexAdvisorTPUEnabled(g.optionsTracker.ExperimentsManager()) {
			requestedTpuCount = rule.TpuCount()
		} else {
			return nil, 0, errors.New("tpu rules are not supported")
		}
	}

	return &constraint, requestedTpuCount, nil
}

func (g *instanceConfigGenerator) deriveMachineConfigsFromRule(rule rules.Rule, rank int) ([]*api.InstanceConfig, error) {
	var instanceConfigs []*api.InstanceConfig
	constraint, requestedTpuCount, err := g.getRuleConstraintsForMachineDerivation(rule)
	if err != nil {
		return nil, err
	}
	machineFamilies, areFamiliesSequential, err := g.machineFamiliesForRule(rule)
	if err != nil {
		return nil, fmt.Errorf("machine family not found %v", err)
	}
	for idx, machineFamily := range machineFamilies {
		subRank := 0
		if areFamiliesSequential {
			subRank = idx
		}
		for _, machineTypeInfo := range filterByCoresAndMemoryRequirements(machineFamily.AllMachineTypesWithCustom(*constraint), rule) {
			// Note: requestedTpuCount can only be non-zero when the TPU experiment is enabled
			// (otherwise getRuleConstraintsForMachineDerivation would return an error).
			if requestedTpuCount != 0 {
				machineTpuCount, err := g.provider.MachineConfigProvider().GetTpuCountForMachineType(machineTypeInfo.Name)
				if err != nil || machineTpuCount != requestedTpuCount {
					// we are iterating over many families not always connected to tpu, don't report err
					continue
				}
			}
			if machineFamily.Name() == "n1" {
				instanceConfigs = append(instanceConfigs, g.instanceConfigsForMachineTypeFromN1Family(rule, machineTypeInfo, machineFamily, rank, subRank)...)
			} else if gce.IsCustomMachine(machineTypeInfo.Name) && len(machineFamily.SupportedGpuTypes()) > 0 && machineTypeInfo.GpuType() == "" {
				// ToCustomMachineType leaves fixed GpuType empty even for fixed-GPU families.
				// TODO(b/586382855): Handle GPUs for custom machine types directly in
				// ToCustomMachineType and remove this branch and resolveCustomMachineGPU.
				gpuType, gpuCount, err := resolveCustomMachineGPU(rule.GpuRequest(), machineTypeInfo, machineFamily)
				if err != nil {
					return nil, err
				}
				instanceConfigs = append(instanceConfigs, g.buildInstanceConfig(rule, machineTypeInfo, rank, subRank, ptr.To(gpuType), ptr.To(gpuCount)))
			} else {
				instanceConfigs = append(instanceConfigs, g.buildInstanceConfig(rule, machineTypeInfo, rank, subRank, nil, nil))
			}
		}
	}
	return instanceConfigs, nil
}

func (g *instanceConfigGenerator) expandConfigsByProvisioningMode(rule rules.Rule, instanceConfigs []*api.InstanceConfig) []*api.InstanceConfig {

	if rule.FlexStartEnabled() {
		if isFlexAdvisorDWSEnabled(g.optionsTracker.ExperimentsManager()) {
			for _, config := range instanceConfigs {
				config.SetProvisioningMode(instanceavailability.FlexStart)
				config.SetMaxRunDurationInSeconds(strconv.Itoa(int(queuedwrapper.DefaultMaxRunDuration.Seconds())))
			}
			return instanceConfigs
		} else {
			return nil
		}
	}

	if experiments.IsFlexAdvisorSkipUnneededSpotConfigsEnabled(g.optionsTracker.ExperimentsManager()) {
		// Only generate instance configs for the provisioning mode requested by the rule:
		// Spot for spot: true, Standard otherwise.
		// Note: If a priority rule omits the spot property, we only generate Standard instance configs
		// without iterating over existing MIGs to check whether a manually-created Spot node pool
		// matches the rule. If such a Spot pool exists, missing Spot recommendations may cause traffic
		// to be steered to the Spot pool instead of Standard (e.g., via lowest-cost fallback or
		// unlimited binpacking threshold). Customers with existing Spot pools can specify rules with
		// spot: true and spot: false (or nodepools:) to generate recommendations for both.
		provisioningMode := instanceavailability.Standard
		if rule.Spot() {
			provisioningMode = instanceavailability.Spot
		}
		for _, config := range instanceConfigs {
			config.SetProvisioningMode(provisioningMode)
		}
		return instanceConfigs
	}

	// Legacy behavior, intentionally left unchanged while the FlexAdvisorSkipUnneededSpotConfigs
	// experiment can be disabled: generate Spot copies for every rule and, unless the rule requests
	// Spot, Standard copies as well.
	var allInstanceConfigs []*api.InstanceConfig
	for _, baseConfig := range instanceConfigs {
		configCopy := api.DeepCopyInstanceConfig(baseConfig)
		configCopy.SetProvisioningMode(instanceavailability.Spot)
		allInstanceConfigs = append(allInstanceConfigs, configCopy)
	}
	if rule.Spot() {
		return allInstanceConfigs
	}
	for _, baseConfig := range instanceConfigs {
		configCopy := api.DeepCopyInstanceConfig(baseConfig)
		configCopy.SetProvisioningMode(instanceavailability.Standard)
		allInstanceConfigs = append(allInstanceConfigs, configCopy)
	}
	return allInstanceConfigs
}

func (g *instanceConfigGenerator) expandConfigsByMaxRunDuration(rule rules.Rule, instanceConfigs []*api.InstanceConfig) []*api.InstanceConfig {
	// MaxRunDuration field support is part of DWS rollout
	if !isFlexAdvisorDWSEnabled(g.optionsTracker.ExperimentsManager()) {
		return instanceConfigs
	}

	if rule.MaxRunDurationSeconds() == nil {
		return instanceConfigs
	}

	ruleMRD := strconv.Itoa(*rule.MaxRunDurationSeconds())
	for _, config := range instanceConfigs {
		// Note: `nodepool` rules cannot have MRD specified in the CCC, for them we set MRD directly in `instanceConfigsForNodePools`
		config.SetMaxRunDurationInSeconds(ruleMRD)
	}
	return instanceConfigs
}

func (g *instanceConfigGenerator) experimentsManager() experiments.Manager {
	if g.optionsTracker == nil {
		return nil
	}
	return g.optionsTracker.ExperimentsManager()
}

func (g *instanceConfigGenerator) expandConfigsByMinEstimatedUptime(rule rules.Rule, instanceConfigs []*api.InstanceConfig) []*api.InstanceConfig {
	if !experiments.IsFlexAdvisorSpotUptimeEnabled(g.experimentsManager()) {
		return instanceConfigs
	}

	if !rule.Spot() && len(rule.NodePoolNames()) == 0 {
		return instanceConfigs
	}

	var minEstimatedUptime int
	if ruleUptime := rule.MinEstimatedSpotUptimeMinutes(); ruleUptime != nil {
		minEstimatedUptime = *ruleUptime
	} else {
		if !experiments.IsFlexAdvisorDefaultSpotUptimeEnabled(g.experimentsManager()) {
			return instanceConfigs
		}
		minEstimatedUptime = experiments.DefaultSpotUptimeMinutes(g.experimentsManager())
	}

	for _, config := range instanceConfigs {
		if config.ProvisioningMode() == instanceavailability.Spot {
			config.SetMinEstimatedUptime(minEstimatedUptime)
		}
	}
	return instanceConfigs
}

// assignZonesToConfigs assigns zones to instanceConfigs. Filter out instance configs with invalid (machine type, zone) combinations.
func (g *instanceConfigGenerator) assignZonesToConfigs(rule rules.Rule, instanceConfigs []*api.InstanceConfig) ([]*api.InstanceConfig, []error) {
	var zones []string
	var instanceConfigsWithZones []*api.InstanceConfig
	var allErrors []error
	loggingQuota := logging.FlexAdvisorMachineErrorCacheLoggingQuota()
	if len(rule.Zones()) > 0 {
		zones = rule.Zones()
	} else if len(rule.ZoneTypes()) > 0 && isFlexAdvisorZoneTypesEnabled(g.optionsTracker.ExperimentsManager()) && g.optionsTracker.Options().ZoneTypesEnabled {
		zoneTypesZones, err := rule.GetZoneTypesZones()
		if err != nil {
			klog.Errorf("zoneTypes: failed to get zones from zone types: %v", err)
			zones = g.provider.GetAutoprovisioningLocations()
		} else {
			zones = zoneTypesZones
		}
	} else {
		zones = g.provider.GetAutoprovisioningLocations()
	}

	for _, instanceConfig := range instanceConfigs {
		for _, zone := range zones {
			// TODO(b/507745549): our cache should be removed after core team implements it at GetMachineType level
			if cachedErr, hasCachedErr := g.machineErrorCache.Get(machineErrorCacheKey{
				instanceConfig.MachineType(),
				zone,
			}); hasCachedErr && cachedErr != nil {
				if isFlexAdvisorDebugLogsEnabled(g.optionsTracker.ExperimentsManager()) {
					klogx.V(4).UpTo(loggingQuota).Infof("FlexAdvisor[async-worker]: error cache is set for machineType=%v zone=%v, skipping assigning zone", instanceConfig.MachineType(), zone)
				}
				continue
			}

			_, err := g.provider.GetMachineType(instanceConfig.MachineType(), zone)
			if err != nil {
				// we set cache iff err != nil, reasoning: if we arrive at place where we call GetMachineType it means cache check before it did not return result,
				// so we don't have record for that machineType, zone combo
				g.machineErrorCache.Set(machineErrorCacheKey{
					machineType: instanceConfig.MachineType(),
					zone:        zone,
				}, err, machineErrorCacheTtl)
				continue
			}

			instanceConfig.InsertZone(zone)
		}
		if len(instanceConfig.Zones()) == 0 {
			allErrors = append(allErrors, &ErrMachineUnavailableInZones{MachineType: instanceConfig.MachineType()})
			continue
		}
		instanceConfigsWithZones = append(instanceConfigsWithZones, instanceConfig)
	}
	if isFlexAdvisorDebugLogsEnabled(g.optionsTracker.ExperimentsManager()) {
		klogx.V(4).Over(loggingQuota).Infof("FlexAdvisor[async-worker]: used error cache for %d other machineType/zones configurations", -loggingQuota.Left())
	}
	return instanceConfigsWithZones, allErrors
}

func (g *instanceConfigGenerator) instanceConfigsForNodePools(rule rules.Rule, rank int) ([]*api.InstanceConfig, []error) {
	var allInstanceConfigs []*api.InstanceConfig
	var errors []error
	for _, nodePoolName := range rule.NodePoolNames() {
		mig := g.findGkeMig(nodePoolName)
		if mig == nil {
			errors = append(errors, &ErrUnknownNodePoolName{NodePoolName: nodePoolName})
			continue
		}
		if mig.Spec() == nil {
			errors = append(errors, fmt.Errorf("mig spec is undefined for node pool: %s", nodePoolName))
			continue
		}
		instanceConfig, err := buildInstanceConfigFromNodePoolSpec(mig.MachineType(), mig.Spec(), rank, mig.Spec().Locations, g.optionsTracker.ExperimentsManager())
		if err != nil {
			errors = append(errors, err)
			continue
		}
		allInstanceConfigs = append(allInstanceConfigs, instanceConfig)
	}
	return allInstanceConfigs, errors
}

func (g *instanceConfigGenerator) instanceConfigsForMachineTypeFromN1Family(rule rules.Rule, machineTypeInfo machinetypes.MachineType, machineFamily machinetypes.MachineFamily, rank, subRank int) []*api.InstanceConfig {
	var instanceConfigs []*api.InstanceConfig
	// Pod family rules (e.g. general-purpose) are strictly CPU workloads and should not
	// generate GPU configurations when falling back to N1 machine types.
	if rule.PodFamilyName() == "" {
		for _, gpuType := range machineFamily.SupportedGpuTypes() {
			if rule.GpuRequest().Config.GpuType != "" && rule.GpuRequest().Config.GpuType != gpuType.Name() {
				continue
			}
			for gpuCount, maxCpuCount := range gpuType.MaxCpuCount() {
				if rule.GpuRequest().Count > 0 && rule.GpuRequest().PhysicalGPUCount != gpuCount {
					continue
				}
				if machineTypeInfo.CPU > int64(maxCpuCount) {
					continue
				}
				instanceConfigs = append(instanceConfigs, g.buildInstanceConfig(rule, machineTypeInfo, rank, subRank, ptr.To(gpuType.Name()), ptr.To(int(gpuCount))))
			}
		}
	}
	if rule.GpuRequest().Config.GpuType == "" {
		instanceConfigs = append(instanceConfigs, g.buildInstanceConfig(rule, machineTypeInfo, rank, subRank, nil, nil))
	}
	return instanceConfigs
}

var (
	errInvalidCustomMachineGPURequest = errors.New("invalid custom machine GPU request")
	errUnsupportedCustomMachineGPU    = errors.New("unsupported GPU configuration for custom machine type")
	errMissingDefaultCustomMachineGPU = errors.New("cannot infer default GPU for custom machine type")
)

// resolveCustomMachineGPU resolves the GPU type and physical GPU count for a
// custom machine type in a non-N1 GPU family whose MachineType lacks fixed GPU
// metadata. When req specifies an explicit GPU type and count, both are
// validated against the family's supported GPUs. When req is empty, the sibling
// <family>-standard-<vcpu> predefined type is used.
func resolveCustomMachineGPU(req machinetypes.GpuRequest, machineType machinetypes.MachineType, machineFamily machinetypes.MachineFamily) (string, int, error) {
	if req != (machinetypes.GpuRequest{}) {
		// Reject partial or metadata-only GPU specs; such rules do not match GPU node pools.
		if req.Config.GpuType == "" || req.PhysicalGPUCount <= 0 {
			return "", 0, fmt.Errorf("%w: %q requires both GPU type and positive physical GPU count", errInvalidCustomMachineGPURequest, machineType.Name)
		}
		gpu, supported := machineFamily.SupportedGpuTypes()[req.Config.GpuType]
		if !supported {
			return "", 0, fmt.Errorf("%w: %q on %q", errUnsupportedCustomMachineGPU, req.Config.GpuType, machineType.Name)
		}
		// Check only that req.PhysicalGPUCount is a valid GPU count key, not the
		// per-count maxCpuCount value: custom shapes can exceed the predefined
		// per-count CPU limits recorded in MaxCpuCount().
		if _, validCount := gpu.MaxCpuCount()[req.PhysicalGPUCount]; !validCount {
			return "", 0, fmt.Errorf("%w: count %d of %q on %q", errUnsupportedCustomMachineGPU, req.PhysicalGPUCount, req.Config.GpuType, machineType.Name)
		}
		return req.Config.GpuType, int(req.PhysicalGPUCount), nil
	}
	siblingName := fmt.Sprintf("%s-standard-%d", machineFamily.Name(), machineType.CPU)
	sibling, ok := machineFamily.AllMachineTypes(machinetypes.NoConstraints)[siblingName]
	if !ok || sibling.GpuType() == "" || sibling.FixedGpuCount() <= 0 {
		return "", 0, fmt.Errorf("%w: no fixed GPU found on predefined type %q for %q", errMissingDefaultCustomMachineGPU, siblingName, machineType.Name)
	}
	return sibling.GpuType(), int(sibling.FixedGpuCount()), nil
}

// buildInstanceConfig builds InstanceConfig from passed machineType and rule. GpuType & count is taken from rule unless overridden with overrideGpuType and overrideGpuCount.
func (g *instanceConfigGenerator) buildInstanceConfig(rule rules.Rule, machineType machinetypes.MachineType, rank, subRank int, overrideGpuType *string, overrideGpuCount *int) *api.InstanceConfig {
	gpuType := machineType.GpuType()
	gpuCount := int(machineType.FixedGpuCount())
	if overrideGpuType != nil {
		gpuType = *overrideGpuType
	}
	if overrideGpuCount != nil {
		gpuCount = *overrideGpuCount
	}
	instanceConfig := api.NewInstanceConfig(
		machineType.Name,
		gpuType,
		gpuCount,
		rank,
		instanceavailability.Standard,
		api.EmptyMaxRunDuration,
		api.WithSubRank(subRank),
	)

	if rule.TpuTopology() != "" && isFlexAdvisorTPUEnabled(g.optionsTracker.ExperimentsManager()) {
		// instanceConfigGenerator is "dumb". Validation is done on GCW/K8S and NAP levels, here we just pass through all the data from a rule.
		instanceConfig.SetWorkloadPolicies(api.WorkloadPolicies{
			AcceleratorTopology: rule.TpuTopology(),
		})
	}
	return instanceConfig
}

func (g *instanceConfigGenerator) findGkeMig(nodePoolName string) *gke.GkeMig {
	migs := g.provider.ExistingMigsInNodePool(nodePoolName)
	if len(migs) > 0 {
		return migs[0]
	}
	return nil
}

// isPayPerPodPodFamilyScope returns whether flexibilityScopeKey is the
// synthetic podFamily scope registered for default pay-per-pod Autopilot
// workloads. This scope is not backed by a ComputeClass CRD and is only active
// on Autopilot clusters with the PayPerPodFleetEfficiency experiment enabled.
func (g *instanceConfigGenerator) isPayPerPodPodFamilyScope(flexibilityScopeKey string) bool {
	return flexibilityScopeKey == ccc.AutopilotPodFamilyCrdName &&
		g.provider.IsAutopilotEnabled() &&
		g.optionsTracker != nil &&
		experiments.IsPayPerPodFleetEfficiencyEnabled(g.optionsTracker.ExperimentsManager())
}

func (g *instanceConfigGenerator) matchingCrd(flexibilityScopeKey string) (crd.CRD, error) {
	if machinetypes.IsPredefinedComputeClass(flexibilityScopeKey) {
		return g.cccCrdFromPCC(flexibilityScopeKey)
	}
	if g.isPayPerPodPodFamilyScope(flexibilityScopeKey) {
		projectId, _, _ := g.provider.GetClusterInfo()
		return ccc.NewAutopilotPodFamilyCrd(projectId, true, g.provider, g.optionsTracker), nil
	}
	crd, err := g.cccLister.GetCrd(flexibilityScopeKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get CRD for flexibilityScopeKey %q: %w", flexibilityScopeKey, err)
	}
	if crd == nil {
		// The ComputeClass is not owned by this autoscaler instance, e.g. its
		// ownership moved to another instance while the flexibility scope was
		// still active.
		return nil, fmt.Errorf("no CRD for flexibilityScopeKey %q: not owned by this autoscaler instance", flexibilityScopeKey)
	}
	return crd, nil
}

// machineFamiliesForRule returns the machine families applicable to a given rule,
// a boolean indicating whether the returned families are ordered by sequential priority
// (meaning their slice index should be used as subRank), and any resolution error.
func (g *instanceConfigGenerator) machineFamiliesForRule(rule rules.Rule) ([]machinetypes.MachineFamily, bool, error) {
	// TODO(b/491088027): consider whether this is the best order of ifs
	if rule.MachineFamily() != "" {
		machineFamily, err := g.provider.MachineConfigProvider().ToMachineFamily(rule.MachineFamily())
		if err != nil {
			return nil, false, err
		}
		return []machinetypes.MachineFamily{machineFamily}, false, nil
	} else if rule.PodFamilyName() != "" {
		podFamilyMachineFamilies := computeclass.PrioritizedFamiliesForRule(rule, g.provider)
		if len(podFamilyMachineFamilies) == 0 {
			return nil, false, fmt.Errorf("pod family %q does not map to any machine families", rule.PodFamilyName())
		}
		return podFamilyMachineFamilies, isFlexAdvisorPodFamilySequentialOrderEnabled(g.optionsTracker.ExperimentsManager()), nil
	} else if rule.MachineType() != "" {
		machineFamily, err := g.provider.MachineConfigProvider().GetMachineFamilyFromMachineName(rule.MachineType())
		if err != nil {
			return nil, false, fmt.Errorf("machine type not found for %s", rule.MachineType())
		}
		return []machinetypes.MachineFamily{machineFamily}, false, nil
	} else if rule.GpuRequest().Config.GpuType != "" || rule.TpuType() != "" {
		return g.provider.MachineConfigProvider().AllMachineFamilies(), false, nil
	}
	return []machinetypes.MachineFamily{g.provider.GetAutoprovisioningDefaultFamily()}, false, nil
}

func filterByCoresAndMemoryRequirements(machineTypes map[string]machinetypes.MachineType, rule rules.Rule) map[string]machinetypes.MachineType {
	filtered := make(map[string]machinetypes.MachineType)
	for machineType, machineTypeInfo := range machineTypes {
		if machineTypeInfo.CPU < rule.MinCores() {
			continue
		}
		if machineTypeInfo.Memory < rule.MinMemoryGb()*units.GiB {
			continue
		}
		filtered[machineType] = machineTypeInfo
	}
	return filtered
}

// IgnorableGenerationError represents an error during instance config generation that should be ignored when reporting metrics.
type IgnorableGenerationError interface {
	error
	IsIgnoredGenerationError() bool
}

// ErrMachineUnavailableInZones represents an error when a machine type is not available in any of the targeted zones.
type ErrMachineUnavailableInZones struct {
	MachineType string
}

func (e *ErrMachineUnavailableInZones) Error() string {
	return fmt.Sprintf("machineType=%s was removed due to not being available in any of the zones", e.MachineType)
}

func (e *ErrMachineUnavailableInZones) IsIgnoredGenerationError() bool {
	return true
}

// ErrUnknownNodePoolName represents an error when node pool name provided in CCC rule is unknown.
type ErrUnknownNodePoolName struct {
	NodePoolName string
}

func (e *ErrUnknownNodePoolName) Error() string {
	return fmt.Sprintf("Invalid nodepool name: %s", e.NodePoolName)
}

func (e *ErrUnknownNodePoolName) IsIgnoredGenerationError() bool {
	return true
}

// cccCrdFromPCC builds CustomComputeClass CRD from PredefinedComputeClass object
func (g *instanceConfigGenerator) cccCrdFromPCC(flexibilityScopeKey string) (crd.CRD, error) {
	if g.optionsTracker != nil && !IsFlexAdvisorPCCSupportEnabled(g.optionsTracker.ExperimentsManager()) {
		return nil, fmt.Errorf("predefined compute class %q is not supported: FlexAdvisorPCCSupport is disabled", flexibilityScopeKey)
	}
	if !g.provider.IsAutopilotEnabled() {
		return nil, fmt.Errorf("predefined compute classes are only available in Autopilot clusters")
	}
	pcc, err := machinetypes.ToPredefinedComputeClass(flexibilityScopeKey)
	if err != nil {
		return nil, err
	}
	projectId, _, _ := g.provider.GetClusterInfo()
	autopilotEnabled := g.provider.IsAutopilotEnabled()
	return ccc.NewPccCrd(pcc, projectId, autopilotEnabled, g.provider, g.optionsTracker), nil
}
