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

package processor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apilabels "k8s.io/apimachinery/pkg/labels"
	quota "k8s.io/apiserver/pkg/quota/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer"
	lookaheadbuffer_strategy "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size/calculator"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/utils"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podrequirements"
	podutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/pod"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/controller/daemon"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	taintutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

const (
	sampleNodeName = "ca-sample-default-biggest-node"

	milliCpuMetricIncrement  = 1000
	memoryKiBMetricIncrement = 4 * giBToKiB

	giBToKiB = size.GiB / size.KiB
)

var biggestMachineTypeForMachineFamily = map[string]string{
	machinetypes.EK.Name():  "ek-standard-32",
	machinetypes.E4A.Name(): "e4a-standard-32",
	machinetypes.E4.Name():  "e4-standard-32",
}

type limiter interface {
	Limit(requestsByFamily map[string]map[string]apiv1.ResourceList) map[string]map[string]apiv1.ResourceList
}

type metrics interface {
	UpdateLookaheadPodsCount(laPodsCount map[size.Allocatable]int)
}

type strategyProvider interface {
	Strategy(machineFamily string) (lookaheadbuffer_strategy.LookaheadPodStrategy, error)
}

type cloudProvider interface {
	MachineConfigProvider() *machinetypes.MachineConfigProvider
}

// lookaheadChurnTracker reports whether the lookahead of a workload separation of a machine family is backed off because
// of lookahead churn.
type lookaheadChurnTracker interface {
	IsBackedOff(machineFamily, workloadID string) bool
}

// EmptyClusterEligibility returns the workload ID for empty-cluster EK lookahead
// when a cluster without scheduled user pods is eligible.
type EmptyClusterEligibility interface {
	EligibleWorkloadID(nodeInfos []*framework.NodeInfo, taintConfig *taintutils.TaintConfig) (string, bool)
}

// activityTracker records requested CPU per (machineFamily, workloadID) for activity-aware
// lookahead decay.
type activityTracker interface {
	RecordRequestedCPU(requestsByFamily map[string]map[string]apiv1.ResourceList)
}

// decayController evaluates per-workload lookahead decay multipliers and prunes stale decay
// state once per autoscaling loop.
type decayController interface {
	Multiplier(machineFamily, workloadID string, laStrategy lookaheadbuffer_strategy.LookaheadPodStrategy) float64
	Reconcile(activeRequests map[string]map[string]apiv1.ResourceList)
}

// LookaheadPodInjectionProcessor injects lookahead pods to unschedulable pods.
type LookaheadPodInjectionProcessor struct {
	laPodProvider        lookaheadbuffer.PodProvider
	strategyProvider     strategyProvider
	cloudProvider        cloudProvider
	limiter              limiter
	systemPodsClassifier systempods.Classifier
	cccLister            lister.Lister
	metrics              metrics
	// We use this node to simulate which daemonSets can be scheduled on this node (e.g. match nodeSelector and taints criteria).
	// It won't be perfect (in fact it is impossible to make it perfect), but it doesn't need to be perfect since it is an optimization.
	// Since the node creation is idempotent, it is only ran once at the beginning and cached.
	sampleNodesPerMachineFamily map[string]*apiv1.Node
	// lookaheadChurnTracker is used to skip the workload separations whose lookahead is backed off because of lookahead
	// churn. Optional, may be nil.
	lookaheadChurnTracker lookaheadChurnTracker
	// emptyClusterEligibility checks if a cluster without scheduled user pods can receive EK lookahead pods.
	// Optional, may be nil: such clusters get no lookahead pods then.
	emptyClusterEligibility EmptyClusterEligibility
	// optionsTracker provides dynamically tracked autoscaling options. Optional, may be nil.
	optionsTracker *tracking.OptionsTracker
	// activityTracker records Signal 2 requested CPU per (machineFamily, workloadID) before limiting.
	// Optional, may be nil.
	activityTracker activityTracker
	// decayController evaluates decay multipliers for eligible workload separations and prunes
	// inactive workload separations after each loop. Optional, may be nil.
	decayController decayController
}

// PodInjectionConfig holds dependencies for LookaheadPodInjectionProcessor.
type PodInjectionConfig struct {
	PodProvider          lookaheadbuffer.PodProvider
	StrategyProvider     strategyProvider
	Limiter              limiter
	CloudProvider        cloudProvider
	SystemPodsClassifier systempods.Classifier
	CCCLister            lister.Lister
	Calculator           calculator.Calculator
	Metrics              metrics
	// ChurnTracker reports whether lookahead for a workload separation is backed off because of
	// lookahead churn. Optional; if nil, churn backoff is skipped.
	ChurnTracker lookaheadChurnTracker
	// EmptyClusterEligibility returns the workload ID for empty-cluster EK lookahead on a cluster
	// without scheduled user pods. Optional; if nil, empty clusters get no lookahead pods.
	EmptyClusterEligibility EmptyClusterEligibility
	// OptionsTracker provides dynamically tracked autoscaling options. Optional; if nil, tracked options fall back to defaults.
	OptionsTracker *tracking.OptionsTracker
	// ActivityTracker records Signal 2 requested CPU per (machineFamily, workloadID) before limiting.
	// Optional; if nil, Signal 2 activity tracking is skipped.
	ActivityTracker activityTracker
	// DecayController evaluates lookahead decay multipliers and prunes inactive workload
	// separations after each loop. Optional; if nil, full lookahead capacity is used.
	DecayController decayController
}

// NewLookaheadPodInjectionProcessor returns an instance of LookaheadPodInjectionProcessor.
func NewLookaheadPodInjectionProcessor(cfg PodInjectionConfig) *LookaheadPodInjectionProcessor {
	sampleNodesPerMachineFamily := map[string]*apiv1.Node{}
	for _, family := range cfg.CloudProvider.MachineConfigProvider().ResizableFamilyNames() {
		sampleNode, err := getSampleDefaultBiggestNode(cfg.Calculator, family)
		if err != nil {
			klog.Errorf("Failed to get sample node in LookaheadPodInjectionProcessor pod list processor: %v", err)
			continue
		}
		sampleNodesPerMachineFamily[family] = sampleNode
	}

	return &LookaheadPodInjectionProcessor{
		laPodProvider:               cfg.PodProvider,
		strategyProvider:            cfg.StrategyProvider,
		cloudProvider:               cfg.CloudProvider,
		limiter:                     cfg.Limiter,
		systemPodsClassifier:        cfg.SystemPodsClassifier,
		cccLister:                   cfg.CCCLister,
		metrics:                     cfg.Metrics,
		sampleNodesPerMachineFamily: sampleNodesPerMachineFamily,
		lookaheadChurnTracker:       cfg.ChurnTracker,
		emptyClusterEligibility:     cfg.EmptyClusterEligibility,
		optionsTracker:              cfg.OptionsTracker,
		activityTracker:             cfg.ActivityTracker,
		decayController:             cfg.DecayController,
	}
}

// Process updates unschedulablePods by injecting lookahead pods.
func (p *LookaheadPodInjectionProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*apiv1.Pod) ([]*apiv1.Pod, error) {
	enabledStrategies := map[string]lookaheadbuffer_strategy.LookaheadPodStrategy{}
	for _, family := range p.cloudProvider.MachineConfigProvider().ResizableFamilyNames() {
		laStrategy, err := p.strategyProvider.Strategy(family)
		if err != nil {
			klog.Errorf("Error while fetching lookahead buffer strategy for %s machine family: %v", family, err)
			continue
		}
		if laStrategy.Status != lookaheadbuffer_strategy.Enabled {
			klog.V(4).Infof("Skipping lookahead buffer for %s machine family. Status: %q", family, laStrategy.Status)
			continue
		}
		enabledStrategies[family] = laStrategy

		if p.sampleNodesPerMachineFamily[family] == nil {
			p.emitLookaheadPodsCountMetric(nil)
			return unschedulablePods, errors.New("sample node is nil in LookaheadPodInjectionProcessor pod list processor, it should be initialized correctly during the initialization of the processor")
		}
	}
	if len(enabledStrategies) == 0 {
		// Prune tracked activity and decay state and zero stage gauges if lookahead was disabled at runtime.
		if p.activityTracker != nil {
			p.activityTracker.RecordRequestedCPU(nil)
		}
		if p.decayController != nil {
			p.decayController.Reconcile(nil)
		}
		p.emitLookaheadPodsCountMetric(nil)
		return unschedulablePods, nil
	}

	nodeInfos, err := autoscalingCtx.ClusterSnapshot.ListNodeInfos()
	if err != nil {
		p.emitLookaheadPodsCountMetric(nil)
		return unschedulablePods, fmt.Errorf("failed to list nodeInfos from cluster snapshot: %v", err)
	}

	taintConfig := taintutils.NewTaintConfig(autoscalingCtx.AutoscalingOptions)
	requests := p.podRequestsPerMachineFamilyPerWorkloadID(nodeInfos, &taintConfig, enabledStrategies)
	_, ekEnabled := enabledStrategies[machinetypes.EK.Name()]
	if len(requests) == 0 && ekEnabled && p.emptyClusterEligibility != nil {
		if workloadID, ok := p.emptyClusterEligibility.EligibleWorkloadID(nodeInfos, &taintConfig); ok {
			// Without user pods there are no requests. Inject 0 CPUs of EK demand before the limiter so
			// Autopilot ("") stays exempt and Standard default-ComputeClass clusters obey the workload-separation limit.
			requests[machinetypes.EK.Name()] = map[string]apiv1.ResourceList{workloadID: {}}
		}
	}
	if p.activityTracker != nil {
		p.activityTracker.RecordRequestedCPU(requests)
	}
	topRequests := p.limiter.Limit(requests)
	// Backed off workload separations are filtered out after the limit on purpose: to be sure that we have less LA pods in the churny situations
	// and they are not backfilled by smaller requests.
	topRequests = p.filterBackedOffWorkloads(topRequests)
	lookaheadPods := p.createLookaheadPods(autoscalingCtx, topRequests, enabledStrategies)
	// Reconcile against full requests for activity-aware families (not topRequests) so temporarily
	// limited or churn-backed-off workload separations keep their decay state (firstSeen and stage)
	// until they leave the cluster, while families without activityAwareConfig are pruned immediately.
	if p.decayController != nil {
		p.decayController.Reconcile(filterOutNonActivityAware(requests, enabledStrategies))
	}

	p.emitLookaheadPodsCountMetric(lookaheadPods)

	if len(lookaheadPods) == 0 {
		return unschedulablePods, nil
	}

	return slices.Concat(lookaheadPods, unschedulablePods), nil
}

// filterBackedOffWorkloads removes the requests of the workload separations whose lookahead is backed off because of
// lookahead churn, and the machine families without any requests left.
func (p *LookaheadPodInjectionProcessor) filterBackedOffWorkloads(requestsPerMachineFamilyPerWorkloadID map[string]map[string]apiv1.ResourceList) map[string]map[string]apiv1.ResourceList {
	if p.lookaheadChurnTracker == nil {
		return requestsPerMachineFamilyPerWorkloadID
	}
	for machineFamily, requestsPerWorkloadID := range requestsPerMachineFamilyPerWorkloadID {
		for id := range requestsPerWorkloadID {
			if p.lookaheadChurnTracker.IsBackedOff(machineFamily, id) {
				klog.V(4).Infof("Skipping lookahead pods for workload ID %q and machine family %q: lookahead is backed off because of lookahead churn", id, machineFamily)
				delete(requestsPerWorkloadID, id)
			}
		}
		if len(requestsPerWorkloadID) == 0 {
			delete(requestsPerMachineFamilyPerWorkloadID, machineFamily)
		}
	}
	return requestsPerMachineFamilyPerWorkloadID
}

func filterOutNonActivityAware(requests map[string]map[string]apiv1.ResourceList, enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy) map[string]map[string]apiv1.ResourceList {
	var filtered map[string]map[string]apiv1.ResourceList
	for family, byWorkload := range requests {
		laStrategy := enabledStrategies[family]
		if !laStrategy.HasActivityAwareConfig() {
			continue
		}
		if filtered == nil {
			filtered = make(map[string]map[string]apiv1.ResourceList)
		}
		filtered[family] = byWorkload
	}
	return filtered
}

func (p *LookaheadPodInjectionProcessor) podRequestsPerMachineFamilyPerWorkloadID(nodeInfos []*framework.NodeInfo, taintConfig *taintutils.TaintConfig, enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy) map[string]map[string]apiv1.ResourceList {
	mcp := p.cloudProvider.MachineConfigProvider()
	requests := map[string]map[string]apiv1.ResourceList{}
	for _, ni := range nodeInfos {
		machineFamily, err := utils.GetMachineFamilyName(ni.Node())
		if err != nil {
			continue
		}
		if _, enabled := enabledStrategies[machineFamily]; !enabled {
			continue
		}

		if !isEligibleForLookahead(ni.Node(), taintConfig, mcp, p.cccLister) {
			continue
		}
		podRequests := sumUserPodRequests(ni, p.systemPodsClassifier)
		if len(podRequests) > 0 {
			id := podrequirements.ExtractWorkloadID(ni.Node())
			if requests[machineFamily] == nil {
				requests[machineFamily] = map[string]apiv1.ResourceList{}
			}
			requests[machineFamily][id] = quota.Add(requests[machineFamily][id], podRequests)
		}
	}
	return requests
}

func (p *LookaheadPodInjectionProcessor) createLookaheadPods(ctx *ca_context.AutoscalingContext, requestsPerMachineFamilyPerWorkloadID map[string]map[string]apiv1.ResourceList, enabledStrategies map[string]lookaheadbuffer_strategy.LookaheadPodStrategy) []*apiv1.Pod {
	lookaheadPods := []*apiv1.Pod{}
	for machineFamily, requestsPerWorkloadID := range requestsPerMachineFamilyPerWorkloadID {
		laStrategy := enabledStrategies[machineFamily]
		for id, requests := range requestsPerWorkloadID {
			multiplier := 1.0
			if p.decayController != nil {
				multiplier = p.decayController.Multiplier(machineFamily, id, laStrategy)
			}
			pods, err := p.createLookaheadPodsForWorkloadID(ctx, podOptions{
				workloadID:    id,
				requests:      requests,
				machineFamily: machineFamily,
				laStrategy:    laStrategy,
				multiplier:    multiplier,
			})
			if err != nil {
				klog.Warningf("Couldn't create lookahead pods for workload ID %q and machine family %q: %v", id, machineFamily, err)
				continue
			}

			logLookaheadPods(pods, id, machineFamily)
			lookaheadPods = append(lookaheadPods, pods...)
		}
	}

	return lookaheadPods
}

type podOptions struct {
	workloadID    string
	requests      apiv1.ResourceList
	machineFamily string
	laStrategy    lookaheadbuffer_strategy.LookaheadPodStrategy
	multiplier    float64
}

// createLookaheadPodsForWorkloadID creates lookahead pods for single workload ID.
func (p *LookaheadPodInjectionProcessor) createLookaheadPodsForWorkloadID(ctx *ca_context.AutoscalingContext, opts podOptions) ([]*apiv1.Pod, error) {
	pods := p.laPodProvider.GetLookaheadPods(int(opts.requests.Cpu().Value()), opts.workloadID, opts.machineFamily, opts.laStrategy, opts.multiplier)
	return p.adjustForDaemonSets(ctx, pods, opts.workloadID, opts.machineFamily)
}

// adjustForDaemonSets adjusts lookahead pod requests for DaemonSet overhead.
// When LookaheadDaemonSetClampingEnabled is true, each pod is clamped against the
// remaining allocatable capacity of the largest resizable node for machineFamily after DaemonSets
// (go/gke-ek-lookahead-daemonset-clamping). Otherwise, legacy behavior subtracts DaemonSet
// requests directly from each pod.
func (p *LookaheadPodInjectionProcessor) adjustForDaemonSets(ctx *ca_context.AutoscalingContext, pods []*apiv1.Pod, workloadID, machineFamily string) ([]*apiv1.Pod, error) {
	if len(pods) == 0 {
		return nil, nil
	}
	sampleNode := p.sampleNodesPerMachineFamily[machineFamily]
	if sampleNode == nil {
		return nil, fmt.Errorf("sample node for machine family %q is nil", machineFamily)
	}
	dsSize, err := getTargetDaemonSetSize(ctx, sampleNode, podrequirements.WorkloadIDToTolerations(workloadID))
	if err != nil {
		return nil, err
	}
	// TODO(b/597651759): Remove the experiment flags and subtractDaemonSet fallback once clamping is fully rolled out.
	if p.isDaemonSetClampingEnabled() {
		return clampForDaemonSets(pods, dsSize, sampleNode, workloadID), nil
	}
	return subtractDaemonSet(pods, dsSize, workloadID), nil
}

func (p *LookaheadPodInjectionProcessor) isDaemonSetClampingEnabled() bool {
	return p.optionsTracker != nil && p.optionsTracker.Options().LookaheadDaemonSetClampingEnabled
}

func clampForDaemonSets(pods []*apiv1.Pod, dsSize apiv1.ResourceList, sampleNode *apiv1.Node, workloadID string) []*apiv1.Pod {
	availableCPU := sampleNode.Status.Allocatable.Cpu().DeepCopy()
	availableCPU.Sub(*dsSize.Cpu())
	availableMem := sampleNode.Status.Allocatable.Memory().DeepCopy()
	availableMem.Sub(*dsSize.Memory())

	machineFamily := sampleNode.Labels[gkelabels.MachineFamilyLabel]
	if availableCPU.Sign() <= 0 || availableMem.Sign() <= 0 {
		klog.Warningf("Skipping %d lookahead pods for workload ID %q and machine family %q: daemonset requests (%v) leave no allocatable headroom on %s (allocatable: cpu=%v, mem=%v)", len(pods), workloadID, machineFamily, stringifyResourceList(dsSize), sampleNode.Labels[apiv1.LabelInstanceTypeStable], sampleNode.Status.Allocatable.Cpu(), sampleNode.Status.Allocatable.Memory())
		return nil
	}

	clamped := false
	for _, pod := range pods {
		laRequests := lookaheadbuffer.CpuMemRequests(pod)
		if laRequests.Cpu().Cmp(availableCPU) > 0 {
			pod.Spec.Containers[0].Resources.Requests[apiv1.ResourceCPU] = availableCPU.DeepCopy()
			clamped = true
		}
		if laRequests.Memory().Cmp(availableMem) > 0 {
			pod.Spec.Containers[0].Resources.Requests[apiv1.ResourceMemory] = availableMem.DeepCopy()
			clamped = true
		}
	}
	if clamped && klog.V(4).Enabled() {
		available := apiv1.ResourceList{
			apiv1.ResourceCPU:    availableCPU,
			apiv1.ResourceMemory: availableMem,
		}
		klog.V(4).Infof("Clamped lookahead pods for workload ID %q and machine family %q to available headroom after daemonsets (%v): %v", workloadID, machineFamily, stringifyResourceList(dsSize), stringifyResourceList(available))
	}
	return pods
}

func subtractDaemonSet(pods []*apiv1.Pod, dsSize apiv1.ResourceList, workloadID string) []*apiv1.Pod {
	klog.V(4).Infof("Estimated daemonset size subtracted from lookahead pods for workload ID %q: %v", workloadID, stringifyResourceList(dsSize))

	var newPods []*apiv1.Pod
	for _, pod := range pods {
		laRequests := lookaheadbuffer.CpuMemRequests(pod)
		laRequests = quota.Subtract(laRequests, dsSize)
		if len(quota.IsNegative(laRequests)) > 0 {
			klog.Warningf("Skipping lookahead pod %q: daemonset requests (%+v) is greater than lookahead pod requests (%+v)", pod.Name, dsSize, laRequests)
			continue
		}
		pod.Spec.Containers[0].Resources.Requests[apiv1.ResourceCPU] = *laRequests.Cpu()
		pod.Spec.Containers[0].Resources.Requests[apiv1.ResourceMemory] = *laRequests.Memory()
		newPods = append(newPods, pod)
	}
	return newPods
}

// getTargetDaemonSetSize estimates the aggregate resource requests of DaemonSets schedulable on a default, biggest node.
func getTargetDaemonSetSize(ctx *ca_context.AutoscalingContext, sampleNode *apiv1.Node, tolerations []apiv1.Toleration) (apiv1.ResourceList, error) {
	logger := klog.FromContext(context.Background())
	requests := apiv1.ResourceList{}
	node := updateNodeWithWorkloadID(sampleNode.DeepCopy(), tolerations)
	daemonSets, err := ctx.ListerRegistry.DaemonSetLister().List(apilabels.Everything())
	if err != nil {
		return nil, fmt.Errorf("failed to list daemon sets: %v", err)
	}
	for _, ds := range daemonSets {
		if shouldRun, _ := daemon.NodeShouldRunDaemonPod(logger, node, ds); shouldRun {
			requests = quota.Add(requests, daemonSetRequests(ds))
		}
	}
	return requests, nil
}

func daemonSetRequests(ds *appsv1.DaemonSet) apiv1.ResourceList {
	pod := daemon.NewPod(ds, sampleNodeName)
	return lookaheadbuffer.CpuMemRequests(pod)
}

func (p *LookaheadPodInjectionProcessor) emitLookaheadPodsCountMetric(pods []*apiv1.Pod) {
	laPodsCount := map[size.Allocatable]int{}

	for _, pod := range pods {
		requests := utils.PodRequestsAsSize(pod)
		requests.MilliCpus = size.RoundUpToIncrement(requests.MilliCpus, milliCpuMetricIncrement)
		requests.KBytes = size.RoundUpToIncrement(requests.KBytes, memoryKiBMetricIncrement)
		laPodsCount[requests]++
	}

	p.metrics.UpdateLookaheadPodsCount(laPodsCount)
}

// logLookaheadPods logs important information about lookahead pods.
func logLookaheadPods(pods []*apiv1.Pod, workloadID string, machineFamily string) {
	var podsLogs []string
	for _, pod := range pods {
		requests := utils.PodRequestsAsSize(pod)
		podsLogs = append(podsLogs, fmt.Sprintf("(pod name: %q, pod requests: %v)", pod.Name, requests))
	}
	klog.V(4).Infof("Injected %d lookahead pods for workload ID %q and machine family %q: %s", len(pods), workloadID, machineFamily, strings.Join(podsLogs, ", "))
}

func getSampleDefaultBiggestNode(calc calculator.Calculator, machineFamily string) (*apiv1.Node, error) {
	vmSize, err := calc.GetMaxResizableVmSizeByMachineType(biggestMachineTypeForMachineFamily[machineFamily])
	if err != nil {
		return nil, err
	}
	node := &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: sampleNodeName,
			Labels: map[string]string{
				apiv1.LabelInstanceTypeStable: biggestMachineTypeForMachineFamily[machineFamily],
				gkelabels.MachineFamilyLabel:  machineFamily,
				// TODO(b/510661032): Specify gce.SystemArchitecture for E4A machine family
				apiv1.LabelArchStable:            string(gce.DefaultArch),
				apiv1.LabelOSStable:              string(gce.OperatingSystemDefault),
				gkelabels.GkeOsDistributionLabel: string(gce.OperatingSystemDistributionDefault),
				gkelabels.MaxPodsPerNodeLabel:    strconv.FormatInt(gkelabels.DefaultMaxPodsPerNode, 10),
			},
		},
		Spec: apiv1.NodeSpec{
			ProviderID: sampleNodeName,
		},
		Status: apiv1.NodeStatus{
			Capacity: apiv1.ResourceList{
				apiv1.ResourcePods:   *resource.NewQuantity(100, resource.DecimalSI),
				apiv1.ResourceCPU:    *resource.NewMilliQuantity(vmSize.MilliCpus, resource.DecimalSI),
				apiv1.ResourceMemory: *resource.NewQuantity(vmSize.KBytes*size.KiB, resource.BinarySI),
			},
		},
	}
	allocatable := calc.ToAllocatable(node, vmSize)
	node.Status.Allocatable = apiv1.ResourceList{
		apiv1.ResourcePods:   *resource.NewQuantity(100, resource.DecimalSI),
		apiv1.ResourceCPU:    *resource.NewMilliQuantity(allocatable.MilliCpus, resource.DecimalSI),
		apiv1.ResourceMemory: *resource.NewQuantity(allocatable.KBytes*size.KiB, resource.BinarySI),
	}
	return node, nil
}

func stringifyResourceList(resourceList apiv1.ResourceList) string {
	// We convert resourceList to a map whose value is pointer to quantity since pointer to quantity has proper String() method.
	resources := map[apiv1.ResourceName]*resource.Quantity{}
	for resourceName, quantity := range resourceList {
		resources[resourceName] = &quantity
	}
	return fmt.Sprint(resources)
}

func sumUserPodRequests(nodeInfo *framework.NodeInfo, classifier systempods.Classifier) apiv1.ResourceList {
	resources := apiv1.ResourceList{}
	for _, podInfo := range nodeInfo.Pods() {
		if !systempods.IsUserWorkload(podInfo.Pod, classifier) {
			continue
		}
		podResources := podutils.PodRequests(podInfo.Pod)
		resources = quota.Add(resources, podResources)
	}
	return resources
}

// isEligibleForLookahead checks if pods running on this node should be included in the calculation for lookahead buffer.
func isEligibleForLookahead(n *apiv1.Node, taintConfig *taintutils.TaintConfig, mcp *machinetypes.MachineConfigProvider, cccLister lister.Lister) bool {
	isResizable, err := utils.IsResizableNode(n, mcp)
	if err != nil || !isResizable {
		return false
	}

	if _, usesCC := n.Labels[gkelabels.ComputeClassLabel]; usesCC && !hasEligibleComputeClass(n, cccLister) {
		return false
	}

	// Lookahead buffer is only supported on on-demand nodes.
	// NAP creates a workload separation for spot VMs without compute class,
	// which would pass hasSupportedTaints check
	if utils.IsPreemptible(n) {
		return false
	}

	if !hasSupportedTaints(n, taintConfig) {
		return false
	}
	return true
}

// hasEligibleComputeClass checks if the compute class associated with this node
// supports lookahead buffer. No compute class results in `true`.
//
// Currently, resizable VM nodes are only consumable through following compute classes:
// `autopilot`, `autopilot-spot`, `autopilot-arm`, `autopilot-arm-spot`.
// Since lookahead buffer is a latency optimization,
// we decided to only support lookahead on pod-billed compute classes where on-demand
// resizable VM nodes are the highest priority.
func hasEligibleComputeClass(node *apiv1.Node, lister lister.Lister) bool {
	c, _, err := lister.NodeCrd(node)
	if err != nil {
		klog.Errorf("Unexpected error while listing CCC CRD for node %q: %v", node.Name, err)
		return false
	}
	if c == nil {
		return true
	}
	return isEligibleComputeClass(c)
}

func isEligibleComputeClass(c crd.CRD) bool {
	if !c.AutopilotManaged() || len(c.Rules()) == 0 {
		return false
	}
	/*
		We only support lookahead if the highest priority is a non-spot resizable node.
		* It makes little sense to support lookahead for any but the highest priority.
		* Spot VMs don't warrant the same latency requirements.
	*/
	topRule := c.Rules()[0]
	return rules.IsPodFamily(topRule.PodFamilyName()) && !topRule.Spot()
}

// hasSupportedTaints checks if the node only has taints either ignored by the taint config or those belonging to its
// workload separation or custom compute class.
func hasSupportedTaints(node *apiv1.Node, taintConfig *taintutils.TaintConfig) bool {
	if node == nil {
		return false
	}
	if taintConfig == nil {
		klog.Error("taintConfig is nil, this should not happen")
		return false
	}

	workloadIDTaints := podrequirements.ExtractWorkloadIDTaints(node)
	sanitizedTaints := taintutils.SanitizeTaints(context.TODO(), node.Spec.Taints, *taintConfig)

	if len(workloadIDTaints) != len(sanitizedTaints) {
		return false
	}
	// Set equality check.
	slices.SortFunc(workloadIDTaints, func(a, b apiv1.Taint) int {
		return strings.Compare(a.Key, b.Key)
	})
	slices.SortFunc(sanitizedTaints, func(a, b apiv1.Taint) int {
		return strings.Compare(a.Key, b.Key)
	})
	return slices.Equal(workloadIDTaints, sanitizedTaints)
}

func updateNodeWithWorkloadID(node *apiv1.Node, wsTolerations []apiv1.Toleration) *apiv1.Node {
	for _, t := range wsTolerations {
		node.Spec.Taints = append(node.Spec.Taints, apiv1.Taint{
			Key:    t.Key,
			Value:  t.Value,
			Effect: t.Effect,
		})
		node.Labels[t.Key] = t.Value
	}
	return node
}
