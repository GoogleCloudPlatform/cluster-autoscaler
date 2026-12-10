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

package lookaheadbuffer

import (
	"math"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	klog "k8s.io/klog/v2"
	"k8s.io/utils/clock"
)

// minTailPodFraction is the minimum fractional remainder of a full pod required to emit a tail
// lookahead pod during Asymmetric Tail Shrink. Smaller remainders (e.g., 0.01 from 3 * 0.67 = 2.01)
// are dropped to avoid negligible rounding-artifact tail pods.
const minTailPodFraction = 0.1

type strategyProvider interface {
	Strategy(machineFamily string) (strategy.LookaheadPodStrategy, error)
}

type PodProvider interface {
	GetLookaheadPods(targetNodesCPU int, workloadIDHash, machineFamily string) []*apiv1.Pod
}

type clusterInfoProvider interface {
	GetClusterCreateTime() time.Time
}

type podProviderImpl struct {
	strategyProvider    strategyProvider
	clusterInfoProvider clusterInfoProvider
	clock               clock.PassiveClock
}

func NewPodProvider(strategyProvider strategyProvider, clusterInfoProvider clusterInfoProvider, clock clock.PassiveClock) *podProviderImpl {
	return &podProviderImpl{
		strategyProvider:    strategyProvider,
		clusterInfoProvider: clusterInfoProvider,
		clock:               clock,
	}
}

func (p *podProviderImpl) GetLookaheadPods(targetNodesCPU int, workloadIDHash, machineFamily string) []*apiv1.Pod {
	if p == nil {
		return nil
	}
	laStrategy, err := p.strategyProvider.Strategy(machineFamily)
	if err != nil {
		klog.Errorf("Error during getting lookahead pods, assuming no lookahead pods: %v", err)
		return nil
	}
	if laStrategy.Status != strategy.Enabled {
		klog.V(4).Infof("Skipping lookahead pods as status is %q", laStrategy.Status)
		return nil
	}
	if !laStrategy.HasTieredStrategy() {
		klog.Warning("Lookahead is enabled but no tiered strategy is defined. Skipping lookahead pods")
		return nil
	}
	tier, ok := laStrategy.TieredStrategy.GetTier(targetNodesCPU, p.clusterAge())
	if !ok {
		return nil
	}
	cpu := *resource.NewMilliQuantity(int64(tier.LookaheadPodMilliCPU), resource.DecimalSI)
	memory := *resource.NewQuantity(int64(tier.LookaheadPodMemKib*size.KiB), resource.BinarySI)
	return GenerateLookaheadPods(getLookaheadPodNumber(targetNodesCPU, tier), cpu, memory, workloadIDHash, machineFamily)
}

// clusterAge returns the time elapsed since the cluster was created. An unknown (zero) create time
// yields the maximum duration, so such a cluster is treated as mature.
func (p *podProviderImpl) clusterAge() time.Duration {
	createTime := p.clusterInfoProvider.GetClusterCreateTime()
	if createTime.IsZero() {
		return time.Duration(math.MaxInt64)
	}
	return p.clock.Since(createTime)
}

func getLookaheadPodNumber(targetNodesCPU int, tier strategy.Tier) int {
	// Tiers without lookahead pods, like the lowest tier that empty clusters get, don't need a pod size.
	if tier.NumLookaheadPods <= 0 && tier.LookaheadPodPercentage <= 0 {
		return 0
	}
	if tier.LookaheadPodMilliCPU == 0 {
		klog.Warning("LookaheadPodMilliCpu is 0, cannot calculate lookahead pod number from CPU-based settings. Returning a fixed number of lookahead pods")
		return tier.NumLookaheadPods
	}

	calculateLAPodNumberFromCPU := func(cpu float64) int {
		return int(math.Floor(cpu * 1000 / float64(tier.LookaheadPodMilliCPU)))
	}

	laCPU := float64(targetNodesCPU*tier.LookaheadPodPercentage) / 100
	laPodNumber := calculateLAPodNumberFromCPU(laCPU) + tier.NumLookaheadPods
	if tier.MaxLookaheadCPU == 0 {
		return laPodNumber
	}
	maxLaPodNumber := calculateLAPodNumberFromCPU(float64(tier.MaxLookaheadCPU))
	return min(laPodNumber, maxLaPodNumber)
}

// decayedPodSizesOptions configures calculateDecayedPodSizes.
type decayedPodSizesOptions struct {
	baseCount   int
	podMilliCPU int
	podMemKib   int
	multiplier  float64
}

// calculateDecayedPodSizes applies opts.multiplier in [0.0, 1.0] to opts.baseCount identical
// lookahead pods of (opts.podMilliCPU, opts.podMemKib) using Asymmetric Tail Shrink: it emits
// floor(baseCount * multiplier) full-sized pods and places any remaining fraction
// (>= minTailPodFraction) into a single tail pod.
func calculateDecayedPodSizes(opts decayedPodSizesOptions) []apiv1.ResourceList {
	podSize := size.Allocatable{
		MilliCpus: int64(opts.podMilliCPU),
		KBytes:    int64(opts.podMemKib),
	}
	if opts.baseCount <= 0 || opts.multiplier <= 0 || opts.podMilliCPU < 0 || opts.podMemKib < 0 || podSize == (size.Allocatable{}) {
		return nil
	}
	multiplier := min(opts.multiplier, 1.0)

	totalPods := float64(opts.baseCount) * multiplier
	fullPods := int(math.Floor(totalPods))
	tailFraction := totalPods - float64(fullPods)

	toResourceList := func(s size.Allocatable) apiv1.ResourceList {
		return apiv1.ResourceList{
			apiv1.ResourceCPU:    *resource.NewMilliQuantity(s.MilliCpus, resource.DecimalSI),
			apiv1.ResourceMemory: *resource.NewQuantity(s.KBytes*size.KiB, resource.BinarySI),
		}
	}

	resources := make([]apiv1.ResourceList, 0, fullPods+1)
	for range fullPods {
		resources = append(resources, toResourceList(podSize))
	}
	if tailFraction >= minTailPodFraction {
		tailSize := size.Allocatable{
			MilliCpus: int64(math.Floor(float64(podSize.MilliCpus) * tailFraction)),
			KBytes:    int64(math.Floor(float64(podSize.KBytes) * tailFraction)),
		}
		if tailSize != (size.Allocatable{}) {
			resources = append(resources, toResourceList(tailSize))
		}
	}
	if len(resources) == 0 {
		return nil
	}
	return resources
}
