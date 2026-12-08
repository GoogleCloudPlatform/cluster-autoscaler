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
