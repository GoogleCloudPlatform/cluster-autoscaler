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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/lookaheadbuffer/strategy"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
)

func TestGetLookaheadPods(t *testing.T) {
	now := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	full6vCPU := apiv1.ResourceList{
		apiv1.ResourceCPU:    *resource.NewMilliQuantity(6000, resource.DecimalSI),
		apiv1.ResourceMemory: *resource.NewQuantity(20*size.GiB, resource.BinarySI),
	}
	strategyFor6vCPUPods := func(podCount int) strategy.LookaheadPodStrategy {
		return strategy.LookaheadPodStrategy{
			Status: strategy.Enabled,
			TieredStrategy: &strategy.TieredStrategy{
				Tiers: []strategy.Tier{
					{
						NumLookaheadPods:     podCount,
						LookaheadPodMilliCPU: 6000,
						LookaheadPodMemKib:   20 * 1024 * 1024,
					},
				},
			},
		}
	}
	for _, family := range []string{machinetypes.EK.Name(), machinetypes.E4A.Name(), machinetypes.E4.Name()} {
		t.Run(family, func(t *testing.T) {
			for _, tc := range []struct {
				desc            string
				laStrategy      strategy.LookaheadPodStrategy
				targetNodesCPUs int
				multiplier      *float64 // nil defaults to 1.0
				want            []*apiv1.Pod
			}{
				{
					desc:            "enabled status",
					targetNodesCPUs: 100,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Enabled,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    0,
								},
							},
						},
					},
					want: GenerateLookaheadPods(1, *resource.NewMilliQuantity(8000, resource.DecimalSI), *resource.NewQuantity(32*size.GiB, resource.BinarySI), "", family),
				},
				{
					desc:            "disabled status",
					targetNodesCPUs: 100,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Disabled,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    0,
								},
							},
						},
					},
					want: nil,
				},
				{
					desc:            "unspecified status",
					targetNodesCPUs: 100,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Unspecified,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    0,
								},
							},
						},
					},
					want: nil,
				},
				{
					desc:            "no tiered strategy",
					targetNodesCPUs: 100,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Enabled,
					},
					want: nil,
				},
				{
					desc:            "tiered strategy has no tiers",
					targetNodesCPUs: 100,
					laStrategy: strategy.LookaheadPodStrategy{
						Status:         strategy.Enabled,
						TieredStrategy: &strategy.TieredStrategy{},
					},
					want: nil,
				},
				{
					desc:            "no matching tier",
					targetNodesCPUs: 0,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Enabled,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    1,
								},
							},
						},
					},
					want: nil,
				},
				{
					desc:            "1 la pod in first tier",
					targetNodesCPUs: 50,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Enabled,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     2,
									LookaheadPodMilliCPU: 32000,
									LookaheadPodMemKib:   128 * 1024 * 1024,
									MinTargetNodesCPU:    100,
								},
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    0,
								},
							},
						},
					},
					want: GenerateLookaheadPods(1, *resource.NewMilliQuantity(8000, resource.DecimalSI), *resource.NewQuantity(32*size.GiB, resource.BinarySI), "", family),
				},
				{
					desc:            "2 la pods in second tier",
					targetNodesCPUs: 200,
					laStrategy: strategy.LookaheadPodStrategy{
						Status: strategy.Enabled,
						TieredStrategy: &strategy.TieredStrategy{
							Tiers: []strategy.Tier{
								{
									NumLookaheadPods:     2,
									LookaheadPodMilliCPU: 32000,
									LookaheadPodMemKib:   128 * 1024 * 1024,
									MinTargetNodesCPU:    100,
								},
								{
									NumLookaheadPods:     1,
									LookaheadPodMilliCPU: 8000,
									LookaheadPodMemKib:   32 * 1024 * 1024,
									MinTargetNodesCPU:    0,
								},
							},
						},
					},
					want: GenerateLookaheadPods(2, *resource.NewMilliQuantity(32000, resource.DecimalSI), *resource.NewQuantity(128*size.GiB, resource.BinarySI), "", family),
				},
				{
					desc:            "2-pod tier at 0.67 emits 1 full pod and 1 shrunk tail pod",
					targetNodesCPUs: 10,
					laStrategy:      strategyFor6vCPUPods(2),
					multiplier:      ptr.To(0.67),
					want: GenerateLookaheadPodsWithResources([]apiv1.ResourceList{
						full6vCPU,
						{
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(2040, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(7130316*size.KiB, resource.BinarySI),
						},
					}, "", family),
				},
				{
					desc:            "3-pod tier at 0.67 drops sub-1-vCPU ghost tail pod",
					targetNodesCPUs: 10,
					laStrategy:      strategyFor6vCPUPods(3),
					multiplier:      ptr.To(0.67),
					want:            GenerateLookaheadPodsWithResources([]apiv1.ResourceList{full6vCPU, full6vCPU}, "", family),
				},
				{
					desc:            "2-pod tier at 0.33 emits single shrunk pod",
					targetNodesCPUs: 10,
					laStrategy:      strategyFor6vCPUPods(2),
					multiplier:      ptr.To(0.33),
					want: GenerateLookaheadPodsWithResources([]apiv1.ResourceList{
						{
							apiv1.ResourceCPU:    *resource.NewMilliQuantity(3960, resource.DecimalSI),
							apiv1.ResourceMemory: *resource.NewQuantity(13841203*size.KiB, resource.BinarySI),
						},
					}, "", family),
				},
				{
					desc:            "multiplier 0.0 (Stage 3) emits no lookahead pods",
					targetNodesCPUs: 10,
					laStrategy:      strategyFor6vCPUPods(3),
					multiplier:      ptr.To(0.0),
					want:            nil,
				},
			} {
				t.Run(tc.desc, func(t *testing.T) {
					p := NewPodProvider(fakeClusterInfo{}, clock.NewFakePassiveClock(now))
					multiplier := 1.0
					if tc.multiplier != nil {
						multiplier = *tc.multiplier
					}
					got := p.GetLookaheadPods(tc.targetNodesCPUs, "", family, tc.laStrategy, multiplier)
					assert.Equal(t, tc.want, got)
				})
			}
		})
	}
}

func TestGetLookaheadPodsNewClusterTier(t *testing.T) {
	family := machinetypes.EK.Name()
	now := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	tieredStrategy := &strategy.TieredStrategy{
		Tiers: []strategy.Tier{
			{
				NumLookaheadPods:     1,
				LookaheadPodMilliCPU: 4000,
				LookaheadPodMemKib:   16 * 1024 * 1024,
				MinTargetNodesCPU:    0,
			},
		},
		NewClusterTier: &strategy.Tier{
			NumLookaheadPods:     3,
			LookaheadPodMilliCPU: 6000,
			LookaheadPodMemKib:   20 * 1024 * 1024,
			MinTargetNodesCPU:    0,
		},
		NewClusterMaxAgeHours: 24,
	}

	for _, tc := range []struct {
		desc       string
		createTime time.Time
		want       []*apiv1.Pod
	}{
		{
			desc:       "new cluster uses new cluster tier",
			createTime: now.Add(-time.Hour),
			want:       GenerateLookaheadPods(3, *resource.NewMilliQuantity(6000, resource.DecimalSI), *resource.NewQuantity(20*size.GiB, resource.BinarySI), "", family),
		},
		{
			desc:       "mature cluster uses regular tiers",
			createTime: now.Add(-48 * time.Hour),
			want:       GenerateLookaheadPods(1, *resource.NewMilliQuantity(4000, resource.DecimalSI), *resource.NewQuantity(16*size.GiB, resource.BinarySI), "", family),
		},
		{
			desc:       "unknown cluster create time uses regular tiers",
			createTime: time.Time{},
			want:       GenerateLookaheadPods(1, *resource.NewMilliQuantity(4000, resource.DecimalSI), *resource.NewQuantity(16*size.GiB, resource.BinarySI), "", family),
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			laStrategy := strategy.LookaheadPodStrategy{Status: strategy.Enabled, TieredStrategy: tieredStrategy}
			p := NewPodProvider(fakeClusterInfo{createTime: tc.createTime}, clock.NewFakePassiveClock(now))
			got := p.GetLookaheadPods(2, "", family, laStrategy, 1.0)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestGetLookaheadPodNumber(t *testing.T) {
	for _, tc := range []struct {
		desc            string
		targetNodesCPUs int
		tier            strategy.Tier
		want            int
	}{
		{
			desc:            "numLookaheadPods>0_lookaheadPodPercentage>0",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       5,
				LookaheadPodPercentage: 10,
				LookaheadPodMilliCPU:   1000,
			},
			want: 15,
		},
		{
			desc:            "numLookaheadPods>0_lookaheadPodPercentage=0",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       5,
				LookaheadPodPercentage: 0,
				LookaheadPodMilliCPU:   1000,
			},
			want: 5,
		},
		{
			desc:            "numLookaheadPods=0_lookaheadPodPercentage>0",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       0,
				LookaheadPodPercentage: 10,
				LookaheadPodMilliCPU:   1000,
			},
			want: 10,
		},
		{
			desc:            "numLookaheadPods=0_lookaheadPodPercentage=0",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       0,
				LookaheadPodPercentage: 0,
				LookaheadPodMilliCPU:   1000,
			},
			want: 0,
		},
		{
			desc:            "pod_calculation_is_rounded_down",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       0,
				LookaheadPodPercentage: 15,
				LookaheadPodMilliCPU:   4000,
			},
			want: 3,
		},
		{
			desc:            "maxLookaheadCpu=0",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       0,
				LookaheadPodPercentage: 50,
				LookaheadPodMilliCPU:   1000,
				MaxLookaheadCPU:        0,
			},
			want: 50,
		},
		{
			desc:            "maxLookaheadCpu_doesn't_bound_lookahead_pod_number",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       5,
				LookaheadPodPercentage: 20,
				LookaheadPodMilliCPU:   1000,
				MaxLookaheadCPU:        30,
			},
			want: 25,
		},
		{
			desc:            "maxLookaheadCpu_bounds_lookahead_pod_number",
			targetNodesCPUs: 100,
			tier: strategy.Tier{
				NumLookaheadPods:       5,
				LookaheadPodPercentage: 20,
				LookaheadPodMilliCPU:   1000,
				MaxLookaheadCPU:        10,
			},
			want: 10,
		},
		{
			desc: "lookaheadPodMilliCpu=0_cpu_fields_ignored",
			tier: strategy.Tier{
				NumLookaheadPods:       5,
				LookaheadPodPercentage: 10,
				LookaheadPodMilliCPU:   0,
				MaxLookaheadCPU:        10,
			},
			want: 5,
		},
		{
			desc: "lookaheadPodMilliCpu=0_zero_pods",
			tier: strategy.Tier{
				NumLookaheadPods:       0,
				LookaheadPodPercentage: 0,
				LookaheadPodMilliCPU:   0,
			},
			want: 0,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got := getLookaheadPodNumber(tc.targetNodesCPUs, tc.tier)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCalculateDecayedPodSizes(t *testing.T) {
	const defaultMem = 20 * 1024 * 1024 // 20 GiB in KiB
	resourceList := func(milliCPU int64, memKib float64) apiv1.ResourceList {
		return apiv1.ResourceList{
			apiv1.ResourceCPU:    *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
			apiv1.ResourceMemory: *resource.NewQuantity(int64(memKib)*size.KiB, resource.BinarySI),
		}
	}
	full6vCPU := resourceList(6000, defaultMem)
	full32vCPU := resourceList(32000, 128*1024*1024)

	for _, tc := range []struct {
		desc string
		opts decayedPodSizesOptions
		want []apiv1.ResourceList
	}{
		{
			desc: "zero baseCount returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 0, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 1.0},
			want: nil,
		},
		{
			desc: "zero multiplier returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.0},
			want: nil,
		},
		{
			desc: "negative multiplier returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: -0.5},
			want: nil,
		},
		{
			desc: "zero pod size returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 0, podMemKib: 0, multiplier: 1.0},
			want: nil,
		},
		{
			desc: "negative podMilliCPU returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: -1000, podMemKib: defaultMem, multiplier: 1.0},
			want: nil,
		},
		{
			desc: "negative podMemKib returns nil slice",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: -1024, multiplier: 1.0},
			want: nil,
		},
		{
			desc: "multiplier 1.0 returns all full pods",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 1.0},
			want: []apiv1.ResourceList{full6vCPU, full6vCPU, full6vCPU},
		},
		{
			desc: "multiplier > 1.0 caps at baseCount full pods",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 1.5},
			want: []apiv1.ResourceList{full6vCPU, full6vCPU, full6vCPU},
		},
		{
			desc: "1-pod tier at 0.67 shrinks single pod",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.67},
			want: []apiv1.ResourceList{resourceList(4020, defaultMem*0.67)},
		},
		{
			desc: "1-pod tier at 0.33 shrinks single pod",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.33},
			want: []apiv1.ResourceList{resourceList(1980, defaultMem*0.33)},
		},
		{
			desc: "2-pod tier at 0.67 keeps 1 full pod and 1 tail pod",
			opts: decayedPodSizesOptions{baseCount: 2, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.67},
			want: []apiv1.ResourceList{full6vCPU, resourceList(2040, defaultMem*0.34)},
		},
		{
			desc: "2-pod tier at 0.50 keeps exact 1 full pod",
			opts: decayedPodSizesOptions{baseCount: 2, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.5},
			want: []apiv1.ResourceList{full6vCPU},
		},
		{
			desc: "2-pod tier at 0.33 leaves 1 tail pod",
			opts: decayedPodSizesOptions{baseCount: 2, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.33},
			want: []apiv1.ResourceList{resourceList(3960, defaultMem*0.66)},
		},
		{
			desc: "3-pod tier at 0.67 drops 0.01 rounding tail pod",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.67},
			// 3 * 0.67 = 2.01 pods -> 2 full pods; 0.01 remainder (< 0.1) is dropped.
			want: []apiv1.ResourceList{full6vCPU, full6vCPU},
		},
		{
			desc: "12-pod large tier at 0.67 drops 0.04 rounding tail pod",
			opts: decayedPodSizesOptions{baseCount: 12, podMilliCPU: 32000, podMemKib: 128 * 1024 * 1024, multiplier: 0.67},
			// 12 * 0.67 = 8.04 pods -> 8 full pods; 0.04 remainder (< 0.1) is dropped even though 0.04 * 32000m = 1280m.
			want: []apiv1.ResourceList{full32vCPU, full32vCPU, full32vCPU, full32vCPU, full32vCPU, full32vCPU, full32vCPU, full32vCPU},
		},
		{
			desc: "3-pod tier at 0.33 leaves 1 5940m tail pod",
			opts: decayedPodSizesOptions{baseCount: 3, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.33},
			want: []apiv1.ResourceList{resourceList(5940, defaultMem*0.99)},
		},
		{
			desc: "small 1-pod tier at 0.33 keeps sub-1-vCPU tail pod",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 2500, podMemKib: 10 * 1024 * 1024, multiplier: 0.33},
			want: []apiv1.ResourceList{resourceList(825, 10*1024*1024*0.33)},
		},
		{
			desc: "memory-only 1-pod tier at 0.67 keeps tail pod",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 0, podMemKib: defaultMem, multiplier: 0.67},
			want: []apiv1.ResourceList{resourceList(0, defaultMem*0.67)},
		},
		{
			desc: "tail pod at exact 0.1 fraction cutoff is kept",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 4000, podMemKib: 16 * 1024 * 1024, multiplier: 0.1},
			want: []apiv1.ResourceList{resourceList(400, 16*1024*1024*0.1)},
		},
		{
			desc: "tail pod below 0.1 fraction cutoff is dropped",
			opts: decayedPodSizesOptions{baseCount: 1, podMilliCPU: 6000, podMemKib: defaultMem, multiplier: 0.09},
			want: nil,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got := calculateDecayedPodSizes(tc.opts)
			assert.Equal(t, tc.want, got)
		})
	}
}

// fakeClusterInfo is a fake implementation of clusterInfoProvider.
type fakeClusterInfo struct {
	createTime time.Time
}

func (f fakeClusterInfo) GetClusterCreateTime() time.Time {
	return f.createTime
}
