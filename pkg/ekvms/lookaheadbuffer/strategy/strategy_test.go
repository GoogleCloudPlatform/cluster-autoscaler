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

package strategy

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/ekvms/size"
)

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		desc    string
		jsonStr string
		wantLps LookaheadPodStrategy
		wantErr bool
	}{
		{
			desc:    "empty string",
			jsonStr: "",
			wantLps: LookaheadPodStrategy{
				Status: Unspecified,
			},
			wantErr: false,
		},
		{
			desc:    "empty json",
			jsonStr: "{}",
			wantLps: LookaheadPodStrategy{
				Status: Unspecified,
			},
			wantErr: false,
		},
		{
			desc:    "invalid string",
			jsonStr: "this-is-invalid-yaml-string",
			wantLps: LookaheadPodStrategy{},
			wantErr: true,
		},
		{
			desc: "missing status and version",
			jsonStr: `
{
  "tieredStrategy": {
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 8000,
        "lookaheadPodMemKib": 33554432,
        "minTargetNodesCpu": 0
      }
    ]
  }
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 8000,
							LookaheadPodMemKib:   32 * size.GiB / size.KiB,
							MinTargetNodesCPU:    0,
						},
					},
				},
				Status: Unspecified,
			},
			wantErr: false,
		},
		{
			desc:    "status set to disabled",
			jsonStr: `{"status": "STATUS_DISABLED"}`,
			wantLps: LookaheadPodStrategy{
				Status: Disabled,
			},
			wantErr: false,
		},
		{
			desc:    "status set to unspecified",
			jsonStr: `{"status": "STATUS_UNSPECIFIED"}`,
			wantLps: LookaheadPodStrategy{
				Status: Unspecified,
			},
			wantErr: false,
		},
		{
			desc: "sorts two tiers by vcpu",
			jsonStr: `
{
  "tieredStrategy": {
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 8000,
        "lookaheadPodMemKib": 33554432,
        "minTargetNodesCpu": 0
      },
      {
        "numLookaheadPods": 2,
        "lookaheadPodPercentage": 10,
        "maxLookaheadCpu": 640,
        "lookaheadPodMilliCpu": 32000,
        "lookaheadPodMemKib": 134217728,
        "minTargetNodesCpu": 800
      },
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 32000,
        "lookaheadPodMemKib": 134217728,
        "minTargetNodesCpu": 400
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:       2,
							LookaheadPodPercentage: 10,
							MaxLookaheadCPU:        640,
							LookaheadPodMilliCPU:   32000,
							LookaheadPodMemKib:     128 * size.GiB / size.KiB,
							MinTargetNodesCPU:      800,
						},
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 32000,
							LookaheadPodMemKib:   128 * size.GiB / size.KiB,
							MinTargetNodesCPU:    400,
						},
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 8000,
							LookaheadPodMemKib:   32 * size.GiB / size.KiB,
							MinTargetNodesCPU:    0,
						},
					},
				},
				MinCaVersion: "v1.2.3",
				Status:       Enabled,
			},
			wantErr: false,
		},
		{
			desc: "parses new cluster tier separately from sorted tiers",
			jsonStr: `
{
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520,
      "minTargetNodesCpu": 1
    },
    "tiers": [
      {
        "numLookaheadPods": 0,
        "minTargetNodesCpu": 0
      },
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 4000,
        "lookaheadPodMemKib": 16777216,
        "minTargetNodesCpu": 1
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 4000,
							LookaheadPodMemKib:   16 * size.GiB / size.KiB,
							MinTargetNodesCPU:    1,
						},
						{
							NumLookaheadPods:  0,
							MinTargetNodesCPU: 0,
						},
					},
					NewClusterTier: &Tier{
						NumLookaheadPods:     3,
						LookaheadPodMilliCPU: 6000,
						LookaheadPodMemKib:   20 * size.GiB / size.KiB,
						MinTargetNodesCPU:    1,
					},
					NewClusterMaxAgeHours: 24,
				},
				MinCaVersion: "v1.2.3",
				Status:       Enabled,
			},
			wantErr: false,
		},
		{
			desc: "status set to enabled with invalid strategy (empty tiers)",
			jsonStr: `
{
  "tieredStrategy": {
    "tiers": []
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{},
				},
				MinCaVersion: "v1.2.3",
				Status:       Enabled,
			},
			wantErr: true,
		},
		{
			desc: "status set to enabled with invalid strategy (nil tiers array)",
			jsonStr: `
{
  "tieredStrategy": {},
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{},
				},
				MinCaVersion: "v1.2.3",
				Status:       Enabled,
			},
			wantErr: true,
		},
		{
			desc: "status set to enabled with invalid strategy (nil tieredStrategy)",
			jsonStr: `
{
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{},
				},
				MinCaVersion: "v1.2.3",
				Status:       Enabled,
			},
			wantErr: true,
		},
		{
			desc: "status set to enabled with newClusterTier but missing newClusterMaxAgeHours",
			jsonStr: `
{
  "tieredStrategy": {
    "newClusterTier": {
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520,
      "minTargetNodesCpu": 1
    },
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 4000,
        "lookaheadPodMemKib": 16777216,
        "minTargetNodesCpu": 1
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{},
			wantErr: true,
		},
		{
			desc: "status set to enabled with newClusterTier and non-positive newClusterMaxAgeHours",
			jsonStr: `
{
  "tieredStrategy": {
    "newClusterMaxAgeHours": 0,
    "newClusterTier": {
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520,
      "minTargetNodesCpu": 1
    },
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 4000,
        "lookaheadPodMemKib": 16777216,
        "minTargetNodesCpu": 1
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{},
			wantErr: true,
		},
		{
			desc: "status set to enabled with newClusterTier and negative newClusterMaxAgeHours",
			jsonStr: `
{
  "tieredStrategy": {
    "newClusterMaxAgeHours": -5,
    "newClusterTier": {
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520,
      "minTargetNodesCpu": 1
    },
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 4000,
        "lookaheadPodMemKib": 16777216,
        "minTargetNodesCpu": 1
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{},
			wantErr: true,
		},
		{
			desc: "status set to enabled with newClusterMaxAgeHours but nil newClusterTier",
			jsonStr: `
{
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "tiers": [
      {
        "numLookaheadPods": 1,
        "lookaheadPodMilliCpu": 4000,
        "lookaheadPodMemKib": 16777216,
        "minTargetNodesCpu": 1
      }
    ]
  },
  "minCaVersion": "v1.2.3",
  "status": "STATUS_ENABLED"
}
`,
			wantLps: LookaheadPodStrategy{},
			wantErr: true,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			lps, err := ParsePodStrategy(tc.jsonStr)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.wantLps, lps)
		})
	}
}

func TestParseActivityAwareConfig(t *testing.T) {
	baseTier := Tier{
		NumLookaheadPods:     3,
		LookaheadPodMilliCPU: 6000,
		LookaheadPodMemKib:   20 * size.GiB / size.KiB,
		MinTargetNodesCPU:    0,
	}
	newClusterTier := Tier{
		NumLookaheadPods:     3,
		LookaheadPodMilliCPU: 6000,
		LookaheadPodMemKib:   20 * size.GiB / size.KiB,
		MinTargetNodesCPU:    1,
	}

	for _, tc := range []struct {
		desc    string
		jsonStr string
		wantLps LookaheadPodStrategy
		wantErr bool
	}{
		{
			desc: "valid full V3 config",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "minCaVersion": "v1.2.3",
  "activityAwareConfig": {
    "enabled": true,
    "activityThresholdMilliCpu": 3000,
    "cpuBaselineSmoothingMinutes": 30,
    "heartbeatIntervalMinutes": 15,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.67},
      {"inactivityHours": 72, "multiplier": 0.33},
      {"inactivityHours": 144, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {
      "minTargetNodesCpu": 1,
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520
    },
    "tiers": [
      {
        "minTargetNodesCpu": 0,
        "numLookaheadPods": 3,
        "lookaheadPodMilliCpu": 6000,
        "lookaheadPodMemKib": 20971520
      }
    ]
  }
}
`,
			wantLps: LookaheadPodStrategy{
				Status:       Enabled,
				MinCaVersion: "v1.2.3",
				ActivityAwareConfig: &ActivityAwareConfig{
					Enabled:                     true,
					ActivityThresholdMilliCPU:   3000,
					CPUBaselineSmoothingMinutes: 30,
					HeartbeatIntervalMinutes:    15,
					DecayStages: []DecayStage{
						{InactivityHours: 24, Multiplier: 0.67},
						{InactivityHours: 72, Multiplier: 0.33},
						{InactivityHours: 144, Multiplier: 0.0},
					},
				},
				TieredStrategy: &TieredStrategy{
					NewClusterMaxAgeHours: 24,
					NewClusterTier:        &newClusterTier,
					Tiers:                 []Tier{baseTier},
				},
			},
		},
		{
			desc: "valid V3 config applies defaults for omitted fields",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 1, "multiplier": 0.75},
      {"inactivityHours": 2, "multiplier": 0.5},
      {"inactivityHours": 3, "multiplier": 0.25},
      {"inactivityHours": 4, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {
      "minTargetNodesCpu": 1,
      "numLookaheadPods": 3,
      "lookaheadPodMilliCpu": 6000,
      "lookaheadPodMemKib": 20971520
    },
    "tiers": [
      {
        "minTargetNodesCpu": 0,
        "numLookaheadPods": 3,
        "lookaheadPodMilliCpu": 6000,
        "lookaheadPodMemKib": 20971520
      }
    ]
  }
}
`,
			wantLps: LookaheadPodStrategy{
				Status: Enabled,
				ActivityAwareConfig: &ActivityAwareConfig{
					Enabled:                     true,
					ActivityThresholdMilliCPU:   DefaultActivityThresholdMilliCPU,
					CPUBaselineSmoothingMinutes: DefaultCPUBaselineSmoothingMinutes,
					HeartbeatIntervalMinutes:    DefaultHeartbeatIntervalMinutes,
					DecayStages: []DecayStage{
						{InactivityHours: 1, Multiplier: 0.75},
						{InactivityHours: 2, Multiplier: 0.5},
						{InactivityHours: 3, Multiplier: 0.25},
						{InactivityHours: 4, Multiplier: 0.0},
					},
				},
				TieredStrategy: &TieredStrategy{
					NewClusterMaxAgeHours: 24,
					NewClusterTier:        &newClusterTier,
					Tiers:                 []Tier{baseTier},
				},
			},
		},
		{
			desc: "valid V3 config with activityAwareConfig disabled skips stage validation",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": false
  },
  "tieredStrategy": {
    "tiers": [
      {
        "minTargetNodesCpu": 0,
        "numLookaheadPods": 3,
        "lookaheadPodMilliCpu": 6000,
        "lookaheadPodMemKib": 20971520
      }
    ]
  }
}
`,
			wantLps: LookaheadPodStrategy{
				Status: Enabled,
				ActivityAwareConfig: &ActivityAwareConfig{
					Enabled: false,
				},
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{baseTier},
				},
			},
		},
		{
			desc: "disabled strategy with enabled activityAwareConfig skips defaults and validation",
			jsonStr: `
{
  "status": "STATUS_DISABLED",
  "activityAwareConfig": {
    "enabled": true
  }
}
`,
			wantLps: LookaheadPodStrategy{
				Status: Disabled,
				ActivityAwareConfig: &ActivityAwareConfig{
					Enabled: true,
				},
			},
		},
		{
			desc: "invalid when activityAwareConfig disabled with newClusterMaxAgeHours and no newClusterTier",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": false
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid when enabled with newClusterMaxAgeHours and no newClusterTier",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "tiers": [
      {
        "minTargetNodesCpu": 0,
        "numLookaheadPods": 3,
        "lookaheadPodMilliCpu": 6000,
        "lookaheadPodMemKib": 20971520
      }
    ]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "valid when enabled without newClusterTier or newClusterMaxAgeHours",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "tiers": [
      {
        "minTargetNodesCpu": 0,
        "numLookaheadPods": 3,
        "lookaheadPodMilliCpu": 6000,
        "lookaheadPodMemKib": 20971520
      }
    ]
  }
}
`,
			wantLps: LookaheadPodStrategy{
				Status: Enabled,
				ActivityAwareConfig: &ActivityAwareConfig{
					Enabled:                     true,
					ActivityThresholdMilliCPU:   DefaultActivityThresholdMilliCPU,
					CPUBaselineSmoothingMinutes: DefaultCPUBaselineSmoothingMinutes,
					HeartbeatIntervalMinutes:    DefaultHeartbeatIntervalMinutes,
					DecayStages: []DecayStage{
						{InactivityHours: 24, Multiplier: 0.0},
					},
				},
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{baseTier},
				},
			},
		},
		{
			desc: "invalid when enabled with negative heartbeatIntervalMinutes",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "heartbeatIntervalMinutes": -5,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "tiers": [
      {"minTargetNodesCpu": 0, "numLookaheadPods": 1}
    ]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid when first decayStage inactivityHours is less than heartbeatIntervalMinutes",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "heartbeatIntervalMinutes": 90,
    "decayStages": [
      {"inactivityHours": 1, "multiplier": 0.5}
    ]
  },
  "tieredStrategy": {
    "tiers": [
      {"minTargetNodesCpu": 0, "numLookaheadPods": 1}
    ]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid when consecutive decayStages inactivityHours gap is less than heartbeatIntervalMinutes",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "heartbeatIntervalMinutes": 90,
    "decayStages": [
      {"inactivityHours": 2, "multiplier": 0.67},
      {"inactivityHours": 3, "multiplier": 0.33}
    ]
  },
  "tieredStrategy": {
    "tiers": [
      {"minTargetNodesCpu": 0, "numLookaheadPods": 1}
    ]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid when enabled with negative newClusterMaxAgeHours",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.0}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": -1,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid when enabled with empty decayStages",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": []
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid negative activityThresholdMilliCpu",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "activityThresholdMilliCpu": -100,
    "decayStages": [{"inactivityHours": 24, "multiplier": 0.5}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid negative cpuBaselineSmoothingMinutes",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "cpuBaselineSmoothingMinutes": -5,
    "decayStages": [{"inactivityHours": 24, "multiplier": 0.5}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid zero inactivityHours",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [{"inactivityHours": 0, "multiplier": 0.5}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid equal inactivityHours across stages",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.67},
      {"inactivityHours": 24, "multiplier": 0.33}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid decreasing inactivityHours across stages",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 48, "multiplier": 0.67},
      {"inactivityHours": 24, "multiplier": 0.33}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid multiplier below 0",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [{"inactivityHours": 24, "multiplier": -0.1}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid multiplier equal to 1",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [{"inactivityHours": 24, "multiplier": 1.0}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid multiplier above 1",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [{"inactivityHours": 24, "multiplier": 1.1}]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid equal multiplier across stages",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.67},
      {"inactivityHours": 72, "multiplier": 0.67}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
		{
			desc: "invalid increasing multiplier across stages",
			jsonStr: `
{
  "status": "STATUS_ENABLED",
  "activityAwareConfig": {
    "enabled": true,
    "decayStages": [
      {"inactivityHours": 24, "multiplier": 0.33},
      {"inactivityHours": 72, "multiplier": 0.67}
    ]
  },
  "tieredStrategy": {
    "newClusterMaxAgeHours": 24,
    "newClusterTier": {"minTargetNodesCpu": 1, "numLookaheadPods": 1},
    "tiers": [{"minTargetNodesCpu": 0, "numLookaheadPods": 1}]
  }
}
`,
			wantErr: true,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			lps, err := ParsePodStrategy(tc.jsonStr)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.wantLps, lps)
		})
	}
}

func TestSelectTier(t *testing.T) {
	for _, tc := range []struct {
		desc            string
		lps             LookaheadPodStrategy
		targetNodesCpus int
		wantTier        Tier
		wantOK          bool
	}{
		{
			desc:   "calling SelectTiers on LPS with nil tiered strategy",
			lps:    LookaheadPodStrategy{},
			wantOK: false,
		},
		{
			desc: "LPS with no tiers defined",
			lps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{},
				},
			},
			wantOK: false,
		},
		{
			desc: "Selects small tier",
			lps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 32000,
							LookaheadPodMemKib:   128 * size.GiB / size.KiB,
							MinTargetNodesCPU:    400,
						},
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 8000,
							LookaheadPodMemKib:   32 * size.GiB / size.KiB,
							MinTargetNodesCPU:    0,
						},
					},
				},
			},
			targetNodesCpus: 100,
			wantTier: Tier{
				NumLookaheadPods:     1,
				LookaheadPodMilliCPU: 8000,
				LookaheadPodMemKib:   32 * size.GiB / size.KiB,
				MinTargetNodesCPU:    0,
			},
			wantOK: true,
		},
		{
			desc: "Selects large tier",
			lps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 32000,
							LookaheadPodMemKib:   128 * size.GiB / size.KiB,
							MinTargetNodesCPU:    400,
						},
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 8000,
							LookaheadPodMemKib:   32 * size.GiB / size.KiB,
							MinTargetNodesCPU:    0,
						},
					},
				},
			},
			targetNodesCpus: 500,
			wantTier: Tier{
				NumLookaheadPods:     1,
				LookaheadPodMilliCPU: 32000,
				LookaheadPodMemKib:   128 * size.GiB / size.KiB,
				MinTargetNodesCPU:    400,
			},
			wantOK: true,
		},
		{
			desc: "no matching tier",
			lps: LookaheadPodStrategy{
				TieredStrategy: &TieredStrategy{
					Tiers: []Tier{
						{
							NumLookaheadPods:     1,
							LookaheadPodMilliCPU: 8000,
							LookaheadPodMemKib:   32 * size.GiB / size.KiB,
							MinTargetNodesCPU:    100, // No strategy is defined for clusters with fewer than 100 cpus.
						},
					},
				},
			},
			targetNodesCpus: 0,
			wantOK:          false,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			tier, ok := tc.lps.TieredStrategy.GetTier(tc.targetNodesCpus, 0)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.wantTier, tier)
		})
	}
}

func TestGetTierNewClusterTier(t *testing.T) {
	newClusterTier := Tier{
		NumLookaheadPods:     3,
		LookaheadPodMilliCPU: 6000,
		LookaheadPodMemKib:   20 * size.GiB / size.KiB,
		MinTargetNodesCPU:    1,
	}
	regularTier := Tier{
		NumLookaheadPods:     1,
		LookaheadPodMilliCPU: 4000,
		LookaheadPodMemKib:   16 * size.GiB / size.KiB,
		MinTargetNodesCPU:    1,
	}
	emptyTier := Tier{NumLookaheadPods: 0, MinTargetNodesCPU: 0}
	tiers := []Tier{regularTier, emptyTier}
	tieredStrategy := &TieredStrategy{
		Tiers:                 tiers,
		NewClusterTier:        &newClusterTier,
		NewClusterMaxAgeHours: 24,
	}

	for _, tc := range []struct {
		desc            string
		tieredStrategy  *TieredStrategy
		clusterAge      time.Duration
		targetNodesCPUs int
		want            Tier
	}{
		{
			desc:            "new cluster uses new cluster tier",
			tieredStrategy:  tieredStrategy,
			clusterAge:      time.Hour,
			targetNodesCPUs: 2,
			want:            newClusterTier,
		},
		{
			desc:            "negative cluster age due to clock skew uses new cluster tier",
			tieredStrategy:  tieredStrategy,
			clusterAge:      -2 * time.Minute,
			targetNodesCPUs: 2,
			want:            newClusterTier,
		},
		{
			desc:            "new cluster at new cluster tier min target nodes cpu uses new cluster tier",
			tieredStrategy:  tieredStrategy,
			clusterAge:      time.Hour,
			targetNodesCPUs: 1,
			want:            newClusterTier,
		},
		{
			desc:            "new cluster below new cluster tier min target nodes cpu uses regular tiers",
			tieredStrategy:  tieredStrategy,
			clusterAge:      time.Hour,
			targetNodesCPUs: 0,
			want:            emptyTier,
		},
		{
			desc:            "cluster exactly at max age uses regular tiers",
			tieredStrategy:  tieredStrategy,
			clusterAge:      24 * time.Hour,
			targetNodesCPUs: 2,
			want:            regularTier,
		},
		{
			desc:            "mature cluster uses regular tiers",
			tieredStrategy:  tieredStrategy,
			clusterAge:      48 * time.Hour,
			targetNodesCPUs: 2,
			want:            regularTier,
		},
		{
			desc:            "mature cluster at regular tier min target nodes cpu uses regular tiers",
			tieredStrategy:  tieredStrategy,
			clusterAge:      48 * time.Hour,
			targetNodesCPUs: 1,
			want:            regularTier,
		},
		{
			desc:            "new cluster without new cluster tier uses regular tiers",
			tieredStrategy:  &TieredStrategy{Tiers: tiers},
			clusterAge:      time.Hour,
			targetNodesCPUs: 2,
			want:            regularTier,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			got, ok := tc.tieredStrategy.GetTier(tc.targetNodesCPUs, tc.clusterAge)
			assert.True(t, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestTieredStrategyIsNewCluster(t *testing.T) {
	for _, tc := range []struct {
		desc       string
		ts         *TieredStrategy
		clusterAge time.Duration
		want       bool
	}{
		{
			desc:       "nil tiered strategy",
			ts:         nil,
			clusterAge: time.Hour,
			want:       false,
		},
		{
			desc:       "zero newClusterMaxAgeHours",
			ts:         &TieredStrategy{NewClusterMaxAgeHours: 0},
			clusterAge: time.Hour,
			want:       false,
		},
		{
			desc:       "strictly younger than max age",
			ts:         &TieredStrategy{NewClusterMaxAgeHours: 24},
			clusterAge: 24*time.Hour - time.Second,
			want:       true,
		},
		{
			desc:       "at exact max age boundary",
			ts:         &TieredStrategy{NewClusterMaxAgeHours: 24},
			clusterAge: 24 * time.Hour,
			want:       false,
		},
		{
			desc:       "older than max age",
			ts:         &TieredStrategy{NewClusterMaxAgeHours: 24},
			clusterAge: 48 * time.Hour,
			want:       false,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			if got := tc.ts.IsNewCluster(tc.clusterAge); got != tc.want {
				t.Errorf("IsNewCluster(%v) [%s] = %v, want %v", tc.clusterAge, tc.desc, got, tc.want)
			}
		})
	}
}

func TestHasTieredStrategy(t *testing.T) {
	for _, tc := range []struct {
		desc string
		lps  *LookaheadPodStrategy
		want bool
	}{
		{
			desc: "nil strategy",
			lps:  nil,
			want: false,
		},
		{
			desc: "no tiered strategy",
			lps:  &LookaheadPodStrategy{},
			want: false,
		},
		{
			desc: "has tiered strategy",
			lps:  &LookaheadPodStrategy{TieredStrategy: &TieredStrategy{}},
			want: true,
		},
	} {

		t.Run(tc.desc, func(t *testing.T) {
			got := tc.lps.HasTieredStrategy()
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestHasActivityAwareConfig(t *testing.T) {
	for _, tc := range []struct {
		desc string
		lps  *LookaheadPodStrategy
		want bool
	}{
		{
			desc: "nil strategy",
			lps:  nil,
			want: false,
		},
		{
			desc: "nil activity aware config",
			lps:  &LookaheadPodStrategy{Status: Enabled},
			want: false,
		},
		{
			desc: "disabled activity aware config",
			lps:  &LookaheadPodStrategy{Status: Enabled, ActivityAwareConfig: &ActivityAwareConfig{Enabled: false}},
			want: false,
		},
		{
			desc: "disabled strategy with enabled activity aware config",
			lps:  &LookaheadPodStrategy{Status: Disabled, ActivityAwareConfig: &ActivityAwareConfig{Enabled: true}},
			want: false,
		},
		{
			desc: "unspecified strategy with enabled activity aware config",
			lps:  &LookaheadPodStrategy{Status: Unspecified, ActivityAwareConfig: &ActivityAwareConfig{Enabled: true}},
			want: false,
		},
		{
			desc: "enabled strategy with enabled activity aware config",
			lps:  &LookaheadPodStrategy{Status: Enabled, ActivityAwareConfig: &ActivityAwareConfig{Enabled: true}},
			want: true,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.lps.HasActivityAwareConfig())
		})
	}
}
