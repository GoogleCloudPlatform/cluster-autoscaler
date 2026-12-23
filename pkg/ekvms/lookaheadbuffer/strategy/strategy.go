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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	klog "k8s.io/klog/v2"
)

type Status string

const (
	Unspecified Status = "STATUS_UNSPECIFIED"
	Enabled     Status = "STATUS_ENABLED"
	Disabled    Status = "STATUS_DISABLED"

	// DefaultActivityThresholdMilliCPU is the default minimum CPU request increase (in milliCPU)
	// required to treat a workload separation as active via Signal 2.
	DefaultActivityThresholdMilliCPU = 2000
	// DefaultCPUBaselineSmoothingMinutes is the default smoothing window length for lowering the
	// Signal 2 CPU baseline after a scale-down.
	DefaultCPUBaselineSmoothingMinutes = 15
	// DefaultHeartbeatIntervalMinutes is the default interval between periodic ConfigMap state
	// writes used to persist lookahead activity state across CA restarts.
	DefaultHeartbeatIntervalMinutes = 60
)

// ActivityAwareConfig configures activity-aware decay of the lookahead buffer.
// See go/gke-ek-lookahead-activity-awareness.
type ActivityAwareConfig struct {
	Enabled                     bool `json:"enabled"`
	ActivityThresholdMilliCPU   int  `json:"activityThresholdMilliCpu,omitempty"`
	CPUBaselineSmoothingMinutes int  `json:"cpuBaselineSmoothingMinutes,omitempty"`
	HeartbeatIntervalMinutes    int  `json:"heartbeatIntervalMinutes,omitempty"`
	// DecayStages defines the inactivity decay progression (Stage 1..N; Stage 0 is implicitly 100%).
	// InactivityHours must be strictly increasing, and multipliers must be strictly decreasing in [0.0, 1.0).
	DecayStages []DecayStage `json:"decayStages,omitempty"`
}

// DecayStage defines an inactivity threshold and the corresponding lookahead capacity multiplier.
type DecayStage struct {
	InactivityHours int     `json:"inactivityHours"`
	Multiplier      float64 `json:"multiplier"`
}

type TieredStrategy struct {
	Tiers                 []Tier `json:"tiers"`
	NewClusterTier        *Tier  `json:"newClusterTier,omitempty"`
	NewClusterMaxAgeHours int    `json:"newClusterMaxAgeHours,omitempty"`
}

type Tier struct {
	NumLookaheadPods       int `json:"numLookaheadPods"`
	LookaheadPodPercentage int `json:"lookaheadPodPercentage"`
	MaxLookaheadCPU        int `json:"maxLookaheadCpu"`
	LookaheadPodMilliCPU   int `json:"lookaheadPodMilliCpu"`
	LookaheadPodMemKib     int `json:"lookaheadPodMemKib"`
	MinTargetNodesCPU      int `json:"minTargetNodesCpu"`
}

type LookaheadPodStrategy struct {
	Status              Status               `json:"status,omitempty"`
	MinCaVersion        string               `json:"minCaVersion,omitempty"`
	TieredStrategy      *TieredStrategy      `json:"tieredStrategy"`
	ActivityAwareConfig *ActivityAwareConfig `json:"activityAwareConfig,omitempty"`
}

// ParsePodStrategy reads YAML configuration from a string
func ParsePodStrategy(s string) (LookaheadPodStrategy, error) {
	lps := LookaheadPodStrategy{}

	// when experiment is enabled but filtered out by some criteria empty string is passed
	// it can cause parsing errors
	if len(s) == 0 {
		s = "{}"
	}

	err := json.Unmarshal([]byte(s), &lps)
	if err != nil {
		return lps, fmt.Errorf("parsing LookaheadPodStrategy from a JSON string failed: %v", err)
	}

	if lps.TieredStrategy != nil {
		// Sort tiers in descending order.
		sort.Slice(lps.TieredStrategy.Tiers, func(i, j int) bool {
			return lps.TieredStrategy.Tiers[i].MinTargetNodesCPU > lps.TieredStrategy.Tiers[j].MinTargetNodesCPU
		})
	}

	if lps.Status == "" {
		lps.Status = Unspecified
	}

	if lps.HasActivityAwareConfig() {
		lps.ActivityAwareConfig.applyDefaults()
	}

	if err := lps.validate(); err != nil {
		return lps, fmt.Errorf("LookaheadPodStrategy is not valid: %v", err)
	}

	return lps, nil
}

func (c *ActivityAwareConfig) applyDefaults() {
	if c.ActivityThresholdMilliCPU == 0 {
		c.ActivityThresholdMilliCPU = DefaultActivityThresholdMilliCPU
	}
	if c.CPUBaselineSmoothingMinutes == 0 {
		c.CPUBaselineSmoothingMinutes = DefaultCPUBaselineSmoothingMinutes
	}
	if c.HeartbeatIntervalMinutes == 0 {
		c.HeartbeatIntervalMinutes = DefaultHeartbeatIntervalMinutes
	}
}

func (lps *LookaheadPodStrategy) validate() error {
	if lps.Status != Enabled {
		return nil
	}
	if lps.TieredStrategy == nil {
		return errors.New("tiered strategy found nil")
	}
	if len(lps.TieredStrategy.Tiers) == 0 {
		return errors.New("tiered strategy defines no tiers")
	}
	if lps.TieredStrategy.NewClusterTier != nil && lps.TieredStrategy.NewClusterMaxAgeHours <= 0 {
		return errors.New("newClusterTier requires a positive newClusterMaxAgeHours")
	}
	if lps.TieredStrategy.NewClusterTier == nil && lps.TieredStrategy.NewClusterMaxAgeHours != 0 {
		return errors.New("newClusterMaxAgeHours cannot be set without newClusterTier")
	}
	// Activity-aware lookahead does not require newClusterTier or newClusterMaxAgeHours: when
	// omitted, Signal 3 (new-cluster grace period) is simply inactive.
	if lps.HasActivityAwareConfig() {
		if err := lps.ActivityAwareConfig.validate(); err != nil {
			return fmt.Errorf("invalid activityAwareConfig: %v", err)
		}
	}

	return nil
}

func (c *ActivityAwareConfig) validate() error {
	if c.ActivityThresholdMilliCPU <= 0 {
		return errors.New("activityThresholdMilliCpu must be positive")
	}
	if c.CPUBaselineSmoothingMinutes <= 0 {
		return errors.New("cpuBaselineSmoothingMinutes must be positive")
	}
	if c.HeartbeatIntervalMinutes <= 0 {
		return errors.New("heartbeatIntervalMinutes must be positive")
	}
	if len(c.DecayStages) == 0 {
		return errors.New("decayStages must not be empty when activityAwareConfig is enabled")
	}
	heartbeatInterval := time.Duration(c.HeartbeatIntervalMinutes) * time.Minute
	for i, stage := range c.DecayStages {
		if stage.InactivityHours <= 0 {
			return fmt.Errorf("decayStages[%d].inactivityHours must be positive, got %d", i, stage.InactivityHours)
		}
		if math.IsNaN(stage.Multiplier) || stage.Multiplier < 0.0 || stage.Multiplier >= 1.0 {
			return fmt.Errorf("decayStages[%d].multiplier must be in [0.0, 1.0), got %v", i, stage.Multiplier)
		}
		if i == 0 {
			if time.Duration(stage.InactivityHours)*time.Hour < heartbeatInterval {
				return fmt.Errorf("decayStages[0].inactivityHours (%dh) must be at least heartbeatIntervalMinutes (%dm)", stage.InactivityHours, c.HeartbeatIntervalMinutes)
			}
			continue
		}
		prev := c.DecayStages[i-1]
		if stage.InactivityHours <= prev.InactivityHours {
			return fmt.Errorf("decayStages[%d].inactivityHours (%d) must be strictly greater than previous stage (%d)", i, stage.InactivityHours, prev.InactivityHours)
		}
		if time.Duration(stage.InactivityHours-prev.InactivityHours)*time.Hour < heartbeatInterval {
			return fmt.Errorf("decayStages[%d].inactivityHours gap (%dh) must be at least heartbeatIntervalMinutes (%dm)", i, stage.InactivityHours-prev.InactivityHours, c.HeartbeatIntervalMinutes)
		}
		if stage.Multiplier >= prev.Multiplier {
			return fmt.Errorf("decayStages[%d].multiplier (%v) must be strictly less than previous stage (%v)", i, stage.Multiplier, prev.Multiplier)
		}
	}
	return nil
}

// HasActivityAwareConfig returns true if LPS is enabled and has an enabled activity-aware
// configuration. Safe to call on nil LPS.
func (lps *LookaheadPodStrategy) HasActivityAwareConfig() bool {
	return lps != nil && lps.Status == Enabled && lps.ActivityAwareConfig != nil && lps.ActivityAwareConfig.Enabled
}

// HasTieredStrategy returns if LPS uses a tiered strategy. Safe to call on nil LPS.
func (lps *LookaheadPodStrategy) HasTieredStrategy() bool {
	if lps == nil {
		return false
	}
	if lps.TieredStrategy != nil {
		return true
	}
	return false
}

// IsNewCluster reports whether clusterAge is strictly within NewClusterMaxAgeHours.
func (ts *TieredStrategy) IsNewCluster(clusterAge time.Duration) bool {
	if ts == nil || ts.NewClusterMaxAgeHours <= 0 {
		return false
	}
	return clusterAge < time.Duration(ts.NewClusterMaxAgeHours)*time.Hour
}

// GetTier returns NewClusterTier if clusterAge is less than NewClusterMaxAgeHours and totalCores >=
// its MinTargetNodesCPU. Otherwise, it returns the largest tier with MinTargetNodesCPU <= totalCores;
// tiers are assumed sorted in descending order. Returns false if ts is nil or no tier matches.
func (ts *TieredStrategy) GetTier(totalCores int, clusterAge time.Duration) (Tier, bool) {
	if ts == nil {
		return Tier{}, false
	}
	if ts.NewClusterTier != nil && ts.IsNewCluster(clusterAge) && totalCores >= ts.NewClusterTier.MinTargetNodesCPU {
		klog.V(4).Infof("Using new-cluster lookahead tier: cluster age %v < %v", clusterAge, time.Duration(ts.NewClusterMaxAgeHours)*time.Hour)
		return *ts.NewClusterTier, true
	}
	for _, tier := range ts.Tiers {
		if totalCores >= tier.MinTargetNodesCPU {
			return tier, true
		}
	}
	klog.V(4).Infof("No matching lookahead tier found for %d cores", totalCores)
	return Tier{}, false
}
