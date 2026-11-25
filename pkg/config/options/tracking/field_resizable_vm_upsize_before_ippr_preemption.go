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

package tracking

import (
	"fmt"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	internalopts "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
)

// resizePreemptionGateDefaultOnVersion is the first Kubernetes minor version
// where the InPlacePodVerticalScalingSchedulerPreemption feature gate is on by
// default.
var resizePreemptionGateDefaultOnVersion = version.MinorVersion{1, 38}

var resizableVmUpsizeBeforeIpprPreemptionEnabledField = trackedField{
	name: "ResizableVmUpsizeBeforeIpprPreemptionEnabled",
	valueEqual: func(optsA, optsB internalopts.AutoscalingOptions) bool {
		return optsA.ResizableVmUpsizeBeforeIpprPreemptionEnabled == optsB.ResizableVmUpsizeBeforeIpprPreemptionEnabled
	},
	getValueStr: func(opts internalopts.AutoscalingOptions) string {
		return fmt.Sprintf("%v", opts.ResizableVmUpsizeBeforeIpprPreemptionEnabled)
	},
	setValueFromClusterProto: func(optsFromFlags internalopts.AutoscalingOptions, experimentsManager experiments.Manager, cluster gkeclient.Cluster, optsToModify *internalopts.AutoscalingOptions) error {
		gateEnabled, err := resizePreemptionGateEnabled(cluster)
		if err != nil {
			optsToModify.ResizableVmUpsizeBeforeIpprPreemptionEnabled = false
			return err
		}
		enabled := experimentsManager.EvaluateBoolFlagOrFailsafe(experiments.ResizableVmUpsizeBeforeIpprPreemptionEnabledFlag, true)
		currentVersionSupported := experimentsManager.EvaluateMinimumVersionFlagOrFailsafe(experiments.ResizableVmUpsizeBeforeIpprPreemptionMinCAVersionFlag, false)

		// CA only resizes VMs when the resizable VM fixer is enabled. Without
		// it, holding off IPPR preemption could leave deferred resizes stuck
		// with nothing making room.
		optsToModify.ResizableVmUpsizeBeforeIpprPreemptionEnabled = optsFromFlags.EkvmsFixerEnabled && gateEnabled && enabled && currentVersionSupported
		return nil
	},
	caRestartNeededOnValueChange: false,
}

// resizePreemptionGateEnabled reports whether the
// InPlacePodVerticalScalingSchedulerPreemption feature gate, which
// node.spec.podPreemptionPolicy requires, is expected to be on. Alpha clusters
// enable all alpha gates; otherwise the gate is on by default from 1.38. During
// a "safer" upgrade the API server behaves like EmulatedClusterVersion, so that
// version wins.
func resizePreemptionGateEnabled(cluster gkeclient.Cluster) (bool, error) {
	if cluster.KubernetesAlphaEnabled {
		return true, nil
	}
	if cluster.EmulatedClusterVersion != "" {
		mv, err := version.MinorVersionFromString(cluster.EmulatedClusterVersion)
		if err != nil {
			return false, fmt.Errorf("parsing emulatedClusterVersion %q: %v", cluster.EmulatedClusterVersion, err)
		}
		return !mv.LessThan(resizePreemptionGateDefaultOnVersion), nil
	}
	if cluster.ClusterVersion == "" {
		return false, nil
	}
	v, err := version.FromString(cluster.ClusterVersion)
	if err != nil {
		return false, fmt.Errorf("parsing clusterVersion %q: %v", cluster.ClusterVersion, err)
	}
	return !v.MinorVersion().LessThan(resizePreemptionGateDefaultOnVersion), nil
}
