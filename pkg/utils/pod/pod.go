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

package pod

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	resourcehelper "k8s.io/component-helpers/resource"
	podv1 "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/kubernetes/pkg/features"
)

// PodRequests calculates Pod requests using a common resource helper shared with the scheduler
// TODO(b/393348297): replace with CA OSS utils/pod.PodRequests once vendored CA also forwards
// InPlacePodLevelResourcesVerticalScaling (https://github.com/kubernetes-sigs/cluster-autoscaler/pull/356,
// b/596967586); PR #8049 alone omits this gate.
func PodRequests(pod *v1.Pod) v1.ResourceList {
	podLevelResourcesEnabled := utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResources)
	inPlacePodLevelResourcesVerticalScalingEnabled := utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodLevelResourcesVerticalScaling)

	return resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{
		UseStatusResources: true,
		InPlacePodLevelResourcesVerticalScalingEnabled: inPlacePodLevelResourcesVerticalScalingEnabled,
		SkipPodLevelResources:                          !podLevelResourcesEnabled,
	})
}

type PodKey struct {
	UID  types.UID
	Name string
}

// GetMissingPods returns pods that were in the before slice but are missing from the after slice.
func GetMissingPods(before, after []*v1.Pod) []*v1.Pod {
	schedulable := []*v1.Pod{}
	afterKeys := make(map[PodKey]struct{}, len(after))

	for _, pod := range after {
		key := PodKey{UID: pod.UID, Name: pod.Name}
		afterKeys[key] = struct{}{}
	}

	for _, pod := range before {
		key := PodKey{UID: pod.UID, Name: pod.Name}
		if _, found := afterKeys[key]; !found {
			schedulable = append(schedulable, pod)
		}
	}
	return schedulable
}

// IsSchedulingGated reports whether an unscheduled, non-terminating pod is gated
// or still carries Reason: SchedulingGated before kube-scheduler updates it.
func IsSchedulingGated(pod *v1.Pod) bool {
	if pod == nil || pod.Spec.NodeName != "" || pod.DeletionTimestamp != nil {
		return false
	}
	if len(pod.Spec.SchedulingGates) > 0 {
		return true
	}
	_, condition := podv1.GetPodCondition(&pod.Status, v1.PodScheduled)
	return condition != nil && condition.Status == v1.ConditionFalse && condition.Reason == v1.PodReasonSchedulingGated
}
