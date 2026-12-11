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

package noscaledown

import (
	"time"

	gke_labels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	vistypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/visibility/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
)

// NoScaleDown describes an interface used to obtain information about the reasons behind a lack of scale-down.
type NoScaleDown interface {
	GetNewReasons(scaleDownStatus *vistypes.ScaleDownStatus, now time.Time) *Reasons
	MarkReasonsReported(reasons *Reasons, reportTime time.Time)
}

type throttledNoScaleDown struct {
	recentlyReportedReasons *reasonsReportTracker
}

// MarkReasonsReported is used to indicate that the specified reasons were reported to the user.
func (ns *throttledNoScaleDown) MarkReasonsReported(reasons *Reasons, reportTime time.Time) {
	ns.recentlyReportedReasons.markReported(reasons, reportTime)
}

// GetNewReasons returns reasons that should be reported to the user in the current autoscaling iteration.
func (ns *throttledNoScaleDown) GetNewReasons(scaleDownStatus *vistypes.ScaleDownStatus, now time.Time) *Reasons {
	// Garbage collect old entries.
	ns.recentlyReportedReasons.removeOld(now)

	unremovableReasons := ns.computeUnremovableNodes(scaleDownStatus)
	if len(unremovableReasons) == 0 {
		// If there are no meaningful (e.g. underutilized/scale-down disabled annotation etc.) unremovable nodes, don't provide any reasons, they won't make sense anyway.
		return &Reasons{}
	}

	allCurrentReasons := &Reasons{
		TopLevel:         ns.computeTopLevel(scaleDownStatus.Result),
		UnremovableNodes: unremovableReasons,
	}
	return ns.recentlyReportedReasons.filterOutAlreadyTrackedReasons(allCurrentReasons, now)
}

func (ns *throttledNoScaleDown) computeTopLevel(result status.ScaleDownResult) *vistypes.Message {
	switch result {
	case status.ScaleDownError:
		return vistypes.NewNoScaleDownUnexpectedErrorMsg()
	case status.ScaleDownInCooldown:
		return vistypes.NewNoScaleDownInBackoffMsg()
	case status.ScaleDownInProgress:
		return vistypes.NewNoScaleDownInProgressMsg()
	case status.ScaleDownNotTried:
		return vistypes.NewNoScaleDownNotTriedMsg()
	default:
		return nil
	}
}

func (ns *throttledNoScaleDown) computeUnremovableNodes(scaleDownStatus *vistypes.ScaleDownStatus) []*vistypes.NodeExplanation {
	var result []*vistypes.NodeExplanation

	for _, unremovableNode := range scaleDownStatus.UnremovableNodes {
		reasonMsg := ns.computeNodeReasonMsg(unremovableNode)
		if reasonMsg == nil {
			continue
		}

		result = append(result, &vistypes.NodeExplanation{Node: unremovableNode.Node, Reason: reasonMsg})
	}

	return result
}

func (ns *throttledNoScaleDown) computeNodeReasonMsg(unremovableNode *vistypes.UnremovableNode) *vistypes.Message {
	switch unremovableNode.Reason {
	case simulator.ScaleDownDisabledAnnotation:
		return ns.computeScaleDownDisabledReasonMsg(unremovableNode.Node.BlockingLabel)
	case simulator.NodeGroupMinSizeReached:
		return vistypes.NewNoScaleDownNodeNodeGroupMinSizeReachedMsg()
	case simulator.MinimalResourceLimitExceeded:
		return vistypes.NewNoScaleDownNodeMinimalResourceLimitsExceededMsg()
	case simulator.NoPlaceToMovePods:
		return vistypes.NewNoScaleDownNodeNoPlaceToMovePodsMsg()
	case simulator.UnexpectedError:
		return vistypes.NewNoScaleDownNodeUnexpectedErrorMsg()
	case simulator.BlockedByPod:
		return ns.computeNodeReasonMsgFromBlockingPod(unremovableNode.BlockingPod)
	default:
		return nil
	}
}

// computeScaleDownDisabledReasonMsg maps a node reported unremovable with
// ScaleDownDisabledAnnotation to a visibility reason. The blocking-labels
// scale-down filter reuses ScaleDownDisabledAnnotation for label-blocked nodes
// and carries the actual blocking label generically on the node.
func (ns *throttledNoScaleDown) computeScaleDownDisabledReasonMsg(blockingLabel *vistypes.BlockingLabel) *vistypes.Message {
	if blockingLabel == nil {
		return vistypes.NewNoScaleDownNodeScaleDownDisabledAnnotationMsg()
	}
	switch blockingLabel.Key {
	case gke_labels.TPUSliceLabel:
		return vistypes.NewNoScaleDownNodeBoundToTPUSliceMsg(blockingLabel.Value)
	default:
		return vistypes.NewNoScaleDownNodeScaleDownDisabledAnnotationMsg()
	}
}

func (ns *throttledNoScaleDown) computeNodeReasonMsgFromBlockingPod(blockingPod *vistypes.BlockingPod) *vistypes.Message {
	switch blockingPod.Reason {
	case drain.ControllerNotFound:
		return vistypes.NewNoScaleDownNodePodControllerNotFoundMsg(blockingPod.Pod.Name)
	case drain.MinReplicasReached:
		return vistypes.NewNoScaleDownNodePodMinReplicasReachedMsg(blockingPod.Pod.Name)
	case drain.NotReplicated:
		return vistypes.NewNoScaleDownNodePodNotBackedByControllerMsg(blockingPod.Pod.Name)
	case drain.LocalStorageRequested:
		return vistypes.NewNoScaleDownNodePodHasLocalStorageMsg(blockingPod.Pod.Name)
	case drain.NotSafeToEvictAnnotation:
		return vistypes.NewNoScaleDownNodePodNotSafeToEvictAnnotationMsg(blockingPod.Pod.Name)
	case drain.UnmovableKubeSystemPod:
		return vistypes.NewNoScaleDownNodePodKubeSystemUnmovableMsg(blockingPod.Pod.Name)
	case drain.NotEnoughPdb:
		return vistypes.NewNoScaleDownNodePodNotEnoughPdbMsg(blockingPod.Pod.Name)
	default:
		return vistypes.NewNoScaleDownNodePodUnexpectedErrorMsg(blockingPod.Pod.Name)
	}
}

// NewNoScaleDown returns a new default instance implementing NoScaleDown.
func NewNoScaleDown(stalenessThreshold time.Duration) NoScaleDown {
	return &throttledNoScaleDown{recentlyReportedReasons: newReasonsReportTracker(stalenessThreshold)}
}
