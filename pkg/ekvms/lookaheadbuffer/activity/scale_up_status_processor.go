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

package activity

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
)

var _ status.ScaleUpStatusProcessor = &ScaleUpStatusProcessor{}

// ScaleUpStatusProcessor passes scaled-up node group templates to the Tracker
// when real user pods trigger a scale-up (Signal 1).
type ScaleUpStatusProcessor struct {
	tracker *Tracker
}

// NewScaleUpStatusProcessor returns a new ScaleUpStatusProcessor.
func NewScaleUpStatusProcessor(tracker *Tracker) *ScaleUpStatusProcessor {
	return &ScaleUpStatusProcessor{
		tracker: tracker,
	}
}

// Process records Signal 1 activity for the scaled-up node groups if real user pods triggered the scale-up.
func (p *ScaleUpStatusProcessor) Process(ctx context.Context, _ *ca_context.AutoscalingContext, scaleUpStatus *status.ScaleUpStatus) {
	if p.tracker == nil || scaleUpStatus == nil || scaleUpStatus.Result != status.ScaleUpSuccessful || len(scaleUpStatus.ScaleUpInfos) == 0 {
		return
	}
	if !hasRealUserWorkload(scaleUpStatus.PodsTriggeredScaleUp, p.tracker.systemPodsClassifier) {
		return
	}

	nodes := make([]*apiv1.Node, 0, len(scaleUpStatus.ScaleUpInfos))
	for _, info := range scaleUpStatus.ScaleUpInfos {
		if info.Group == nil {
			continue
		}
		nodeInfo, err := info.Group.TemplateNodeInfo(ctx)
		if err != nil {
			klog.V(4).Infof("%s Failed to get template node info for group %q: %v", logPrefix, info.Group.Id(), err)
			continue
		}
		if nodeInfo == nil || nodeInfo.Node() == nil {
			continue
		}
		nodes = append(nodes, nodeInfo.Node())
	}
	p.tracker.RecordScheduled(nodes)
}

// CleanUp cleans up the processor's internal structures.
func (p *ScaleUpStatusProcessor) CleanUp() {}
