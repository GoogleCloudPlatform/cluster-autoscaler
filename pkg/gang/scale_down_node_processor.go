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

// Package gang keeps nodes hosting gang-scheduled pods out of scale-down.
// The pods are recognised by the upstream podgroup package.
package gang

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ScaleDownNodeProcessor is the upstream GangScaleDownNodeProcessor, which
// filters out scale-down candidates hosting gang-scheduled pods. Its defrag
// variant is a pass-through so defrag can decide per plugin whether a gang
// may be disrupted.
type ScaleDownNodeProcessor struct {
	*nodes.GangScaleDownNodeProcessor
}

// NewScaleDownNodeProcessor returns a processor resolving PodGroups through the
// given client, typically the controller-runtime manager's cached client.
func NewScaleDownNodeProcessor(kubeClient client.Reader) *ScaleDownNodeProcessor {
	return &ScaleDownNodeProcessor{GangScaleDownNodeProcessor: nodes.NewGangScaleDownNodeProcessor(kubeClient)}
}

// DefragScaleDownNodeProcessor implements scaledown.DefragScaleDownNodeProcessorProvider.
func (p *ScaleDownNodeProcessor) DefragScaleDownNodeProcessor() nodes.ScaleDownNodeProcessor {
	return passThroughScaleDownNodeProcessor{}
}

// passThroughScaleDownNodeProcessor keeps every node.
type passThroughScaleDownNodeProcessor struct{}

func (passThroughScaleDownNodeProcessor) GetPodDestinationCandidates(_ *ca_context.AutoscalingContext, allNodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return allNodes, nil
}

func (passThroughScaleDownNodeProcessor) GetScaleDownCandidates(_ context.Context, _ *ca_context.AutoscalingContext, allNodes []*apiv1.Node) ([]*apiv1.Node, errors.AutoscalerError) {
	return allNodes, nil
}

func (passThroughScaleDownNodeProcessor) CleanUp() {}
