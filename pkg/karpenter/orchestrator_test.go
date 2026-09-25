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

package karpenter

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate"
	cactx "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type fakeWrappedOrchestrator struct {
	scaleup.Orchestrator
	scaleUpCalled bool
}

func (f *fakeWrappedOrchestrator) Initialize(*cactx.AutoscalingContext, *processors.AutoscalingProcessors, *clusterstate.ClusterStateRegistry, estimator.EstimatorBuilder, taints.TaintConfig, *resourcequotas.TrackerFactory) {
}

func (f *fakeWrappedOrchestrator) ScaleUp(context.Context, []*apiv1.Pod, []*apiv1.Node, []*appsv1.DaemonSet, map[string]*framework.NodeInfo, bool) (*status.ScaleUpStatus, errors.AutoscalerError) {
	f.scaleUpCalled = true
	return &status.ScaleUpStatus{Result: status.ScaleUpSuccessful}, nil
}

type failingNodeGroupListProcessor struct{}

func (p *failingNodeGroupListProcessor) Process(context.Context, *cactx.AutoscalingContext, []cloudprovider.NodeGroup, map[string]*framework.NodeInfo, []*apiv1.Pod) ([]cloudprovider.NodeGroup, map[string]*framework.NodeInfo, error) {
	return nil, nil, fmt.Errorf("processing failed")
}

func (p *failingNodeGroupListProcessor) CleanUp() {}

func TestScaleUpNodeGroupListProcessorError(t *testing.T) {
	p1 := test.BuildTestPod("p1", 100, 0)
	p2 := test.BuildTestPod("p2", 100, 0)
	wrapped := &fakeWrappedOrchestrator{}
	o := NewOrchestrator(wrapped, nil, nil)
	o.Initialize(
		&cactx.AutoscalingContext{CloudProvider: testprovider.NewTestCloudProviderBuilder().Build()},
		&processors.AutoscalingProcessors{NodeGroupListProcessor: &failingNodeGroupListProcessor{}},
		nil, nil, taints.TaintConfig{}, nil,
	)

	st, err := o.ScaleUp(t.Context(), []*apiv1.Pod{p1, p2}, nil, nil, nil, false)

	if err == nil || err.Type() != errors.InternalError {
		t.Errorf("ScaleUp() returned error %v, want an %s error", err, errors.InternalError)
	}
	if st.Result != status.ScaleUpError {
		t.Errorf("ScaleUp() returned result %v, want %v", st.Result, status.ScaleUpError)
	}
	wantRemaining := []status.NoScaleUpInfo{{Pod: p1}, {Pod: p2}}
	if diff := cmp.Diff(wantRemaining, st.PodsRemainUnschedulable); diff != "" {
		t.Errorf("ScaleUp() returned unexpected PodsRemainUnschedulable (-want +got):\n%s", diff)
	}
	if wrapped.scaleUpCalled {
		t.Errorf("ScaleUp() called the wrapped orchestrator, want no call")
	}
}
