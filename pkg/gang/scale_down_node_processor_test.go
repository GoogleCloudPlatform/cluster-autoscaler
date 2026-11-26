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

package gang

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/gang/gangtest"
	cacontext "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestScaleDownNodeProcessor(t *testing.T) {
	reader := gangtest.NewPodGroupReader(gangtest.NewGangPodGroup("gang", 3), gangtest.NewGangPodGroup("gang-of-one", 1))

	empty := test.BuildTestNode("empty", 1000, 1000)
	plain := test.BuildTestNode("plain", 1000, 1000)
	withGang := test.BuildTestNode("with-gang", 1000, 1000)
	withGangOfOne := test.BuildTestNode("with-gang-of-one", 1000, 1000)
	withUnknownGroup := test.BuildTestNode("with-unknown-group", 1000, 1000)
	pods := []*apiv1.Pod{
		test.BuildTestPod("p1", 100, 100, test.WithNodeName(plain.Name)),
		test.BuildTestPod("p2", 100, 100, test.WithNodeName(withGang.Name)),
		test.BuildTestPod("p3", 100, 100, test.WithNodeName(withGang.Name), gangtest.InPodGroup("gang")),
		test.BuildTestPod("p4", 100, 100, test.WithNodeName(withGangOfOne.Name), gangtest.InPodGroup("gang-of-one")),
		test.BuildTestPod("p5", 100, 100, test.WithNodeName(withUnknownGroup.Name), gangtest.InPodGroup("missing")),
	}
	snapshot := testsnapshot.NewTestSnapshotOrDie(t)
	all := []*apiv1.Node{empty, plain, withGang, withGangOfOne, withUnknownGroup}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snapshot, all, pods)
	autoscalingCtx := &cacontext.AutoscalingContext{ClusterSnapshot: snapshot}

	processor := NewScaleDownNodeProcessor(reader)

	candidates, err := processor.GetScaleDownCandidates(t.Context(), autoscalingCtx, all)
	if err != nil {
		t.Fatalf("GetScaleDownCandidates() unexpected error: %v", err)
	}
	want := []*apiv1.Node{empty, plain, withGangOfOne}
	if diff := cmp.Diff(want, candidates); diff != "" {
		t.Errorf("GetScaleDownCandidates() diff (-want +got):\n%s", diff)
	}

	destinations, err := processor.GetPodDestinationCandidates(autoscalingCtx, all)
	if err != nil {
		t.Fatalf("GetPodDestinationCandidates() unexpected error: %v", err)
	}
	if diff := cmp.Diff(all, destinations); diff != "" {
		t.Errorf("GetPodDestinationCandidates() diff (-want +got):\n%s", diff)
	}

	// Defrag decides per plugin, so its variant keeps every node.
	defragCandidates, err := processor.DefragScaleDownNodeProcessor().GetScaleDownCandidates(t.Context(), autoscalingCtx, all)
	if err != nil {
		t.Fatalf("DefragScaleDownNodeProcessor().GetScaleDownCandidates() unexpected error: %v", err)
	}
	if diff := cmp.Diff(all, defragCandidates); diff != "" {
		t.Errorf("DefragScaleDownNodeProcessor().GetScaleDownCandidates() diff (-want +got):\n%s", diff)
	}

	// Without a reader nothing is a gang pod.
	candidates, err = NewScaleDownNodeProcessor(nil).GetScaleDownCandidates(t.Context(), autoscalingCtx, all)
	if err != nil {
		t.Fatalf("NewScaleDownNodeProcessor(nil).GetScaleDownCandidates() unexpected error: %v", err)
	}
	if diff := cmp.Diff(all, candidates); diff != "" {
		t.Errorf("NewScaleDownNodeProcessor(nil).GetScaleDownCandidates() diff (-want +got):\n%s", diff)
	}
}
