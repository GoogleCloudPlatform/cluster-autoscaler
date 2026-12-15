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

package defrag

import (
	"fmt"
	"strings"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
)

// HardTaint is applied to candidate nodes to prevent pods from scheduling.
const HardTaint = "autoscaling.gke.io/defrag-candidate"

// SoftTaint is applied to candidate nodes to minimize the risk of pods with
// wildcard tolerations from scheduling when HardTaint is ignored.
const SoftTaint = "autoscaling.gke.io/defrag-soft-candidate"

// ActiveMigrationPodAnnotation marks a pod that defrag surfaced to the scale-up
// loop in order to migrate it off a candidate node. Such a pod is a copy of a
// real, running pod, so it is only set on the copies handed over to scale-up,
// never on the pods stored in the cluster snapshot. Consumers use it to
// attribute the resulting node provisioning to active migration rather than to
// regular pending pods.
const ActiveMigrationPodAnnotation = "autoscaling.gke.io/active-migration-pod"

// IsActiveMigrationPod returns true if the pod is a copy of a running pod that
// defrag handed over to the scale-up loop to migrate it off a candidate node.
func IsActiveMigrationPod(pod *apiv1.Pod) bool {
	return pod != nil && pod.Annotations[ActiveMigrationPodAnnotation] == "true"
}

// Mode describes requirements for scaling-down the defrag candidate nodes.
type Mode int

const (
	// CreateBeforeDelete means that the candidate nodes should be scaled-down iff.
	// their pods can be scheduled on already existing nodes. This is the default.
	CreateBeforeDelete Mode = iota
	// DeleteBeforeCreate means that the candidate nodes should be scaled-down ASAP,
	// even if there is no place in the cluster to schedule their pods. Atomic
	// candidates are scaled down as a whole; partial candidates are scaled down
	// node by node as they are processed, including the nodes whose pods have
	// nowhere to go yet. The pods are handed over to scale-up in the same loop.
	DeleteBeforeCreate
)

// Describes plugin type
type PluginType string

// Plugin types
const (
	StandardPluginType    PluginType = "STANDARD"
	ResizesOnlyPluginType PluginType = "RESIZES_ONLY"
)

// Candidate is a set of nodes which should undergo defrag. It is created by Plugin.
type Candidate struct {
	// id is a candidate identifier number, randomized at creation
	id int
	// Plugin is the defrag Plugin that created this candidate
	Plugin Plugin
	// Nodes is a list of names of the nodes belonging to this candidate
	Nodes []string
	// Mode is a mode of scale-down of this candidate
	Mode Mode
	// IsAtomic controls whether the defrag should be aborted if any node fails filtering
	IsAtomic bool
}

// NewCandidate creates a Candidate with the specified nodes, mode, and atomicity.
func NewCandidate(nodes []string, mode Mode, isAtomic bool) *Candidate {
	return &Candidate{
		id:       rand.Intn(10000),
		Nodes:    nodes,
		Mode:     mode,
		IsAtomic: isAtomic,
	}
}

// NewCandidateWithLimit creates a Candidate with at most limit nodes.
func NewCandidateWithLimit(nodes []string, mode Mode, isAtomic bool, limit int) *Candidate {
	if limit == 0 {
		return NewCandidate(nodes, mode, isAtomic)
	}
	candidateNodes := make([]string, min(len(nodes), limit))
	copy(candidateNodes, nodes)
	return NewCandidate(candidateNodes, mode, isAtomic)
}

// NewAtomicCandidate creates an atomic Candidate.
func NewAtomicCandidate(nodes []string, mode Mode) *Candidate {
	return NewCandidate(nodes, mode, true)
}

// NewAtomicCandidateWithLimit creates an atomic Candidate with at most limit nodes.
func NewAtomicCandidateWithLimit(nodes []string, mode Mode, limit int) *Candidate {
	return NewCandidateWithLimit(nodes, mode, true, limit)
}

// NewPartialCandidate creates a non-atomic (partial) Candidate.
func NewPartialCandidate(nodes []string, mode Mode) *Candidate {
	return NewCandidate(nodes, mode, false)
}

// NewPartialCandidateWithLimit creates a non-atomic (partial) Candidate with at most limit nodes.
func NewPartialCandidateWithLimit(nodes []string, mode Mode, limit int) *Candidate {
	return NewCandidateWithLimit(nodes, mode, false, limit)
}

func (c *Candidate) String() string {
	var nodesDesc string
	if len(c.Nodes) <= 3 {
		nodesDesc = fmt.Sprintf("nodes {%s}", strings.Join(c.Nodes, ", "))
	} else {
		nodesDesc = fmt.Sprintf("nodes {%s} and %d others", strings.Join(c.Nodes[:3], ", "), len(c.Nodes)-3)
	}
	return fmt.Sprintf("[%v #%d] %s", c.Plugin, c.id, nodesDesc)
}

// Plugin is an interface responsible for creating Candidates, validating them and
// filtering out expansion options which can help them. Only Candidates created
// by the given Plugin should be passed to it for validation, otherwise the
// behaviour is undefined.
type Plugin interface {
	fmt.Stringer
	// Type() returns plugin type
	Type() PluginType
	// NewCandidate finds a subset of nodes that satisfy the Plugin requirements
	// and creates a new Candidate with them. Only the nodes passed as an argument
	// can be used to construct the Candidate. Returns nil if there is no suitable
	// subset of nodes.
	NewCandidate(ctx *context.AutoscalingContext, nodeNames []string) *Candidate
	// ValidCandidateNodes returns a list of nodes suitable for defrag
	// according to the plugin criteria.
	ValidCandidateNodes(ctx *context.AutoscalingContext, nodeNames []string) []string
	// IsExpansionOptionValid checks if the expansion option is viable for the
	// candidate, meaning that the nodes to scale-up are "better" than the
	// currently existing nodes.
	IsExpansionOptionValid(ctx *context.AutoscalingContext, candidate *Candidate, option expander.Option) bool
	// BackoffDuration returns the amount of time for which the candidate should
	// be backed off in case of failed defrag.
	BackoffDuration(ctx *context.AutoscalingContext, candidate *Candidate) time.Duration
	// LatestUnfitNodesCount returns recorded count for the nodes in the cluster that the plugin considers
	// to be requiring defrag for the latest candidate returned by the NewCandidate method
	LatestUnfitNodesCount() int
}

// AtomicGroupReporter is optionally implemented by plugins that build atomic
// candidates.
type AtomicGroupReporter interface {
	// LatestAtomicGroupBlockedNodes returns the nodes that the latest
	// NewCandidate call held back only because other members of their atomic
	// group weren't among the nodes passed to it.
	LatestAtomicGroupBlockedNodes() []string
}

// GangDisruptor is optionally implemented by plugins whose candidates may
// include nodes hosting gang-scheduled pods (members of a PodGroup with the
// gang scheduling policy). Evicting one member might restart the whole
// gang, which the simulations cannot account for, so by default such nodes
// are kept out of every candidate. Only plugins that repair a broken cluster
// state, where the alternative is leaving the node broken, should opt in;
// optimization (e.g. high-priority-migration) plugins must not.
type GangDisruptor interface {
	// MayDisruptGangs returns true if the plugin's candidates may include
	// nodes hosting gang pods.
	MayDisruptGangs() bool
}

// MayDisruptGangs reports whether the plugin opted in to disrupting gangs.
func MayDisruptGangs(plugin Plugin) bool {
	disruptor, ok := plugin.(GangDisruptor)
	return ok && disruptor.MayDisruptGangs()
}
