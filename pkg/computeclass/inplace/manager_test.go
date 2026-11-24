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

package inplace_test

import (
	"testing"
	"time"

	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/inplace"
)

func TestEntryPredicates(t *testing.T) {
	plan := samplePlan("pool-a", "v1")

	tests := []struct {
		name               string
		entry              inplace.Entry
		wantInFlight       bool
		wantPredict        bool
		wantOverridesNodes bool
	}{
		{
			name:               "accepted_with_plan",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateAccepted},
			wantInFlight:       true,
			wantPredict:        true,
			wantOverridesNodes: true,
		},
		{
			name:               "running_with_plan",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateRunning, AcceptedByGKE: true},
			wantInFlight:       true,
			wantPredict:        true,
			wantOverridesNodes: true,
		},
		{
			name:               "settling_with_plan",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateSettling, AcceptedByGKE: true},
			wantInFlight:       false,
			wantPredict:        true,
			wantOverridesNodes: true,
		},
		{
			name:               "backoff_before_gke_acceptance_drops_prediction",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateBackoff, AcceptedByGKE: false},
			wantInFlight:       false,
			wantPredict:        false,
			wantOverridesNodes: false,
		},
		{
			name:               "backoff_after_gke_acceptance_predicts_spec_only",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateBackoff, AcceptedByGKE: true},
			wantInFlight:       false,
			wantPredict:        true,
			wantOverridesNodes: false,
		},
		{
			name:               "failed_drops_prediction",
			entry:              inplace.Entry{NodePoolName: "pool-a", Plan: plan, State: inplace.StateFailed},
			wantInFlight:       false,
			wantPredict:        false,
			wantOverridesNodes: false,
		},
		{
			name:               "busy_foreign_operation_drops_prediction",
			entry:              inplace.Entry{NodePoolName: "pool-a", State: inplace.StateBusy, Operation: "op-foreign"},
			wantInFlight:       false,
			wantPredict:        false,
			wantOverridesNodes: false,
		},
		{
			name:               "nil_plan_never_predicts",
			entry:              inplace.Entry{NodePoolName: "pool-a", State: inplace.StateRunning, AcceptedByGKE: true},
			wantInFlight:       true,
			wantPredict:        false,
			wantOverridesNodes: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.entry.InFlight(); got != tc.wantInFlight {
				t.Errorf("Entry(%+v).InFlight() = %v, want %v", tc.entry, got, tc.wantInFlight)
			}
			if got := tc.entry.Predicted(); got != tc.wantPredict {
				t.Errorf("Entry(%+v).Predicted() = %v, want %v", tc.entry, got, tc.wantPredict)
			}
			if got := tc.entry.OverridesNodes(); got != tc.wantOverridesNodes {
				t.Errorf("Entry(%+v).OverridesNodes() = %v, want %v", tc.entry, got, tc.wantOverridesNodes)
			}
		})
	}
}

func TestDecisionString(t *testing.T) {
	retryAt := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		decision inplace.Decision
		want     string
	}{
		{
			name:     "accepted",
			decision: inplace.Decision{Accepted: true},
			want:     "accepted",
		},
		{
			name:     "rejected_without_retry_at",
			decision: inplace.Decision{Reason: inplace.ReasonInFlight},
			want:     "rejected (OperationInFlight)",
		},
		{
			name:     "rejected_with_retry_at",
			decision: inplace.Decision{Reason: inplace.ReasonBackoff, RetryAt: retryAt},
			want:     "rejected (Backoff, retry at 2026-11-17T12:00:00Z)",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.decision.String(); got != tc.want {
				t.Errorf("Decision(%+v).String() = %q, want %q", tc.decision, got, tc.want)
			}
		})
	}
}

func samplePlan(nodePool, tier string) *inplace.Plan {
	return &inplace.Plan{
		NodePoolName: nodePool,
		CurrentSpec:  &gkeclient.NodePoolSpec{},
		DesiredSpec: &gkeclient.NodePoolSpec{
			Labels: map[string]string{"tier": tier},
		},
	}
}
