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

package fleetefficiency

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient/reservation"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	cccv1 "github.com/googlecloudplatform/compute-class-api/api/cloud.google.com/v1"
	gke_api_beta "google.golang.org/api/container/v1beta1"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce/localssdsize"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gceclient"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/gkeclient"
	gkelabels "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/labels"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/machinetypes"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/placement"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gke/util/version"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/crd/ccc"
	listerutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	crdRules "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/rules"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options"
	optstracking "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/config/options/tracking"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/expander/provider"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/flexadvisor"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/instanceavailability"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/reservations"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	base_backoff "sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
)

var registerMetricsOnce sync.Once

// ambiguousComputeClassLog is the prefix of the warning resolveOptionsCrd logs when the pods
// resolve to conflicting CRDs or sources, or mix pods with and without a CRD.
const ambiguousComputeClassLog = "ambiguous ComputeClass across expansion options"

type testFixture struct {
	pod          *v1.Pod
	crdNoRules   crd.CRD
	crdRuleFleet crd.CRD
	crdRuleCost  crd.CRD

	optFleet1         expander.Option
	optFleet2         expander.Option
	optAverage        expander.Option
	optOther          expander.Option
	optOtherNodeGroup expander.Option
}

func newTestFixture() *testFixture {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-pod",
		},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class": "test-ccc",
			},
		},
	}

	crdNoRules := crd.NewTestCrd(
		crd.WithName("test-ccc"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
	)

	crdRuleFleet := crd.NewTestCrd(
		crd.WithName("test-ccc"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithRules([]crdRules.Rule{
			crdRules.NewRule(crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency))),
		}),
	)

	crdRuleCost := crd.NewTestCrd(
		crd.WithName("test-ccc"),
		crd.WithLabel(gkelabels.ComputeClassLabel),
		crd.WithRules([]crdRules.Rule{
			crdRules.NewRule(crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyLowestCost))),
		}),
	)

	ngFleet1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fe1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build()
	ngFleet2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fe2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build()

	optFleet1 := expander.Option{
		NodeGroup: ngFleet1,
		Pods:      []*v1.Pod{pod},
	}
	optFleet2 := expander.Option{
		NodeGroup: ngFleet2,
		Pods:      []*v1.Pod{pod},
	}

	ngAverage1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-avg-1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	ngAverage2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-avg-2").SetGceRefZone("us-central1-b").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()

	optAverage := expander.Option{
		NodeGroup:         ngAverage1,
		SimilarNodeGroups: []cloudprovider.NodeGroup{ngAverage2},
		Pods:              []*v1.Pod{pod},
	}

	ngOther := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-other").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-4"}).Build()

	optOther := expander.Option{
		NodeGroup: ngOther,
		Pods:      []*v1.Pod{pod},
	}

	optOtherNodeGroup := expander.Option{
		NodeGroup: testprovider.NewTestNodeGroup("mock-other-ng", 0, 0, 0, false, false, "", nil, nil),
		Pods:      []*v1.Pod{pod},
	}

	return &testFixture{
		pod:               pod,
		crdNoRules:        crdNoRules,
		crdRuleFleet:      crdRuleFleet,
		crdRuleCost:       crdRuleCost,
		optFleet1:         optFleet1,
		optFleet2:         optFleet2,
		optAverage:        optAverage,
		optOther:          optOther,
		optOtherNodeGroup: optOtherNodeGroup,
	}
}

type fleetEfficiencyTestCase struct {
	name                      string
	crds                      []crd.CRD
	options                   []expander.Option
	nodeInfos                 map[string]*framework.NodeInfo
	flexAdvisorSetup          func(*instanceavailability.MockProvider)
	expectedBestOptions       []expander.Option
	expectedErrorLog          string
	reservations              []*reservation.Reservation
	clusterDefaultStrategy    options.ClusterDefaultAllocationStrategy
	stringExperimentValues    map[string]string
	boolExperimentValues      map[string]bool
	autoprovisioningLocations []string
	trimmedLocations          []string
	backoff                   base_backoff.Backoff
	// plannedLocationsErr, if set, is returned by the cloud provider's PlannedNodePoolLocations.
	plannedLocationsErr error
	// expectedPlannedLocationsCalls, if set, is the expected number of PlannedNodePoolLocations calls.
	expectedPlannedLocationsCalls *int
	autopilotEnabled              bool
	// noDefaultCrd leaves the lister without a default ComputeClass, so unlabelled pods resolve to
	// their virtual pod-family CRD instead of crds[0].
	noDefaultCrd bool
}

// countingPlannedLocationsCloudProvider wraps a test cloud provider and counts PlannedNodePoolLocations calls.
type countingPlannedLocationsCloudProvider struct {
	*gke.TestAutoprovisioningCloudProvider
	calls int
}

func (p *countingPlannedLocationsCloudProvider) PlannedNodePoolLocations(mig *gke.GkeMig) ([]string, error) {
	p.calls++
	return p.TestAutoprovisioningCloudProvider.PlannedNodePoolLocations(mig)
}

// failingPlannedLocationsCloudProvider wraps a test cloud provider and fails PlannedNodePoolLocations.
type failingPlannedLocationsCloudProvider struct {
	*gke.TestAutoprovisioningCloudProvider
	err error
}

func (p *failingPlannedLocationsCloudProvider) PlannedNodePoolLocations(_ *gke.GkeMig) ([]string, error) {
	return nil, p.err
}

// fakeBackoff reports !mig.exists node groups as backed off by machine type and
// zone (mirroring zone-scoped NAP / resource-based backoff).
type fakeBackoff struct {
	backedOffUncreated map[string]bool
}

func newFakeBackoff() *fakeBackoff {
	return &fakeBackoff{backedOffUncreated: map[string]bool{}}
}

func (b *fakeBackoff) withBackedOffUncreated(machineType, zone string) *fakeBackoff {
	b.backedOffUncreated[machineType+"/"+zone] = true
	return b
}

func (b *fakeBackoff) Backoff(cloudprovider.NodeGroup, *framework.NodeInfo, cloudprovider.InstanceErrorInfo, time.Time) time.Time {
	return time.Time{}
}

func (b *fakeBackoff) BackoffStatus(ng cloudprovider.NodeGroup, _ *framework.NodeInfo, _ time.Time) base_backoff.Status {
	if gkeNg, ok := ng.(gke.NodeGroup); ok && !ng.Exist(context.TODO()) {
		return base_backoff.Status{IsBackedOff: b.backedOffUncreated[gkeNg.MachineType()+"/"+gkeNg.GceRef().Zone]}
	}
	return base_backoff.Status{}
}

func (b *fakeBackoff) RemoveBackoff(cloudprovider.NodeGroup, *framework.NodeInfo) {}

func (b *fakeBackoff) RemoveStaleBackoffData(time.Time) {}

func runFleetEfficiencyTest(t *testing.T, tc fleetEfficiencyTestCase) {
	t.Run(tc.name, func(t *testing.T) {
		flexAdvisor := &instanceavailability.MockProvider{}
		if tc.flexAdvisorSetup != nil {
			tc.flexAdvisorSetup(flexAdvisor)
		}

		lister := listerutils.NewMockCrdListerWithLabel(tc.crds, gkelabels.ComputeClassLabel)
		if len(tc.crds) > 0 && !tc.noDefaultCrd {
			lister.SetDefaultCrdName(tc.crds[0].Name())
		}

		gceFlexAdvisorEnabled := true
		cpBuilder := gke.NewTestAutoprovisioningCloudProviderBuilder().
			WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
			WithAutopilotEnabled(tc.autopilotEnabled)
		if len(tc.autoprovisioningLocations) > 0 {
			cpBuilder = cpBuilder.WithAutoprovisioningLocations(tc.autoprovisioningLocations...)
		}
		if tc.trimmedLocations != nil {
			cpBuilder = cpBuilder.WithTrimmedLocations(tc.trimmedLocations)
		}
		baseCloudProvider := cpBuilder.Build()
		var cloudProvider provider.GkeExpanderCloudProvider = baseCloudProvider
		if tc.plannedLocationsErr != nil {
			cloudProvider = &failingPlannedLocationsCloudProvider{TestAutoprovisioningCloudProvider: baseCloudProvider, err: tc.plannedLocationsErr}
		}
		var countingProvider *countingPlannedLocationsCloudProvider
		if tc.expectedPlannedLocationsCalls != nil {
			countingProvider = &countingPlannedLocationsCloudProvider{TestAutoprovisioningCloudProvider: baseCloudProvider}
			cloudProvider = countingProvider
		}
		localSSDDiskSizeProvider := localssdsize.NewSimpleLocalSSDProvider()

		var puller *gceclient.ReservationsPuller
		if len(tc.reservations) > 0 {
			puller = gceclient.NewReservationsPuller(nil, nil, nil, nil, "", false)
			puller.SetReservations(tc.reservations)
		}

		var em experiments.Manager
		if tc.stringExperimentValues != nil || tc.boolExperimentValues != nil {
			em = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolExperimentValues, tc.stringExperimentValues)
		} else {
			em = experiments.NewMockManager()
		}

		optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)
		filter := NewFilter(flexAdvisor, lister, puller, nil, cloudProvider, localSSDDiskSizeProvider, tc.clusterDefaultStrategy, gceFlexAdvisorEnabled, em, tc.backoff, optionsTracker, nil)

		nodeInfos := tc.nodeInfos
		if nodeInfos == nil {
			nodeInfos = map[string]*framework.NodeInfo{}
		}

		var logBuf strings.Builder
		klog.SetOutput(&logBuf)
		klog.LogToStderr(false)
		defer klog.LogToStderr(true)

		gotOptions := filter.BestOptions(context.TODO(), tc.options, nodeInfos)
		assert.ElementsMatch(t, tc.expectedBestOptions, gotOptions)
		flexAdvisor.AssertExpectations(t)

		if tc.expectedErrorLog != "" {
			assert.Contains(t, logBuf.String(), tc.expectedErrorLog)
		}
		if tc.expectedErrorLog != ambiguousComputeClassLog {
			assert.NotContains(t, logBuf.String(), ambiguousComputeClassLog)
		}
		if tc.expectedPlannedLocationsCalls != nil {
			assert.Equal(t, *tc.expectedPlannedLocationsCalls, countingProvider.calls, "unexpected number of PlannedNodePoolLocations calls")
		}
	})
}

func setupMockSnapshot(m *instanceavailability.MockProvider, machineType string, scores map[string]float64) {
	m.On("GetAvailabilitySnapshot", mock.Anything, mock.MatchedBy(func(s string) bool {
		return strings.Contains(s, machineType)
	})).Return(
		instanceavailability.NewSnapshot(m, "test-ccc", machineType, "guidance", "", nil, scores),
		nil,
	).Once()
}

func defaultFlexAdvisorSetup(m *instanceavailability.MockProvider) {
	setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.1})
	setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.2})
}

func flexAdvisorNotCalledSetup(m *instanceavailability.MockProvider) {
	m.On("GetAvailabilitySnapshot", mock.Anything, mock.Anything).Maybe().Panic("flexadvisor: should not be called")
}

func TestFleetEfficiencyFilter_SelectingStrategy(t *testing.T) {
	f := newTestFixture()

	tests := []fleetEfficiencyTestCase{
		{
			name:                "CCC without strategies, cluster default not specified - doesnt use FA, returns original options",
			crds:                []crd.CRD{f.crdNoRules},
			options:             []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:    flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                   "CCC without strategies, cluster default is lowest cost - doesnt use FA, returns original options",
			crds:                   []crd.CRD{f.crdNoRules},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                   "CCC without strategies, cluster default is fleet efficiency - calls FA, scores the options",
			crds:                   []crd.CRD{f.crdNoRules},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name:                   "CCC without strategies, cluster default not specified, experiment is lowest cost - doesnt use FA, returns original options",
			crds:                   []crd.CRD{f.crdNoRules},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			stringExperimentValues: map[string]string{experiments.ClusterDefaultAllocationStrategyFlag: "lowest-cost"},
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                   "CCC without strategies, cluster default not specified, experiment is fleet efficiency - calls FA, scores the options",
			crds:                   []crd.CRD{f.crdNoRules},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			stringExperimentValues: map[string]string{experiments.ClusterDefaultAllocationStrategyFlag: "fleet-efficiency"},
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name:                   "CCC with strategy=lowest-cost - doesnt use FA, returns original options",
			crds:                   []crd.CRD{f.crdRuleCost},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			stringExperimentValues: map[string]string{experiments.ClusterDefaultAllocationStrategyFlag: "fleet-efficiency"},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                   "CCC with strategy=fleet-efficiency - calls FA, scores the options",
			crds:                   []crd.CRD{f.crdRuleFleet},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			stringExperimentValues: map[string]string{experiments.ClusterDefaultAllocationStrategyFlag: "lowest-cost"},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name:                   "CCC without strategies, cluster default is fleet efficiency, default strategy disabled by experiment - doesn't use FA, returns original options",
			crds:                   []crd.CRD{f.crdNoRules},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			boolExperimentValues:   map[string]bool{experiments.DefaultAllocationStrategyEnabledFlag: false},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                   "CCC without strategies, experiment default is fleet efficiency, default strategy below min CA version - doesn't use FA, returns original options",
			crds:                   []crd.CRD{f.crdNoRules},
			stringExperimentValues: map[string]string{experiments.ClusterDefaultAllocationStrategyFlag: "fleet-efficiency"},
			boolExperimentValues:   map[string]bool{experiments.DefaultAllocationStrategyMinCAVersionFlag: false},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                 "CCC with strategy=fleet-efficiency, default strategy disabled by experiment - calls FA, scores the options",
			crds:                 []crd.CRD{f.crdRuleFleet},
			boolExperimentValues: map[string]bool{experiments.DefaultAllocationStrategyEnabledFlag: false},
			options:              []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup:     defaultFlexAdvisorSetup,
			expectedBestOptions:  []expander.Option{f.optFleet2},
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}

func TestFleetEfficiencyFilter_Reservations(t *testing.T) {
	f := newTestFixture()

	ngNap := gke.NewTestGkeMigBuilder().SetNodePoolName("nap-pool").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	optNap := expander.Option{
		NodeGroup: ngNap,
		Pods:      []*v1.Pod{f.pod},
	}

	tests := []fleetEfficiencyTestCase{
		{
			name:    "Option has matching unused reservation - doesnt use FA, returns original options",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "n1-standard-1", "us-central1-a", 5),
			},
			flexAdvisorSetup:    flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:    "Reservations exist but do not match options - calls FA, scores the options",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "some-other-machine", "us-central1-a", 5),
			},
			flexAdvisorSetup:    defaultFlexAdvisorSetup,
			expectedBestOptions: []expander.Option{f.optFleet2},
		},
		{
			name:                      "Uncreated NAP candidate with matching reservation in non-representative planned zone - falls back to lowest cost",
			crds:                      []crd.CRD{f.crdRuleFleet},
			options:                   []expander.Option{optNap, f.optFleet1},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b"},
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "n2-standard-4", "us-central1-b", 5),
			},
			flexAdvisorSetup:    flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{optNap, f.optFleet1},
		},
		{
			name:                      "Uncreated NAP candidate - planned locations error ignores other zones' reservations and falls back to lowest cost when scoring",
			crds:                      []crd.CRD{f.crdRuleFleet},
			options:                   []expander.Option{optNap, f.optFleet1},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b"},
			plannedLocationsErr:       errors.New("cannot determine locations"),
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "n2-standard-4", "us-central1-b", 5),
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				m.On("GetAvailabilitySnapshot", mock.Anything, mock.Anything).Maybe().Return(
					instanceavailability.NewSnapshot(m, "test-ccc", "n2-standard-4", "guidance", "", nil, map[string]float64{"us-central1-a": 0.2}),
					nil,
				)
			},
			expectedBestOptions: []expander.Option{optNap, f.optFleet1},
			expectedErrorLog:    "Couldn't determine planned node pool locations",
		},
		{
			name:                      "Uncreated NAP candidate with non-matching reservation - computes planned locations once for reservation check and scoring",
			crds:                      []crd.CRD{f.crdRuleFleet},
			options:                   []expander.Option{optNap, f.optFleet1},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b"},
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "e2-standard-8", "us-central1-b", 5),
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-4", map[string]float64{"us-central1-a": 0.8, "us-central1-b": 0.8})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.2})
			},
			expectedBestOptions:           []expander.Option{optNap},
			expectedPlannedLocationsCalls: ptr.To(1),
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}

func TestFleetEfficiencyFilter_Scoring(t *testing.T) {
	f := newTestFixture()

	ngNap := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build()
	optNap := expander.Option{
		NodeGroup: ngNap,
		Pods:      []*v1.Pod{f.pod},
	}

	ngExisting := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-existing").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build()
	optExisting := expander.Option{
		NodeGroup: ngExisting,
		Pods:      []*v1.Pod{f.pod},
	}

	ngNapWithLocations := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-loc").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{
		MachineType: "n2-standard-2",
		Locations:   []string{"us-central1-a", "us-central1-b"},
	}).Build()
	optNapWithLocations := expander.Option{
		NodeGroup: ngNapWithLocations,
		Pods:      []*v1.Pod{f.pod},
	}

	ngNapCompact := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-compact").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{
		MachineType:    "n2-standard-2",
		PlacementGroup: placement.Spec{Policy: "COMPACT"},
	}).Build()
	optNapCompact := expander.Option{
		NodeGroup: ngNapCompact,
		Pods:      []*v1.Pod{f.pod},
	}

	ngNapSpecificRes := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-res").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{
		MachineType: "n2-standard-2",
		ReservationAffinity: &gke_api_beta.ReservationAffinity{
			ConsumeReservationType: gkeclient.ReservationAffinitySpecific,
		},
	}).Build()
	optNapSpecificRes := expander.Option{
		NodeGroup: ngNapSpecificRes,
		Pods:      []*v1.Pod{f.pod},
	}

	ngExistingRegional1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-reg").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	ngExistingRegional2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-reg").SetGceRefZone("us-central1-b").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	ngExistingRegional3 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-reg").SetGceRefZone("us-central1-c").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	optExistingRegional := expander.Option{
		NodeGroup:         ngExistingRegional1,
		SimilarNodeGroups: []cloudprovider.NodeGroup{ngExistingRegional2, ngExistingRegional3},
		Pods:              []*v1.Pod{f.pod},
	}

	ngNapRegional := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-reg").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	optNapRegional := expander.Option{
		NodeGroup: ngNapRegional,
		Pods:      []*v1.Pod{f.pod},
	}

	// Upcoming (being created asynchronously) regional node pool with the same hardware as ngNapRegional.
	newUpcomingMig := func(zone string) *gke.GkeMig {
		return gke.NewTestGkeMigBuilder().SetUpcoming().SetNodePoolName("pool-upcoming-reg").SetGceRefZone(zone).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	}
	optUpcomingRegional := expander.Option{
		NodeGroup:         newUpcomingMig("us-central1-a"),
		SimilarNodeGroups: []cloudprovider.NodeGroup{newUpcomingMig("us-central1-b"), newUpcomingMig("us-central1-c")},
		Pods:              []*v1.Pod{f.pod},
	}

	// Zonal-by-design node pools with the same hardware as ngNapRegional.
	ngZonalA := gke.NewTestGkeMigBuilder().SetId("pool-a").SetNodePoolName("pool-a").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	ngZonalB := gke.NewTestGkeMigBuilder().SetId("pool-b").SetNodePoolName("pool-b").SetGceRefZone("us-central1-b").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	optZonalA := expander.Option{
		NodeGroup: ngZonalA,
		Pods:      []*v1.Pod{f.pod},
	}
	optZonalB := expander.Option{
		NodeGroup: ngZonalB,
		Pods:      []*v1.Pod{f.pod},
	}

	tests := []fleetEfficiencyTestCase{
		{
			name:    "Averaged score across zones - fleet efficiency",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optAverage, f.optOther},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-4", map[string]float64{
					"us-central1-a": 0.2,
					"us-central1-b": 0.1, // average will be 0.15
				})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{
					"us-central1-a": 0.18, // This is higher than 0.15, so this should win
				})
			},
			expectedBestOptions: []expander.Option{f.optOther},
		},
		{
			name:    "Scores within epsilon - both returned - fleet efficiency",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optAverage, f.optOther},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-4", map[string]float64{
					"us-central1-a": 0.1500001,
					"us-central1-b": 0.1500001,
				})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{
					"us-central1-a": 0.1500005, // difference is 4e-7 < 1e-6 (epsilon)
				})
			},
			expectedBestOptions: []expander.Option{f.optAverage, f.optOther},
		},
		{
			name:    "FleetEfficiency score fails for missing snapshot",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				m.On("GetAvailabilitySnapshot", mock.Anything, mock.Anything).Return((*instanceavailability.Snapshot)(nil), errors.New("snapshot not found")).Once()
			},
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:    "FleetEfficiency score fails for missing zonal score",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-b": 0.5})
			},
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:    "FleetEfficiency score fails for score below zero",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": -0.5})
			},
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:    "FleetEfficiency score fails for score above one",
			crds:    []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{f.optFleet1, f.optFleet2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 1.5})
			},
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name:                      "Uncreated NAP candidate in regional cluster averages score across all autoprovisioning locations",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options:                   []expander.Option{optNap, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				// NAP n2-standard-2 average across 3 zones: (0.9 + 0.3 + 0.3)/3 = 0.5
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				})
				// Existing pool single-zone score: 0.6 > 0.5, so optExisting wins
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.6,
				})
			},
			expectedBestOptions: []expander.Option{optExisting},
		},
		{
			name:                      "Uncreated NAP candidate with CCC spec.Locations scores only across specified locations",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options:                   []expander.Option{optNapWithLocations, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				// Locations specified as [us-central1-a, us-central1-b], so us-central1-c is excluded.
				// Average across specified locations: (0.8 + 0.6)/2 = 0.7 (whereas across all 3 zones it would be 0.5)
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{
					"us-central1-a": 0.8,
					"us-central1-b": 0.6,
					"us-central1-c": 0.1,
				})
				// Existing pool single-zone score: 0.65 < 0.7, so optNapWithLocations wins
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.65,
				})
			},
			expectedBestOptions: []expander.Option{optNapWithLocations},
		},
		{
			name:                      "Uncreated NAP candidate with single-zone compact placement falls back to lowest cost",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options:                   []expander.Option{optNapCompact, optExisting},
			expectedBestOptions:       []expander.Option{optNapCompact, optExisting},
		},
		{
			name:                      "Uncreated NAP candidate with specific reservation constraint falls back to lowest cost",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options:                   []expander.Option{optNapSpecificRes, optExisting},
			expectedBestOptions:       []expander.Option{optNapSpecificRes, optExisting},
		},
		{
			name:                      "Existing regional node pool vs uncreated NAP candidate with same machine type tie",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options:                   []expander.Option{optExistingRegional, optNapRegional},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				// Both options have machineType "n2-standard-4", so GetInstanceAvailability is called twice.
				// Both receive identical regional average score (0.9 + 0.3 + 0.3)/3 = 0.5.
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			expectedBestOptions: []expander.Option{optExistingRegional, optNapRegional},
		},
		{
			name:                      "Uncreated NAP candidate in regional cluster scores across trimmed locations when machine config is restricted",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			trimmedLocations:          []string{"us-central1-a", "us-central1-b"},
			options:                   []expander.Option{optNap, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				// Trimmed to [us-central1-a, us-central1-b], so average is (0.8 + 0.6)/2 = 0.7 (excluding us-central1-c=0.1).
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{
					"us-central1-a": 0.8,
					"us-central1-b": 0.6,
					"us-central1-c": 0.1,
				})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.65,
				})
			},
			expectedBestOptions: []expander.Option{optNap},
		},
		{
			name:                      "Uncreated NAP candidate with CCC spec.Locations scores across trimmed locations when machine config is restricted in one zone",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			trimmedLocations:          []string{"us-central1-a", "us-central1-b"},
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().
						SetNodePoolName("pool-nap-loc-3").
						SetGceRefZone("us-central1-a").
						SetExist(false).
						SetAutoprovisioned(true).
						SetSpec(&gkeclient.NodePoolSpec{
							MachineType: "n2-standard-2",
							Locations:   []string{"us-central1-a", "us-central1-b", "us-central1-c"},
						}).
						Build(),
					Pods: []*v1.Pod{f.pod},
				},
				optExisting,
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				// If properly trimmed to [us-central1-a, us-central1-b], average is (0.5 + 0.5)/2 = 0.5 < 0.65, so optExisting wins.
				// If NOT trimmed, average includes unsupported us-central1-c (0.99) -> (0.5 + 0.5 + 0.99)/3 = 0.663 > 0.65, wrongly choosing NAP candidate.
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{
					"us-central1-a": 0.5,
					"us-central1-b": 0.5,
					"us-central1-c": 0.99,
				})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.65,
				})
			},
			expectedBestOptions: []expander.Option{optExisting},
		},
		{
			name:                      "Uncreated candidate backed off in a zone excludes that zone",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			backoff:                   newFakeBackoff().withBackedOffUncreated("n2-standard-4", "us-central1-a"),
			options:                   []expander.Option{optNapRegional, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-4", map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.35,
				})
			},
			// Candidate is scored across [us-central1-b, us-central1-c] (0.3) < 0.35.
			expectedBestOptions: []expander.Option{optExisting},
		},
		{
			// Regression test for b/571982043.
			name:                      "Upcoming node pool and uncreated candidate of the same shape backed off in the same zones tie",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			backoff:                   newFakeBackoff().withBackedOffUncreated("n2-standard-4", "us-central1-b").withBackedOffUncreated("n2-standard-4", "us-central1-c"),
			options:                   []expander.Option{optUpcomingRegional, optNapRegional},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// Both are scored on [us-central1-a] only (0.9) and tie, leaving the choice to the lowest-cost
			// fallback (which prefers upcoming node pools over creating new ones). Without applying backoff to
			// the upcoming node pool, it would be scored across all 3 zones (0.5) and lose to the candidate.
			expectedBestOptions: []expander.Option{optUpcomingRegional, optNapRegional},
		},
		{
			name:                      "Upcoming node pool and uncreated candidate of the same shape without backoff tie",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			backoff:                   newFakeBackoff(),
			options:                   []expander.Option{optUpcomingRegional, optNapRegional},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// Both are scored across all 3 zones: (0.9 + 0.3 + 0.3)/3 = 0.5.
			expectedBestOptions: []expander.Option{optUpcomingRegional, optNapRegional},
		},
		{
			name:                      "Upcoming node pool backed off in all zones scores 0 and loses to healthy option",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			backoff:                   newFakeBackoff().withBackedOffUncreated("n2-standard-4", "us-central1-a").withBackedOffUncreated("n2-standard-4", "us-central1-b").withBackedOffUncreated("n2-standard-4", "us-central1-c"),
			options:                   []expander.Option{optUpcomingRegional, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-4", map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.9,
					"us-central1-c": 0.9,
				})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{
					"us-central1-a": 0.1,
				})
			},
			expectedBestOptions: []expander.Option{optExisting},
		},
		{
			name:                      "Existing regional node pool with different provisioning mode (Spot) does not restrict candidate zones",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().
						SetNodePoolName("pool-spot").
						SetGceRefZone("us-central1-b").
						SetExist(true).
						SetSpec(&gkeclient.NodePoolSpec{
							MachineType: "n2-standard-4",
							Spot:        true,
							Locations:   []string{"us-central1-a", "us-central1-b", "us-central1-c"},
						}).
						Build(),
					Pods: []*v1.Pod{f.pod},
				},
				optNapRegional,
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// pool-spot is only in us-central1-b without SimilarNodeGroups (score 0.3).
			// optNapRegional has Spot: false, so it is NOT restricted to [us-central1-b].
			// optNapRegional scores across all 3 zones: (0.9+0.3+0.3)/3 = 0.5 > 0.3, so optNapRegional wins!
			expectedBestOptions: []expander.Option{optNapRegional},
		},
		{
			name:                      "Existing regional node pool with different accelerators (GPU) does not restrict candidate zones",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().
						SetNodePoolName("pool-gpu").
						SetGceRefZone("us-central1-b").
						SetExist(true).
						SetSpec(&gkeclient.NodePoolSpec{
							MachineType: "n2-standard-4",
							Accelerators: []*gke_api_beta.AcceleratorConfig{
								{AcceleratorType: "nvidia-tesla-t4", AcceleratorCount: 1},
							},
							Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
						}).
						Build(),
					Pods: []*v1.Pod{f.pod},
				},
				optNapRegional,
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// pool-gpu has a GPU, while optNapRegional does not.
			// optNapRegional is NOT restricted to [us-central1-b] and scores across all 3 zones (0.5 > 0.3).
			expectedBestOptions: []expander.Option{optNapRegional},
		},
		{
			name:                      "Existing regional node pool with different Local SSD count does not restrict candidate zones",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().
						SetNodePoolName("pool-lssd").
						SetGceRefZone("us-central1-b").
						SetExist(true).
						SetSpec(&gkeclient.NodePoolSpec{
							MachineType: "n2-standard-4",
							LocalSSDConfig: &gkeclient.LocalSSDConfig{
								LocalSsdCount: 1,
							},
							Locations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
						}).
						Build(),
					Pods: []*v1.Pod{f.pod},
				},
				optNapRegional,
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.9,
					"us-central1-b": 0.3,
					"us-central1-c": 0.3,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// pool-lssd has LocalSsdCount=1, while optNapRegional has 0.
			// optNapRegional is NOT restricted to [us-central1-b] and scores across all 3 zones (0.5 > 0.3).
			expectedBestOptions: []expander.Option{optNapRegional},
		},
		{
			name:                      "Healthy zonal-by-design same-hardware node pools do not restrict uncreated candidate zones",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b", "us-central1-c"},
			backoff:                   newFakeBackoff(),
			options:                   []expander.Option{optZonalA, optZonalB, optNapRegional},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				scores := map[string]float64{
					"us-central1-a": 0.8,
					"us-central1-b": 0.8,
					"us-central1-c": 0.2,
				}
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
				setupMockSnapshot(m, "n2-standard-4", scores)
			},
			// pool-a and pool-b are zonal by design and not backed off, so the candidate keeps all of its
			// target zones: (0.8 + 0.8 + 0.2)/3 = 0.6 < 0.8. pool-a and pool-b tie.
			expectedBestOptions: []expander.Option{optZonalA, optZonalB},
		},
		{
			name:                      "Uncreated candidate backed off in all target zones scores 0 and loses to healthy option",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b"},
			backoff:                   newFakeBackoff().withBackedOffUncreated("n2-standard-2", "us-central1-a").withBackedOffUncreated("n2-standard-2", "us-central1-b"),
			options:                   []expander.Option{optNap, optExisting},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.9, "us-central1-b": 0.9})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.6})
			},
			expectedBestOptions: []expander.Option{optExisting},
		},
		{
			name:                      "Soft ScheduleAnyway zonal topology spread does not trigger fallback and scores with fleet efficiency",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a"},
			options: []expander.Option{
				{
					NodeGroup: ngExisting,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-soft-spread"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
								},
								TopologySpreadConstraints: []v1.TopologySpreadConstraint{
									{
										MaxSkew:           1,
										TopologyKey:       v1.LabelTopologyZone,
										WhenUnsatisfiable: v1.ScheduleAnyway,
									},
								},
							},
						},
					},
				},
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.8})
			},
			expectedBestOptions: []expander.Option{
				{
					NodeGroup: ngExisting,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-soft-spread"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
								},
								TopologySpreadConstraints: []v1.TopologySpreadConstraint{
									{
										MaxSkew:           1,
										TopologyKey:       v1.LabelTopologyZone,
										WhenUnsatisfiable: v1.ScheduleAnyway,
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:                      "Zonal pod with topology.gke.io/zone triggers fallback to lowest cost",
			crds:                      []crd.CRD{f.crdRuleFleet},
			autoprovisioningLocations: []string{"us-central1-a"},
			options: []expander.Option{
				{
					NodeGroup: ngExisting,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-gke-zonal"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
									"topology.gke.io/zone":           "us-central1-a",
								},
							},
						},
					},
				},
			},
			flexAdvisorSetup: flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{
				{
					NodeGroup: ngExisting,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-gke-zonal"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
									"topology.gke.io/zone":           "us-central1-a",
								},
							},
						},
					},
				},
			},
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}

type firstOptionFallback struct{}

func (f *firstOptionFallback) BestOption(ctx context.Context, options []expander.Option, nodeInfo map[string]*framework.NodeInfo) *expander.Option {
	if len(options) == 0 {
		return nil
	}
	return &options[0]
}

func TestFleetEfficiencyMetrics(t *testing.T) {
	registerMetricsOnce.Do(metrics.RegisterAll)

	f := newTestFixture()

	// Custom fallback that returns the first option, so metrics are recorded.
	fallback := &firstOptionFallback{}

	ngTpu := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-tpu").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "ct3-hightpu-4t", TpuType: "v3"}).Build()
	optTpu := expander.Option{
		NodeGroup: ngTpu,
		Pods:      []*v1.Pod{f.pod},
		NodeCount: 1,
	}

	// Clone standard options and set NodeCount to 1 for metric testing
	optFleet1 := f.optFleet1
	optFleet1.NodeCount = 1

	optFleet2 := f.optFleet2
	optFleet2.NodeCount = 1

	optFleet1MultiNode := f.optFleet1
	optFleet1MultiNode.NodeCount = 3

	enabledPayPerPodExps := map[string]bool{
		experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
		experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
	}
	enabledTracker := optstracking.NewOptionsTracker(
		options.AutoscalingOptions{},
		experiments.NewMockManagerWithOptions(version.Version{}, enabledPayPerPodExps, nil),
	)

	ngE2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-e2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-4"}).Build()
	optPodFamilyCcc := expander.Option{
		NodeGroup: ngE2,
		NodeCount: 1,
		Pods:      []*v1.Pod{f.pod},
	}
	optAutopilotDefault := expander.Option{
		NodeGroup: ngE2,
		NodeCount: 1,
		Pods: []*v1.Pod{
			{ObjectMeta: metav1.ObjectMeta{Name: "default-ap-pod"}},
		},
	}
	optBalancedPcc := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-bal").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build(),
		NodeCount: 1,
		Pods: []*v1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "balanced-ap-pod"},
				Spec: v1.PodSpec{
					NodeSelector: map[string]string{
						gkelabels.ComputeClassLabel: "Balanced",
					},
				},
			},
		},
	}

	tests := []struct {
		name                      string
		crd                       crd.CRD
		noCrdInLister             bool
		options                   []expander.Option
		setupMock                 func(*instanceavailability.MockProvider)
		reservations              []*reservation.Reservation
		autoprovisioningLocations []string
		backoff                   base_backoff.Backoff
		autopilotEnabled          bool
		boolExperimentValues      map[string]bool
		clusterDefaultStrategy    options.ClusterDefaultAllocationStrategy
		expectedRequestedStrategy cccv1.AllocationStrategy
		expectedReason            metrics.AllocationStrategyFallbackReason
		expectedMachineType       string
		expectedSource            metrics.AllocationStrategySource
		expectedNodeCount         float64
	}{
		{
			name:                      "Fallback - FlexAdvisorNotSupported (TPU)",
			options:                   []expander.Option{optTpu},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackFlexAdvisorNotSupported,
			expectedMachineType:       "ct3-hightpu-4t",
		},
		{
			name: "Fallback - Unsupported (Zonal Pod)",
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fe1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
					NodeCount: 1,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-zonal"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
									v1.LabelTopologyZone:             "us-central1-a",
								},
							},
						},
					},
				},
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackUnsupported,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name: "Fallback - Unsupported (Zonal Pod in second option)",
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fe1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
					NodeCount: 1,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-unconstrained"},
							Spec:       v1.PodSpec{},
						},
					},
				},
				{
					NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fe2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
					NodeCount: 1,
					Pods: []*v1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "pod-zonal"},
							Spec: v1.PodSpec{
								NodeSelector: map[string]string{
									"cloud.google.com/compute-class": "test-ccc",
									v1.LabelTopologyZone:             "us-central1-a",
								},
							},
						},
					},
				},
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackUnsupported,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name: "Fallback - TieBreak (all uncreated candidates backed off in all target zones)",
			options: []expander.Option{
				{
					NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-1").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
					NodeCount: 1,
					Pods:      []*v1.Pod{f.pod},
				},
				{
					NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nap-2").SetGceRefZone("us-central1-b").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build(),
					NodeCount: 1,
					Pods:      []*v1.Pod{f.pod},
				},
			},
			autoprovisioningLocations: []string{"us-central1-a", "us-central1-b"},
			backoff:                   newFakeBackoff().withBackedOffUncreated("n1-standard-1", "us-central1-a").withBackedOffUncreated("n1-standard-1", "us-central1-b").withBackedOffUncreated("n2-standard-2", "us-central1-a").withBackedOffUncreated("n2-standard-2", "us-central1-b"),
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9, "us-central1-b": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.9, "us-central1-b": 0.9})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackTieBreak,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Fallback - MissingScore (Snapshot not found)",
			options: []expander.Option{optFleet1},
			setupMock: func(m *instanceavailability.MockProvider) {
				m.On("GetAvailabilitySnapshot", mock.Anything, mock.Anything).Return((*instanceavailability.Snapshot)(nil), errors.New("snapshot not found")).Once()
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackMissingScore,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Fallback - MissingScore (Preference score not present)",
			options: []expander.Option{optFleet1},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackMissingScore,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Fallback - Error (Invalid score < 0)",
			options: []expander.Option{optFleet1},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": -0.5})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackError,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Fallback - Error (Invalid score > 1)",
			options: []expander.Option{optFleet1},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 1.5})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackError,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:                      "Lowest Cost Strategy",
			crd:                       f.crdRuleCost,
			options:                   []expander.Option{optFleet1},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Usable Reservations",
			options: []expander.Option{optFleet1},
			reservations: []*reservation.Reservation{
				reservations.BuildAvailableReservationWithID(1, "n1-standard-1", "us-central1-a", 5),
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackReservationPresent,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Tie Break",
			options: []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.5})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.5})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackTieBreak,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Normal Code Path (Success)",
			options: []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
		},
		{
			name:    "Multi-node scale up records node count in nodes metric and 1 in scaleups metric",
			options: []expander.Option{optFleet1MultiNode, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
			expectedNodeCount:         3,
		},
		{
			name:                   "Source - Default (Cluster default fleet-efficiency)",
			crd:                    f.crdNoRules,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCluster,
		},
		{
			name:                      "Source - Default (Cluster default lowest-cost)",
			crd:                       f.crdNoRules,
			clusterDefaultStrategy:    options.ClusterDefaultAllocationStrategyLowestCost,
			options:                   []expander.Option{optFleet1},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCluster,
		},
		{
			name: "Source - ComputeClass (CCC with podFamily default)",
			crd: ccc.NewCccCrd(
				&cccv1.ComputeClass{
					ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
					Spec: cccv1.ComputeClassSpec{
						Priorities: []cccv1.Priority{
							{PodFamily: new(crdRules.GeneralPurposePodFamily)},
						},
					},
				},
				"test-project",
				true,
				crd.TestDefaultDataProvider(),
				enabledTracker,
			),
			boolExperimentValues: enabledPayPerPodExps,
			options:              []expander.Option{optPodFamilyCcc},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, "test-ccc", "e2-standard-4", map[string]float64{"us-central1-a": 0.9})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name:                 "Source - PredefinedComputeClass (Balanced on Autopilot)",
			noCrdInLister:        true,
			autopilotEnabled:     true,
			boolExperimentValues: enabledPayPerPodExps,
			options:              []expander.Option{optBalancedPcc},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, "Balanced", "n2-standard-4", map[string]float64{"us-central1-a": 0.9})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n2-standard-4",
			expectedSource:            metrics.AllocationStrategySourcePredefinedComputeClass,
		},
		{
			name:                 "Source - AutopilotWorkload (Unlabelled pod on Autopilot)",
			noCrdInLister:        true,
			autopilotEnabled:     true,
			boolExperimentValues: enabledPayPerPodExps,
			options:              []expander.Option{optAutopilotDefault},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.9})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "e2-standard-4",
			expectedSource:            metrics.AllocationStrategySourceAutopilotWorkload,
		},
		{
			name: "Source - ComputeClass (Mixed omitted and explicit lowest-cost rules override cluster default fleet-efficiency)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
					),
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyLowestCost)),
						crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
					),
				}),
			),
			clusterDefaultStrategy:    options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                   []expander.Option{optFleet1, optFleet2},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name: "Source - ComputeClass (Mixed omitted and explicit fleet-efficiency rules with cluster default fleet-efficiency)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
					),
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
						crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
					),
				}),
			),
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name: "Source - Cluster (Mixed omitted and explicit fleet-efficiency rules fall back to cluster default lowest-cost)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
					),
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
						crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
					),
				}),
			),
			clusterDefaultStrategy:    options.ClusterDefaultAllocationStrategyLowestCost,
			options:                   []expander.Option{optFleet1, optFleet2},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCluster,
		},
		{
			name: "Source - ComputeClass (Mixed omitted and explicit lowest-cost rules report compute-class source regardless of option order)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
					),
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyLowestCost)),
						crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
					),
				}),
			),
			clusterDefaultStrategy:    options.ClusterDefaultAllocationStrategyLowestCost,
			options:                   []expander.Option{optFleet1, optFleet2},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name: "Source - ComputeClass (Unmatched ScaleUpAnyway options use AllocationStrategyDefaults)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithScaleUpAnyway(),
				crd.WithAllocationStrategyDefaults(&cccv1.AllocationStrategyDefaults{
					OnDemand: new(cccv1.AllocationStrategyFleetEfficiency),
				}),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
						crdRules.WithNodePoolsRule([]string{"non-matching-pool"}),
					),
				}),
			),
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name: "Source - ComputeClass (Unmatched ScaleUpAnyway options use AllocationStrategyDefaults lowest-cost)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithScaleUpAnyway(),
				crd.WithAllocationStrategyDefaults(&cccv1.AllocationStrategyDefaults{
					OnDemand: new(cccv1.AllocationStrategyLowestCost),
				}),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
						crdRules.WithNodePoolsRule([]string{"non-matching-pool"}),
					),
				}),
			),
			clusterDefaultStrategy:    options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                   []expander.Option{optFleet1, optFleet2},
			expectedRequestedStrategy: cccv1.AllocationStrategyLowestCost,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCustomComputeClass,
		},
		{
			name: "Source - Cluster (Unmatched ScaleUpAnyway options without AllocationStrategyDefaults inherit cluster default)",
			crd: crd.NewTestCrd(
				crd.WithName("test-ccc"),
				crd.WithLabel(gkelabels.ComputeClassLabel),
				crd.WithScaleUpAnyway(),
				crd.WithRules([]crdRules.Rule{
					crdRules.NewRule(
						crdRules.WithNodePoolsRule([]string{"non-matching-pool"}),
					),
				}),
			),
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			options:                []expander.Option{optFleet1, optFleet2},
			setupMock: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.1})
			},
			expectedRequestedStrategy: cccv1.AllocationStrategyFleetEfficiency,
			expectedReason:            metrics.AllocationStrategyFallbackNone,
			expectedMachineType:       "n1-standard-1",
			expectedSource:            metrics.AllocationStrategySourceCluster,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()

			flexAdvisor := &instanceavailability.MockProvider{}
			if tc.setupMock != nil {
				tc.setupMock(flexAdvisor)
			}

			var lister *listerutils.MockCrdLister
			if tc.noCrdInLister {
				lister = listerutils.NewMockCrdListerWithLabel(nil, gkelabels.ComputeClassLabel)
			} else {
				crdToUse := f.crdRuleFleet
				if tc.crd != nil {
					crdToUse = tc.crd
				}
				lister = listerutils.NewMockCrdListerWithLabel([]crd.CRD{crdToUse}, gkelabels.ComputeClassLabel)
				lister.SetDefaultCrdName(crdToUse.Name())
			}

			var puller *gceclient.ReservationsPuller
			if len(tc.reservations) > 0 {
				puller = gceclient.NewReservationsPuller(nil, nil, nil, nil, "", false)
				puller.SetReservations(tc.reservations)
			}

			cpBuilder := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutopilotEnabled(tc.autopilotEnabled)
			if len(tc.autoprovisioningLocations) > 0 {
				cpBuilder = cpBuilder.WithAutoprovisioningLocations(tc.autoprovisioningLocations...)
			}
			cloudProvider := cpBuilder.Build()
			localSSDDiskSizeProvider := localssdsize.NewSimpleLocalSSDProvider()

			var em experiments.Manager
			if tc.boolExperimentValues != nil {
				em = experiments.NewMockManagerWithOptions(version.Version{}, tc.boolExperimentValues, nil)
			} else {
				em = experiments.NewMockManager()
			}
			clusterDefaultStrategy := tc.clusterDefaultStrategy
			if clusterDefaultStrategy == "" {
				clusterDefaultStrategy = options.ClusterDefaultAllocationStrategyLowestCost
			}
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)

			filter := NewFilter(flexAdvisor, lister, puller, fallback, cloudProvider, localSSDDiskSizeProvider, clusterDefaultStrategy, true, em, tc.backoff, optionsTracker, nil)

			// We don't care about the returned options here, just that the fallback logic was triggered and recorded metrics.
			_ = filter.BestOptions(context.TODO(), tc.options, map[string]*framework.NodeInfo{})

			expectedNodeCount := tc.expectedNodeCount
			if expectedNodeCount == 0 {
				expectedNodeCount = 1
			}
			expectedSource := tc.expectedSource
			if expectedSource == "" {
				expectedSource = metrics.AllocationStrategySourceCustomComputeClass
			}

			// Verify metrics
			count, err := metrics.GetNodesWithAllocationStrategyCountForTest(string(tc.expectedRequestedStrategy), tc.expectedReason, tc.expectedMachineType)
			assert.NoError(t, err)
			assert.Equal(t, expectedNodeCount, count)

			scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest(string(tc.expectedRequestedStrategy), tc.expectedReason, expectedSource)
			assert.NoError(t, err)
			assert.Equal(t, float64(1), scaleupCount)

			flexAdvisor.AssertExpectations(t)
		})
	}
}

func TestFleetEfficiencyFilter_Errors(t *testing.T) {
	f := newTestFixture()
	missingCccPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "missing-ccc-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: "missing-ccc",
			},
		},
	}
	podWithoutCcc := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-without-ccc"},
	}
	// failedCrdLookupLog is the prefix of the error BestOptions logs when the lister fails.
	const failedCrdLookupLog = "failed to get the CRD for pod"

	tests := []fleetEfficiencyTestCase{
		{
			name:                "Lister error (missing CRD)",
			crds:                nil,
			options:             []expander.Option{f.optFleet1, f.optFleet2},
			expectedBestOptions: []expander.Option{f.optFleet1, f.optFleet2},
			expectedErrorLog:    failedCrdLookupLog,
		},
		{
			name: "Lister error on pod in second option",
			crds: []crd.CRD{f.crdRuleFleet},
			options: []expander.Option{
				f.optFleet1,
				{NodeGroup: f.optFleet2.NodeGroup, Pods: []*v1.Pod{missingCccPod}},
			},
			expectedBestOptions: []expander.Option{
				f.optFleet1,
				{NodeGroup: f.optFleet2.NodeGroup, Pods: []*v1.Pod{missingCccPod}},
			},
			expectedErrorLog: failedCrdLookupLog,
		},
		{
			// Without CRDs the lister has no default, so podWithoutCcc resolves to a nil CRD while
			// missingCccPod still fails the lookup.
			name: "Lister error on pod in second option is not masked by pod without CRD in first option",
			crds: nil,
			options: []expander.Option{
				{NodeGroup: f.optFleet1.NodeGroup, Pods: []*v1.Pod{podWithoutCcc}},
				{NodeGroup: f.optFleet2.NodeGroup, Pods: []*v1.Pod{missingCccPod}},
			},
			expectedBestOptions: []expander.Option{
				{NodeGroup: f.optFleet1.NodeGroup, Pods: []*v1.Pod{podWithoutCcc}},
				{NodeGroup: f.optFleet2.NodeGroup, Pods: []*v1.Pod{missingCccPod}},
			},
			expectedErrorLog: failedCrdLookupLog,
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}

func TestFleetEfficiencyFilter_FallbackPrecedenceResolution(t *testing.T) {
	f := newTestFixture()

	enabledPayPerPodExps := map[string]bool{
		experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
		experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
	}
	enabledTracker := optstracking.NewOptionsTracker(
		options.AutoscalingOptions{},
		experiments.NewMockManagerWithOptions(version.Version{}, enabledPayPerPodExps, nil),
	)

	ngSpot1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-spot1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1", Spot: true}).Build()
	ngSpot2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-spot2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2", Spot: true}).Build()
	optSpot1 := expander.Option{NodeGroup: ngSpot1, Pods: []*v1.Pod{f.pod}}
	optSpot2 := expander.Option{NodeGroup: ngSpot2, Pods: []*v1.Pod{f.pod}}

	ngFlexStart1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fs1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1", FlexStart: true}).Build()
	ngFlexStart2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-fs2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2", FlexStart: true}).Build()
	optFlexStart1 := expander.Option{NodeGroup: ngFlexStart1, Pods: []*v1.Pod{f.pod}}
	optFlexStart2 := expander.Option{NodeGroup: ngFlexStart2, Pods: []*v1.Pod{f.pod}}

	ngE2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-e2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-4"}).Build()
	optE2 := expander.Option{NodeGroup: ngE2, Pods: []*v1.Pod{f.pod}}

	// Defining rules with the same priority score that mix "fleet-efficiency" and "lowest-cost"
	// is impossible in production due to CCC validation.
	// On unit test level this however makes sense for completeness, so it is covered with tests.
	tests := []fleetEfficiencyTestCase{
		{
			name: "explicit lowest-cost overrides explicit fleet-efficiency and cluster default",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyLowestCost)),
							crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
						),
						crdRules.NewRule(
							crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
							crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
						),
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-other"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2, f.optOther},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2, f.optOther},
		},
		{
			name: "explicit lowest-cost on last rule overrides cluster default fleet-efficiency",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
						),
						crdRules.NewRule(
							crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyLowestCost)),
							crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name: "omitted rule with cluster default lowest-cost overrides fleet-efficiency on sibling rule",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
						),
						crdRules.NewRule(
							crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
							crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name: "podFamily rule defaulting to fleet-efficiency with omitted sibling rule in same priorityScore falls back to lowest-cost",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							Autopilot: &cccv1.Autopilot{Enabled: true},
							Priorities: []cccv1.Priority{
								{
									PodFamily:     new(crdRules.GeneralPurposePodFamily),
									PriorityScore: new(100),
								},
								{
									MachineFamily: new("n2"),
									PriorityScore: new(100),
								},
							},
						},
					},
					"test-project",
					true,
					crd.TestDefaultDataProvider(),
					enabledTracker,
				),
			},
			options:                []expander.Option{optE2, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			boolExperimentValues:   enabledPayPerPodExps,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{optE2, f.optFleet2},
		},
		{
			name: "omitted rule with cluster default fleet-efficiency and explicit fleet-efficiency on sibling rule uses fleet-efficiency",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
						),
						crdRules.NewRule(
							crdRules.WithAllocationStrategyRule(new(cccv1.AllocationStrategyFleetEfficiency)),
							crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name: "unmatched ScaleUpAnyway options use AllocationStrategyDefaults fleet-efficiency",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							WhenUnsatisfiable: "ScaleUpAnyway",
							AllocationStrategyDefaults: &cccv1.AllocationStrategyDefaults{
								OnDemand: new(cccv1.AllocationStrategyFleetEfficiency),
							},
							Priorities: []cccv1.Priority{
								{
									AllocationStrategy: new(cccv1.AllocationStrategyFleetEfficiency),
									Nodepools:          []string{"non-matching-pool"},
								},
							},
						},
					},
					"test-project",
					false,
					crd.TestDefaultDataProvider(),
					nil,
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name: "unmatched ScaleUpAnyway options use AllocationStrategyDefaults lowest-cost overriding cluster default fleet-efficiency",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithScaleUpAnyway(),
					crd.WithAllocationStrategyDefaults(&cccv1.AllocationStrategyDefaults{
						OnDemand: new(cccv1.AllocationStrategyLowestCost),
					}),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"non-matching-pool"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{f.optFleet1, f.optFleet2},
		},
		{
			name: "unmatched ScaleUpAnyway options without AllocationStrategyDefaults inherit cluster default",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithScaleUpAnyway(),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"non-matching-pool"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
		{
			name: "unmatched ScaleUpAnyway Spot options use AllocationStrategyDefaults Spot",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithScaleUpAnyway(),
					crd.WithAllocationStrategyDefaults(&cccv1.AllocationStrategyDefaults{
						OnDemand:  new(cccv1.AllocationStrategyLowestCost),
						Spot:      new(cccv1.AllocationStrategyFleetEfficiency),
						FlexStart: new(cccv1.AllocationStrategyLowestCost),
					}),
				),
			},
			options:                []expander.Option{optSpot1, optSpot2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{optSpot2},
		},
		{
			name: "unmatched ScaleUpAnyway FlexStart options use AllocationStrategyDefaults FlexStart",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithScaleUpAnyway(),
					crd.WithAllocationStrategyDefaults(&cccv1.AllocationStrategyDefaults{
						OnDemand:  new(cccv1.AllocationStrategyLowestCost),
						Spot:      new(cccv1.AllocationStrategyLowestCost),
						FlexStart: new(cccv1.AllocationStrategyFleetEfficiency),
					}),
				),
			},
			options:                []expander.Option{optFlexStart1, optFlexStart2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			boolExperimentValues: map[string]bool{
				experiments.FlexAdvisorDWSEnabledFlag:      true,
				experiments.FlexAdvisorDWSMinCAVersionFlag: true,
			},
			flexAdvisorSetup:    defaultFlexAdvisorSetup,
			expectedBestOptions: []expander.Option{optFlexStart2},
		},
		{
			name: "matched nodepools rule with Spot node group uses AllocationStrategyDefaults Spot",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							AllocationStrategyDefaults: &cccv1.AllocationStrategyDefaults{
								OnDemand: new(cccv1.AllocationStrategyLowestCost),
								Spot:     new(cccv1.AllocationStrategyFleetEfficiency),
							},
							Priorities: []cccv1.Priority{
								{
									Nodepools:     []string{"pool-spot1", "pool-spot2"},
									PriorityScore: new(100),
								},
							},
						},
					},
					"test-project",
					false,
					crd.TestDefaultDataProvider(),
					nil,
				),
			},
			options:                []expander.Option{optSpot1, optSpot2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{optSpot2},
		},
		{
			name: "matched nodepools rule with mixed OnDemand and Spot node groups and partial AllocationStrategyDefaults resolves conflict to lowest-cost",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							AllocationStrategyDefaults: &cccv1.AllocationStrategyDefaults{
								OnDemand: new(cccv1.AllocationStrategyFleetEfficiency),
							},
							Priorities: []cccv1.Priority{
								{
									Nodepools:     []string{"pool-e2", "pool-spot1"},
									PriorityScore: new(100),
								},
							},
						},
					},
					"test-project",
					false,
					crd.TestDefaultDataProvider(),
					nil,
				),
			},
			options:                []expander.Option{optE2, optSpot1},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{optE2, optSpot1},
		},
		{
			name: "podFamily rule listed before overlapping nodepools rule in same priorityScore resolves conflict to lowest-cost",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							Autopilot: &cccv1.Autopilot{Enabled: true},
							Priorities: []cccv1.Priority{
								{
									PodFamily:     new(crdRules.GeneralPurposePodFamily),
									PriorityScore: new(100),
								},
								{
									Nodepools:     []string{"pool-e2"},
									PriorityScore: new(100),
								},
							},
						},
					},
					"test-project",
					true,
					crd.TestDefaultDataProvider(),
					enabledTracker,
				),
			},
			options:                []expander.Option{optE2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			boolExperimentValues:   enabledPayPerPodExps,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{optE2},
		},
		{
			name: "matched non-nodepools rule omitting spot does not fall through to AllocationStrategyDefaults Spot",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							AllocationStrategyDefaults: &cccv1.AllocationStrategyDefaults{
								Spot: new(cccv1.AllocationStrategyFleetEfficiency),
							},
							Priorities: []cccv1.Priority{
								{
									MachineFamily: new("n1"),
									PriorityScore: new(100),
								},
								{
									MachineFamily: new("n2"),
									PriorityScore: new(100),
								},
							},
						},
					},
					"test-project",
					false,
					crd.TestDefaultDataProvider(),
					nil,
				),
			},
			options:                []expander.Option{optSpot1, optSpot2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{optSpot1, optSpot2},
		},
		{
			name: "inherits cluster default fleet-efficiency",
			crds: []crd.CRD{
				crd.NewTestCrd(
					crd.WithName("test-ccc"),
					crd.WithLabel(gkelabels.ComputeClassLabel),
					crd.WithRules([]crdRules.Rule{
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-fe1"}),
						),
						crdRules.NewRule(
							crdRules.WithNodePoolsRule([]string{"pool-fe2"}),
						),
					}),
				),
			},
			options:                []expander.Option{f.optFleet1, f.optFleet2},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyFleetEfficiency,
			flexAdvisorSetup:       defaultFlexAdvisorSetup,
			expectedBestOptions:    []expander.Option{f.optFleet2},
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}
func setupMockSnapshotForScope(m *instanceavailability.MockProvider, scopeKey, machineType string, scores map[string]float64) {
	m.On("GetAvailabilitySnapshot", scopeKey, mock.MatchedBy(func(s string) bool {
		return strings.Contains(s, machineType)
	})).Return(
		instanceavailability.NewSnapshot(m, scopeKey, machineType, "guidance", "", nil, scores),
		nil,
	).Once()
}

func TestFleetEfficiencyFilter_PayPerPodWorkloads(t *testing.T) {
	defaultX86Pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "default-x86-pod"},
	}
	defaultArmPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "default-arm-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				v1.LabelArchStable: "arm64",
			},
		},
	}
	defaultMultiArchPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "default-multi-arch-pod"},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{
				NodeAffinity: &v1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{
							{
								MatchExpressions: []v1.NodeSelectorRequirement{
									{
										Key:      v1.LabelArchStable,
										Operator: v1.NodeSelectorOpIn,
										Values:   []string{"arm64", "amd64"},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	balancedPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "balanced-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: "Balanced",
			},
		},
	}
	scaleOutPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "scaleout-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: "Scale-Out",
			},
		},
	}
	performancePod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "performance-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: "Performance",
			},
		},
	}
	excludedMachineFamilyPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-mf-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.MachineFamilyLabel: "n2",
			},
		},
	}
	excludedBalancedPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded-balanced-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel:      "Balanced",
				gkelabels.EphemeralLocalSsdLabel: "true",
			},
		},
	}
	cccPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "ccc-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: "test-ccc",
			},
		},
	}
	// generalPurposeCccPod selects a user Custom ComputeClass named "general-purpose",
	// while unlabelled x86 Autopilot pods resolve to the synthetic
	// "autopilot-fake-ccc-general-purpose" CRD, so mixing the two across options resolves to
	// different CRDs and is ambiguous.
	generalPurposeCccPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "general-purpose-ccc-pod"},
		Spec: v1.PodSpec{
			NodeSelector: map[string]string{
				gkelabels.ComputeClassLabel: crdRules.GeneralPurposePodFamily,
			},
		},
	}
	generalPurposeCcc := crd.NewTestCrd(
		crd.WithName(crdRules.GeneralPurposePodFamily),
		crd.WithLabel(gkelabels.ComputeClassLabel),
	)
	// asReplicaOf returns a copy of pod owned by the given controller. Controllers such as a
	// StatefulSet mid-rollout or a ProvisioningRequest with several PodSets own pods of different
	// templates under one UID, so resolveOptionsCrd inspects every distinct pod regardless of its
	// owner; the cases below pin that sharing a controller grants no shortcut.
	asReplicaOf := func(pod *v1.Pod, controller types.UID) *v1.Pod {
		replica := pod.DeepCopy()
		replica.Name = pod.Name + "-" + string(controller)
		replica.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: string(controller), UID: controller, Controller: ptr.To(true)}}
		return replica
	}
	x86ReplicaOfRsA := asReplicaOf(defaultX86Pod, "rs-a")
	armReplicaOfRsA := asReplicaOf(defaultArmPod, "rs-a")
	armReplicaOfRsB := asReplicaOf(defaultArmPod, "rs-b")
	payPerPodReplicaOfProvReqA := asReplicaOf(defaultX86Pod, "provreq-a")
	vmBilledReplicaOfProvReqA := asReplicaOf(excludedMachineFamilyPod, "provreq-a")

	ng1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-1").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-4"}).Build()
	ng2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-2").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-8"}).Build()
	armNg1 := gke.NewTestGkeMigBuilder().SetNodePoolName("arm-pool-1").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "c4a-standard-4"}).Build()
	armNg2 := gke.NewTestGkeMigBuilder().SetNodePoolName("arm-pool-2").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "c4a-standard-8"}).Build()
	balNg1 := gke.NewTestGkeMigBuilder().SetNodePoolName("bal-pool-1").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-4"}).Build()
	balNg2 := gke.NewTestGkeMigBuilder().SetNodePoolName("bal-pool-2").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-8"}).Build()
	soNg1 := gke.NewTestGkeMigBuilder().SetNodePoolName("so-pool-1").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "t2d-standard-4"}).Build()
	soNg2 := gke.NewTestGkeMigBuilder().SetNodePoolName("so-pool-2").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "t2d-standard-8"}).Build()

	makeOptions := func(pod *v1.Pod) (expander.Option, expander.Option) {
		return expander.Option{NodeGroup: ng1, Pods: []*v1.Pod{pod}},
			expander.Option{NodeGroup: ng2, Pods: []*v1.Pod{pod}}
	}

	x86Opt1, x86Opt2 := makeOptions(defaultX86Pod)
	armOpt1 := expander.Option{NodeGroup: armNg1, Pods: []*v1.Pod{defaultArmPod}}
	armOpt2 := expander.Option{NodeGroup: armNg2, Pods: []*v1.Pod{defaultArmPod}}
	multiArchX86Opt := expander.Option{NodeGroup: ng1, Pods: []*v1.Pod{defaultMultiArchPod}}
	multiArchArmOpt := expander.Option{NodeGroup: armNg1, Pods: []*v1.Pod{defaultMultiArchPod}}
	balOpt1 := expander.Option{NodeGroup: balNg1, Pods: []*v1.Pod{balancedPod}}
	balOpt2 := expander.Option{NodeGroup: balNg2, Pods: []*v1.Pod{balancedPod}}
	soOpt1 := expander.Option{NodeGroup: soNg1, Pods: []*v1.Pod{scaleOutPod}}
	soOpt2 := expander.Option{NodeGroup: soNg2, Pods: []*v1.Pod{scaleOutPod}}
	perfOpt1, perfOpt2 := makeOptions(performancePod)
	exclOpt1, exclOpt2 := makeOptions(excludedMachineFamilyPod)
	exclBalOpt1, exclBalOpt2 := makeOptions(excludedBalancedPod)
	cccOpt1, cccOpt2 := makeOptions(cccPod)
	generalPurposeCccOpt1, _ := makeOptions(generalPurposeCccPod)

	enabledExps := map[string]bool{
		experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
		experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
	}
	enabledTracker := optstracking.NewOptionsTracker(
		options.AutoscalingOptions{},
		experiments.NewMockManagerWithOptions(version.Version{}, enabledExps, nil),
	)

	tests := []fleetEfficiencyTestCase{
		{
			name:                   "Default Autopilot x86 pod with experiment enabled synthesizes general-purpose CRD and scores options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{x86Opt1, x86Opt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.3})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			expectedBestOptions: []expander.Option{x86Opt2},
		},
		{
			name:                   "Default Autopilot ARM pod with experiment enabled synthesizes unified general-purpose CRD and scores options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{armOpt1, armOpt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-4", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-8", map[string]float64{"us-central1-a": 0.4})
			},
			expectedBestOptions: []expander.Option{armOpt1},
		},
		{
			name:                   "Default Autopilot multi-arch pod with experiment enabled synthesizes unified general-purpose CRD and scores x86 and ARM options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{multiArchX86Opt, multiArchArmOpt},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.4})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-4", map[string]float64{"us-central1-a": 0.9})
			},
			expectedBestOptions: []expander.Option{multiArchArmOpt},
		},
		{
			name:                   "Predefined Compute Class Balanced on Autopilot with experiment enabled synthesizes PCC CRD and scores options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{balOpt1, balOpt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, "Balanced", "n2-standard-4", map[string]float64{"us-central1-a": 0.2})
				setupMockSnapshotForScope(m, "Balanced", "n2-standard-8", map[string]float64{"us-central1-a": 0.7})
			},
			expectedBestOptions: []expander.Option{balOpt2},
		},
		{
			name:                   "Predefined Compute Class Scale-Out on Autopilot with experiment enabled synthesizes PCC CRD and scores options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{soOpt1, soOpt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, "Scale-Out", "t2d-standard-4", map[string]float64{"us-central1-a": 0.6})
				setupMockSnapshotForScope(m, "Scale-Out", "t2d-standard-8", map[string]float64{"us-central1-a": 0.1})
			},
			expectedBestOptions: []expander.Option{soOpt1},
		},
		{
			name:             "Predefined Compute Class Balanced when FlexAdvisorPCCSupport is disabled skips FA",
			autopilotEnabled: true,
			boolExperimentValues: map[string]bool{
				experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
				experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
				experiments.FlexAdvisorPCCSupportEnabledFlag:         false,
			},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{balOpt1, balOpt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{balOpt1, balOpt2},
		},
		{
			name:                   "Non-pay-per-pod PCC Performance on Autopilot skips FA",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{perfOpt1, perfOpt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{perfOpt1, perfOpt2},
		},
		{
			name:                   "Default Autopilot pod with VM-based billing exclusion skips FA",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{exclOpt1, exclOpt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{exclOpt1, exclOpt2},
		},
		{
			name:                   "Balanced PCC pod with VM-based billing exclusion skips FA",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{exclBalOpt1, exclBalOpt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{exclBalOpt1, exclBalOpt2},
		},
		{
			name:                   "Default pod on Standard cluster (non-Autopilot) skips FA",
			autopilotEnabled:       false,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{x86Opt1, x86Opt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{x86Opt1, x86Opt2},
		},
		{
			name:                   "Default Autopilot pod when PayPerPodFleetEfficiency experiment disabled skips FA",
			autopilotEnabled:       true,
			boolExperimentValues:   map[string]bool{experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: false},
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{x86Opt1, x86Opt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{x86Opt1, x86Opt2},
		},
		{
			name: "CCC with podFamily rule without explicit strategy activates fleet-efficiency over lowest-cost cluster default",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							Priorities: []cccv1.Priority{
								{PodFamily: new(crdRules.GeneralPurposePodFamily)},
							},
						},
					},
					"test-project",
					true,
					crd.TestDefaultDataProvider(),
					enabledTracker,
				),
			},
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{cccOpt1, cccOpt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, "test-ccc", "e2-standard-4", map[string]float64{"us-central1-a": 0.2})
				setupMockSnapshotForScope(m, "test-ccc", "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			expectedBestOptions: []expander.Option{cccOpt2},
		},
		{
			name: "CCC with podFamily rule and explicit lowest-cost rule in same priority group respects lowest-cost precedence",
			crds: []crd.CRD{
				ccc.NewCccCrd(
					&cccv1.ComputeClass{
						ObjectMeta: metav1.ObjectMeta{Name: "test-ccc"},
						Spec: cccv1.ComputeClassSpec{
							Priorities: []cccv1.Priority{
								{
									PodFamily:     new(crdRules.GeneralPurposePodFamily),
									PriorityScore: new(100),
								},
								{
									AllocationStrategy: new(cccv1.AllocationStrategyLowestCost),
									Nodepools:          []string{"pool-2"},
									PriorityScore:      new(100),
								},
							},
						},
					},
					"test-project",
					true,
					crd.TestDefaultDataProvider(),
					enabledTracker,
				),
			},
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{cccOpt1, cccOpt2},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{cccOpt1, cccOpt2},
		},
		{
			name:                   "Mixed x86 and ARM default Autopilot pods across expansion options (ARM first, x86 second) share unified CRD and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{armOpt1, x86Opt1},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-4", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.4})
			},
			expectedBestOptions: []expander.Option{armOpt1},
		},
		{
			name:                   "Mixed x86 and ARM default Autopilot pods across expansion options (x86 first, ARM second) share unified CRD and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{x86Opt1, armOpt1},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.8})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-4", map[string]float64{"us-central1-a": 0.3})
			},
			expectedBestOptions: []expander.Option{x86Opt1},
		},
		{
			name:                   "Mixed x86, ARM, and multi-arch default Autopilot pods across options share unified CRD and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{defaultX86Pod, defaultMultiArchPod}},
				{NodeGroup: armNg1, Pods: []*v1.Pod{defaultArmPod, defaultMultiArchPod}},
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.85})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "c4a-standard-4", map[string]float64{"us-central1-a": 0.4})
			},
			expectedBestOptions: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{defaultX86Pod, defaultMultiArchPod}},
			},
		},
		{
			name:                   "Ambiguous pay-per-pod and VM-billed pods across expansion options (pay-per-pod first) falls back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{x86Opt1, exclOpt1},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{x86Opt1, exclOpt1},
			expectedErrorLog:       ambiguousComputeClassLog,
		},
		{
			name:                   "Ambiguous pay-per-pod and VM-billed pods across expansion options (VM-billed first) falls back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{exclOpt1, x86Opt1},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{exclOpt1, x86Opt1},
			expectedErrorLog:       ambiguousComputeClassLog,
		},
		{
			name:                   "Ambiguous pay-per-pod and VM-billed pods within a single expansion option falls back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{defaultX86Pod, excludedMachineFamilyPod}},
				{NodeGroup: ng2, Pods: []*v1.Pod{defaultX86Pod, excludedMachineFamilyPod}},
			},
			flexAdvisorSetup: flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{defaultX86Pod, excludedMachineFamilyPod}},
				{NodeGroup: ng2, Pods: []*v1.Pod{defaultX86Pod, excludedMachineFamilyPod}},
			},
			expectedErrorLog: ambiguousComputeClassLog,
		},
		{
			name:                   "Ambiguous Balanced PCC pay-per-pod and VM-billed pods across expansion options falls back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options:                []expander.Option{balOpt1, exclBalOpt1},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{balOpt1, exclBalOpt1},
			expectedErrorLog:       ambiguousComputeClassLog,
		},
		{
			name:                   "Multiple distinct Autopilot x86 pods with same virtual CRD are not ambiguous and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{
					NodeGroup: ng1,
					Pods: []*v1.Pod{
						defaultX86Pod,
						{ObjectMeta: metav1.ObjectMeta{Name: "default-x86-pod-2"}},
					},
				},
				{
					NodeGroup: ng2,
					Pods: []*v1.Pod{
						defaultX86Pod,
						{ObjectMeta: metav1.ObjectMeta{Name: "default-x86-pod-2"}},
					},
				},
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.3})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			expectedBestOptions: []expander.Option{
				{
					NodeGroup: ng2,
					Pods: []*v1.Pod{
						defaultX86Pod,
						{ObjectMeta: metav1.ObjectMeta{Name: "default-x86-pod-2"}},
					},
				},
			},
		},
		{
			name:                   "Mixed x86 and ARM replicas of the same controller share unified CRD and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsA}},
				{NodeGroup: ng2, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsA}},
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.3})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			expectedBestOptions: []expander.Option{
				{NodeGroup: ng2, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsA}},
			},
		},
		{
			name:                   "Ambiguous pay-per-pod and VM-billed pods owned by the same multi-template controller fall back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{payPerPodReplicaOfProvReqA, vmBilledReplicaOfProvReqA}},
				{NodeGroup: ng2, Pods: []*v1.Pod{payPerPodReplicaOfProvReqA, vmBilledReplicaOfProvReqA}},
			},
			flexAdvisorSetup: flexAdvisorNotCalledSetup,
			expectedBestOptions: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{payPerPodReplicaOfProvReqA, vmBilledReplicaOfProvReqA}},
				{NodeGroup: ng2, Pods: []*v1.Pod{payPerPodReplicaOfProvReqA, vmBilledReplicaOfProvReqA}},
			},
			expectedErrorLog: ambiguousComputeClassLog,
		},
		{
			name:                   "Mixed x86 and ARM replicas of different controllers within a single expansion option share unified CRD and score options",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			options: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsB}},
				{NodeGroup: ng2, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsB}},
			},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.9})
				setupMockSnapshotForScope(m, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.4})
			},
			expectedBestOptions: []expander.Option{
				{NodeGroup: ng1, Pods: []*v1.Pod{x86ReplicaOfRsA, armReplicaOfRsB}},
			},
		},
		{
			name:                   "Ambiguous ComputeClass across expansion options (user general-purpose Custom ComputeClass and synthetic autopilot-fake-ccc-general-purpose CRD) falls back to lowest-cost",
			autopilotEnabled:       true,
			boolExperimentValues:   enabledExps,
			clusterDefaultStrategy: options.ClusterDefaultAllocationStrategyLowestCost,
			crds:                   []crd.CRD{generalPurposeCcc},
			noDefaultCrd:           true,
			options:                []expander.Option{generalPurposeCccOpt1, x86Opt1},
			flexAdvisorSetup:       flexAdvisorNotCalledSetup,
			expectedBestOptions:    []expander.Option{generalPurposeCccOpt1, x86Opt1},
			expectedErrorLog:       ambiguousComputeClassLog,
		},
	}

	for _, tc := range tests {
		runFleetEfficiencyTest(t, tc)
	}
}

func TestGetPodCrd_NilCloudProviderAndNilPod(t *testing.T) {
	em := experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
		experiments.PayPerPodFleetEfficiencyEnabledFlag:      true,
		experiments.PayPerPodFleetEfficiencyMinCAVersionFlag: true,
	}, nil)
	filter := &fleetEfficiencyFilter{
		cccLister:          listerutils.NewMockCrdListerWithLabel(nil, gkelabels.ComputeClassLabel),
		experimentsManager: em,
		cloudProvider:      nil,
	}
	gotCrd, gotSource, err := filter.getPodCrd(&v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod"}})
	assert.NoError(t, err)
	assert.Nil(t, gotCrd)
	assert.Equal(t, metrics.AllocationStrategySourceUnknown, gotSource)

	gotCrd, gotSource, err = filter.getPodCrd(nil)
	assert.NoError(t, err)
	assert.Nil(t, gotCrd)
	assert.Equal(t, metrics.AllocationStrategySourceUnknown, gotSource)
}

func TestFleetEfficiencyFilter_BinpackerExpanderAwaitBudget(t *testing.T) {
	defaultX86Pod := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "default-x86-pod"}}
	ng1 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-1").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-4"}).Build()
	ng2 := gke.NewTestGkeMigBuilder().SetNodePoolName("pool-2").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "e2-standard-8"}).Build()
	x86Opt1 := expander.Option{NodeGroup: ng1, Pods: []*v1.Pod{defaultX86Pod}}
	x86Opt2 := expander.Option{NodeGroup: ng2, Pods: []*v1.Pod{defaultX86Pod}}

	testCases := []struct {
		name               string
		binpackerBlock     bool
		budgetPreConsumed  bool
		flexAdvisorSetup   func(*instanceavailability.MockProvider)
		wantBestOptions    []expander.Option
		wantTimeoutUsedEnd bool
	}{
		{
			name:              "binpacker block enabled and budget unused - awaits general-purpose once across options and marks budget used",
			binpackerBlock:    true,
			budgetPreConsumed: false,
			flexAdvisorSetup: func(flexAdvisor *instanceavailability.MockProvider) {
				flexAdvisor.On("AwaitAvailabilitySnapshotWithTimeout", ccc.AutopilotPodFamilyCrdName, mock.MatchedBy(func(s string) bool {
					return strings.Contains(s, "e2-standard-4")
				}), 3*time.Second).Return(
					instanceavailability.NewSnapshot(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", "guidance", "", nil, map[string]float64{"us-central1-a": 0.3}),
					nil,
				).Once()
				setupMockSnapshotForScope(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			wantBestOptions:    []expander.Option{x86Opt2},
			wantTimeoutUsedEnd: true,
		},
		{
			name:              "binpacker block enabled and budget already consumed by binpacker - does not await again in FE expander",
			binpackerBlock:    true,
			budgetPreConsumed: true,
			flexAdvisorSetup: func(flexAdvisor *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.3})
				setupMockSnapshotForScope(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			wantBestOptions:    []expander.Option{x86Opt2},
			wantTimeoutUsedEnd: true,
		},
		{
			name:              "binpacker block disabled - does not await and leaves budget unused",
			binpackerBlock:    false,
			budgetPreConsumed: false,
			flexAdvisorSetup: func(flexAdvisor *instanceavailability.MockProvider) {
				setupMockSnapshotForScope(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-4", map[string]float64{"us-central1-a": 0.3})
				setupMockSnapshotForScope(flexAdvisor, ccc.AutopilotPodFamilyCrdName, "e2-standard-8", map[string]float64{"us-central1-a": 0.8})
			},
			wantBestOptions:    []expander.Option{x86Opt2},
			wantTimeoutUsedEnd: false,
		},
		{
			name:              "AwaitAvailabilitySnapshotWithTimeout returns error - marks budget used and falls back without querying second option",
			binpackerBlock:    true,
			budgetPreConsumed: false,
			flexAdvisorSetup: func(flexAdvisor *instanceavailability.MockProvider) {
				flexAdvisor.On("AwaitAvailabilitySnapshotWithTimeout", ccc.AutopilotPodFamilyCrdName, mock.MatchedBy(func(s string) bool {
					return strings.Contains(s, "e2-standard-4")
				}), 3*time.Second).Return(
					(*instanceavailability.Snapshot)(nil),
					errors.New("timeout waiting for initial fetch"),
				).Once()
			},
			wantBestOptions:    []expander.Option{x86Opt1, x86Opt2},
			wantTimeoutUsedEnd: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			em := experiments.NewMockManagerWithOptions(version.Version{}, map[string]bool{
				experiments.PayPerPodFleetEfficiencyEnabledFlag:       true,
				experiments.PayPerPodFleetEfficiencyMinCAVersionFlag:  true,
				experiments.FlexAdvisorBinpackerBlockEnabledFlag:      tc.binpackerBlock,
				experiments.FlexAdvisorBinpackerBlockMinCAVersionFlag: tc.binpackerBlock,
			}, nil)
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)

			flexAdvisor := new(instanceavailability.MockProvider)
			tc.flexAdvisorSetup(flexAdvisor)

			awaitBudget := flexadvisor.NewBinpackerExpanderAwaitBudget(em)
			if tc.budgetPreConsumed {
				awaitBudget.Consume()
			}

			cloudProvider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutopilotEnabled(true).
				Build()

			lister := listerutils.NewMockCrdListerWithLabel(nil, gkelabels.ComputeClassLabel)
			filter := NewFilter(
				flexAdvisor,
				lister,
				nil,
				nil,
				cloudProvider,
				localssdsize.NewSimpleLocalSSDProvider(),
				options.ClusterDefaultAllocationStrategyLowestCost,
				true,
				em,
				nil,
				optionsTracker,
				awaitBudget,
			)

			best := filter.BestOptions(t.Context(), []expander.Option{x86Opt1, x86Opt2}, map[string]*framework.NodeInfo{})
			assert.Equal(t, tc.wantBestOptions, best)
			assert.Equal(t, tc.wantTimeoutUsedEnd, awaitBudget.IsUsed())
			flexAdvisor.AssertExpectations(t)
		})
	}
}

type recordingFallback struct {
	called            bool
	received          []expander.Option
	selectNodeGroupID string
	returnNil         bool
}

func (r *recordingFallback) BestOption(_ context.Context, candidates []expander.Option, _ map[string]*framework.NodeInfo) *expander.Option {
	r.called = true
	r.received = append([]expander.Option(nil), candidates...)
	if r.returnNil || len(candidates) == 0 {
		return nil
	}
	selected := candidates[0]
	if r.selectNodeGroupID != "" {
		for _, opt := range candidates {
			if opt.NodeGroup != nil && opt.NodeGroup.Id() == r.selectNodeGroupID {
				selected = opt
				break
			}
		}
	}
	return &selected
}

func TestFleetEfficiencyFilter_ScoreGuards(t *testing.T) {
	registerMetricsOnce.Do(metrics.RegisterAll)
	f := newTestFixture()

	optUncreated1 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-1").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
		Pods:      []*v1.Pod{f.pod},
		NodeCount: 1,
	}
	optUncreated2 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-2").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build(),
		Pods:      []*v1.Pod{f.pod},
		NodeCount: 1,
	}

	opt1 := f.optFleet1
	opt1.NodeCount = 1
	opt2 := f.optFleet2
	opt2.NodeCount = 1
	optOther := f.optOther
	optOther.NodeCount = 1

	tests := []struct {
		name               string
		options            []expander.Option
		backoff            base_backoff.Backoff
		flexAdvisorSetup   func(*instanceavailability.MockProvider)
		wantFallbackCalled bool
		wantFallbackInput  []expander.Option
		wantBestOptions    []expander.Option
		wantReason         metrics.AllocationStrategyFallbackReason
	}{
		{
			name:    "backed-off option excluded when healthy option scores 0",
			options: []expander.Option{opt1, optUncreated2},
			backoff: newFakeBackoff().
				withBackedOffUncreated("n2-standard-2", "us-central1-a").
				withBackedOffUncreated("n2-standard-2", "us-central1-b"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.0})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.90, "us-central1-b": 0.90})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:    "tied healthy options at 0 exclude backed-off option before fallback",
			options: []expander.Option{opt1, optOther, optUncreated2},
			backoff: newFakeBackoff().
				withBackedOffUncreated("n2-standard-2", "us-central1-a").
				withBackedOffUncreated("n2-standard-2", "us-central1-b"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.0})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.0})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.90, "us-central1-b": 0.90})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{opt1, optOther},
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
		{
			name:    "all backed-off options still tie-break via fallback",
			options: []expander.Option{optUncreated1, optUncreated2},
			backoff: newFakeBackoff().
				withBackedOffUncreated("n1-standard-1", "us-central1-a").
				withBackedOffUncreated("n1-standard-1", "us-central1-b").
				withBackedOffUncreated("n2-standard-2", "us-central1-a").
				withBackedOffUncreated("n2-standard-2", "us-central1-b"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.90, "us-central1-b": 0.90})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80, "us-central1-b": 0.80})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{optUncreated1, optUncreated2},
			wantBestOptions:    []expander.Option{optUncreated1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
		{
			name:    "NaN preference score triggers error fallback",
			options: []expander.Option{opt1, opt2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": math.NaN()})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{opt1, opt2},
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackError,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()

			flexAdvisor := &instanceavailability.MockProvider{}
			tc.flexAdvisorSetup(flexAdvisor)

			lister := listerutils.NewMockCrdListerWithLabel([]crd.CRD{f.crdRuleFleet}, gkelabels.ComputeClassLabel)
			lister.SetDefaultCrdName(f.crdRuleFleet.Name())

			cloudProvider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutoprovisioningLocations("us-central1-a", "us-central1-b").
				Build()

			em := experiments.NewMockManager()
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)
			fallback := &recordingFallback{}

			filter := NewFilter(
				flexAdvisor,
				lister,
				nil,
				fallback,
				cloudProvider,
				localssdsize.NewSimpleLocalSSDProvider(),
				options.ClusterDefaultAllocationStrategyLowestCost,
				true,
				em,
				tc.backoff,
				optionsTracker,
				nil,
			)

			got := filter.BestOptions(t.Context(), tc.options, map[string]*framework.NodeInfo{})
			assert.ElementsMatch(t, tc.wantBestOptions, got)
			assert.Equal(t, tc.wantFallbackCalled, fallback.called)
			if tc.wantFallbackCalled {
				assert.ElementsMatch(t, tc.wantFallbackInput, fallback.received)
			}

			scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest(
				string(cccv1.AllocationStrategyFleetEfficiency),
				tc.wantReason,
				metrics.AllocationStrategySourceCustomComputeClass,
			)
			assert.NoError(t, err)
			assert.Equal(t, float64(1), scaleupCount)
			flexAdvisor.AssertExpectations(t)
		})
	}
}

func TestFleetEfficiencyFilter_ScoreTolerance(t *testing.T) {
	registerMetricsOnce.Do(metrics.RegisterAll)
	fixture := newTestFixture()

	optUncreated2 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-2").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}

	opt1 := fixture.optFleet1
	opt1.NodeCount = 1
	opt2 := fixture.optFleet2
	opt2.NodeCount = 1
	opt3 := fixture.optOther
	opt3.NodeCount = 1

	tests := []struct {
		name               string
		toleranceFlag      string
		options            []expander.Option
		backoff            base_backoff.Backoff
		flexAdvisorSetup   func(*instanceavailability.MockProvider)
		wantFallbackCalled bool
		wantFallbackInput  []expander.Option
		wantBestOptions    []expander.Option
		wantReason         metrics.AllocationStrategyFallbackReason
	}{
		{
			name:    "flag unset uses default 1e-6 and picks highest score directly",
			options: []expander.Option{opt1, opt2, opt3},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.74})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:          "widened tolerance admits near-best option and tie-breaks via fallback",
			toleranceFlag: "0.05",
			options:       []expander.Option{opt1, opt2, opt3},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.74})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{opt1, opt2},
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
		{
			name:          "max tolerance 0.1 admits option within 0.1 and excludes beyond 0.1",
			toleranceFlag: "0.1",
			options:       []expander.Option{opt1, opt2, opt3},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.71})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.69})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{opt1, opt2},
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
		{
			name:          "backed-off option excluded when healthy option scores below tolerance",
			toleranceFlag: "0.05",
			options:       []expander.Option{opt1, optUncreated2},
			backoff:       newFakeBackoff().withBackedOffUncreated("n2-standard-2", "us-central1-a"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.04})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.90})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:          "out-of-range tolerance falls back to default 1e-6",
			toleranceFlag: "0.15",
			options:       []expander.Option{opt1, opt2, opt3},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.7999992})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.799998})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{opt1, opt2},
			wantBestOptions:    []expander.Option{opt1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()

			flexAdvisor := &instanceavailability.MockProvider{}
			tc.flexAdvisorSetup(flexAdvisor)

			lister := listerutils.NewMockCrdListerWithLabel([]crd.CRD{fixture.crdRuleFleet}, gkelabels.ComputeClassLabel)
			lister.SetDefaultCrdName(fixture.crdRuleFleet.Name())

			cloudProvider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutoprovisioningLocations("us-central1-a").
				Build()

			var stringFlags map[string]string
			if tc.toleranceFlag != "" {
				stringFlags = map[string]string{
					experiments.FleetEfficiencyStrategyScoreToleranceFlag: tc.toleranceFlag,
				}
			}
			em := experiments.NewMockManagerWithOptions(version.Version{}, nil, stringFlags)
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)
			fallback := &recordingFallback{}

			filter := NewFilter(
				flexAdvisor,
				lister,
				nil,
				fallback,
				cloudProvider,
				localssdsize.NewSimpleLocalSSDProvider(),
				options.ClusterDefaultAllocationStrategyLowestCost,
				true,
				em,
				tc.backoff,
				optionsTracker,
				nil,
			)

			got := filter.BestOptions(t.Context(), tc.options, map[string]*framework.NodeInfo{})
			assert.ElementsMatch(t, tc.wantBestOptions, got)
			assert.Equal(t, tc.wantFallbackCalled, fallback.called)
			if tc.wantFallbackCalled {
				assert.ElementsMatch(t, tc.wantFallbackInput, fallback.received)
			}

			scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest(
				string(cccv1.AllocationStrategyFleetEfficiency),
				tc.wantReason,
				metrics.AllocationStrategySourceCustomComputeClass,
			)
			assert.NoError(t, err)
			assert.Equal(t, float64(1), scaleupCount)
			flexAdvisor.AssertExpectations(t)
		})
	}
}

func TestFleetEfficiencyFilter_ExistingNodeGroupScoreBonus(t *testing.T) {
	registerMetricsOnce.Do(metrics.RegisterAll)
	fixture := newTestFixture()

	optExisting1 := fixture.optFleet1
	optExisting1.NodeCount = 1
	optExisting2 := fixture.optFleet2
	optExisting2.NodeCount = 1
	optUpcoming := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().
			SetUpcoming().
			SetNodePoolName("pool-upcoming").
			SetGceRefZone("us-central1-a").
			SetAutoprovisioned(true).
			SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-4"}).
			Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optNew := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().
			SetNodePoolName("pool-new").
			SetGceRefZone("us-central1-a").
			SetExist(false).
			SetAutoprovisioned(true).
			SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).
			Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}

	tests := []struct {
		name               string
		bonusFlag          string
		toleranceFlag      string
		options            []expander.Option
		backoff            base_backoff.Backoff
		flexAdvisorSetup   func(*instanceavailability.MockProvider)
		wantFallbackCalled bool
		wantFallbackInput  []expander.Option
		wantBestOptions    []expander.Option
		wantReason         metrics.AllocationStrategyFallbackReason
	}{
		{
			name:    "flag unset uses default 0 and picks higher-scoring new node group",
			options: []expander.Option{optExisting1, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optNew},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:      "bonus lets existing node group beat higher-scoring new node group",
			bonusFlag: "0.05",
			options:   []expander.Option{optExisting1, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optExisting1},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:      "bonus lets upcoming node group beat higher-scoring new node group",
			bonusFlag: "0.05",
			options:   []expander.Option{optUpcoming, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optUpcoming},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:      "new node group still wins when raw gap exceeds bonus",
			bonusFlag: "0.05",
			options:   []expander.Option{optExisting1, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.74})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optNew},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:      "bonus is not capped at 1.0 and preserves ordering between existing node groups",
			bonusFlag: "0.05",
			options:   []expander.Option{optExisting1, optExisting2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.95})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.99})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optExisting2},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:      "backed-off upcoming option is excluded even with bonus enabled",
			bonusFlag: "0.05",
			options:   []expander.Option{optUpcoming, optNew},
			backoff:   newFakeBackoff().withBackedOffUncreated("n1-standard-4", "us-central1-a"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.90})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.04})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optNew},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
		{
			name:          "bonus combines with score tolerance for tie-break fallback",
			bonusFlag:     "0.05",
			toleranceFlag: "0.03",
			options:       []expander.Option{optExisting1, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.73})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: true,
			wantFallbackInput:  []expander.Option{optExisting1, optNew},
			wantBestOptions:    []expander.Option{optExisting1},
			wantReason:         metrics.AllocationStrategyFallbackTieBreak,
		},
		{
			name:      "out-of-range bonus falls back to default 0",
			bonusFlag: "1.5",
			options:   []expander.Option{optExisting1, optNew},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantFallbackCalled: false,
			wantBestOptions:    []expander.Option{optNew},
			wantReason:         metrics.AllocationStrategyFallbackNone,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()

			flexAdvisor := &instanceavailability.MockProvider{}
			tc.flexAdvisorSetup(flexAdvisor)

			lister := listerutils.NewMockCrdListerWithLabel([]crd.CRD{fixture.crdRuleFleet}, gkelabels.ComputeClassLabel)
			lister.SetDefaultCrdName(fixture.crdRuleFleet.Name())

			cloudProvider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutoprovisioningLocations("us-central1-a").
				Build()

			var stringFlags map[string]string
			if tc.bonusFlag != "" || tc.toleranceFlag != "" {
				stringFlags = map[string]string{}
				if tc.bonusFlag != "" {
					stringFlags[experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag] = tc.bonusFlag
				}
				if tc.toleranceFlag != "" {
					stringFlags[experiments.FleetEfficiencyStrategyScoreToleranceFlag] = tc.toleranceFlag
				}
			}
			em := experiments.NewMockManagerWithOptions(version.Version{}, nil, stringFlags)
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)
			fallback := &recordingFallback{}

			filter := NewFilter(
				flexAdvisor,
				lister,
				nil,
				fallback,
				cloudProvider,
				localssdsize.NewSimpleLocalSSDProvider(),
				options.ClusterDefaultAllocationStrategyLowestCost,
				true,
				em,
				tc.backoff,
				optionsTracker,
				nil,
			)

			got := filter.BestOptions(t.Context(), tc.options, map[string]*framework.NodeInfo{})
			assert.ElementsMatch(t, tc.wantBestOptions, got)
			assert.Equal(t, tc.wantFallbackCalled, fallback.called)
			if tc.wantFallbackCalled {
				assert.ElementsMatch(t, tc.wantFallbackInput, fallback.received)
			}

			scaleupCount, err := metrics.GetScaleupsWithAllocationStrategyCountForTest(
				string(cccv1.AllocationStrategyFleetEfficiency),
				tc.wantReason,
				metrics.AllocationStrategySourceCustomComputeClass,
			)
			assert.NoError(t, err)
			assert.Equal(t, float64(1), scaleupCount)
			flexAdvisor.AssertExpectations(t)
		})
	}
}

func totalScoreGapSamples(getter func(metrics.FleetEfficiencyNodeGroupType, metrics.FleetEfficiencyProvisioningMode) (uint64, float64, error)) (uint64, error) {
	var total uint64
	nodeGroupTypes := []metrics.FleetEfficiencyNodeGroupType{
		metrics.FleetEfficiencyNodeGroupTypeExisting,
		metrics.FleetEfficiencyNodeGroupTypeNew,
	}
	provisioningModes := []metrics.FleetEfficiencyProvisioningMode{
		metrics.FleetEfficiencyProvisioningModeOnDemand,
		metrics.FleetEfficiencyProvisioningModeSpot,
		metrics.FleetEfficiencyProvisioningModeFlexStart,
		metrics.FleetEfficiencyProvisioningModeUnknown,
	}
	for _, ngType := range nodeGroupTypes {
		for _, mode := range provisioningModes {
			count, _, err := getter(ngType, mode)
			if err != nil {
				return 0, err
			}
			total += count
		}
	}
	return total, nil
}

func TestFleetEfficiencyFilter_ScoreGapMetrics(t *testing.T) {
	registerMetricsOnce.Do(metrics.RegisterAll)
	fixture := newTestFixture()

	optExisting1 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-existing-1").SetGceRefName("pool-existing-1").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optExisting2 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-existing-2").SetGceRefName("pool-existing-2").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optNew1 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-1").SetGceRefName("pool-new-1").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optNew2 := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-2").SetGceRefName("pool-new-2").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-4"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optUpcoming := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetUpcoming().SetNodePoolName("pool-upcoming").SetGceRefName("pool-upcoming").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-1"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optUpcomingBackedOff := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetUpcoming().SetNodePoolName("pool-upcoming-bo").SetGceRefName("pool-upcoming-bo").SetGceRefZone("us-central1-a").SetSpec(&gkeclient.NodePoolSpec{MachineType: "n1-standard-4"}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optNewSpot := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-spot").SetGceRefName("pool-new-spot").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2", Spot: true}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optNewFlexStart := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-new-flex").SetGceRefName("pool-new-flex").SetGceRefZone("us-central1-a").SetExist(false).SetAutoprovisioned(true).SetSpec(&gkeclient.NodePoolSpec{MachineType: "n2-standard-2", FlexStart: true}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}
	optSpecificReservation := expander.Option{
		NodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-res").SetGceRefName("pool-res").SetGceRefZone("us-central1-a").SetExist(true).SetSpec(&gkeclient.NodePoolSpec{
			MachineType:         "n1-standard-1",
			ReservationAffinity: &gke_api_beta.ReservationAffinity{ConsumeReservationType: gkeclient.ReservationAffinitySpecific},
		}).Build(),
		Pods:      []*v1.Pod{fixture.pod},
		NodeCount: 1,
	}

	type wantGap struct {
		observed bool
		ngType   metrics.FleetEfficiencyNodeGroupType
		mode     metrics.FleetEfficiencyProvisioningMode
		value    float64
	}

	tests := []struct {
		name             string
		toleranceFlag    string
		bonusFlag        string
		boolFlags        map[string]bool
		options          []expander.Option
		backoff          base_backoff.Backoff
		fallback         expander.Strategy
		flexAdvisorSetup func(*instanceavailability.MockProvider)
		wantExistingGap  wantGap
		wantSelectedGap  wantGap
	}{
		{
			name:      "existing node group bonus selects existing while metrics record raw GCE score gaps",
			bonusFlag: "0.05",
			options:   []expander.Option{optExisting1, optNew1},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.76})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.04},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.04},
		},
		{
			name:    "mixed existing and new where new wins observes existing gap and zero selected gap",
			options: []expander.Option{optExisting1, optNew1},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.65})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.15},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0},
		},
		{
			name:          "mixed upcoming and new with fallback picking upcoming",
			toleranceFlag: "0.05",
			options:       []expander.Option{optNew1, optUpcoming},
			fallback:      &recordingFallback{selectNodeGroupID: optUpcoming.NodeGroup.Id()},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.77})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.03},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.03},
		},
		{
			name:          "all-new options observe selected gap only",
			toleranceFlag: "0.05",
			options:       []expander.Option{optNew1, optNew2},
			fallback:      &recordingFallback{selectNodeGroupID: optNew2.NodeGroup.Id()},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.76})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.04},
		},
		{
			name:    "all-existing options observe selected gap only",
			options: []expander.Option{optExisting1, optExisting2},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.50})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.90})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeExisting, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0},
		},
		{
			name:     "scoring error fallback after scoring earlier option skips both metrics",
			options:  []expander.Option{optExisting1, optNew1},
			fallback: &recordingFallback{},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.70})
				m.On("GetAvailabilitySnapshot", mock.Anything, mock.MatchedBy(func(key string) bool {
					return strings.Contains(key, "n2-standard-2")
				})).Return((*instanceavailability.Snapshot)(nil), errors.New("missing")).Once()
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: false},
		},
		{
			name:             "pre-scoring fallback on specific reservation skips both metrics",
			options:          []expander.Option{optSpecificReservation, optNew1},
			fallback:         &recordingFallback{},
			flexAdvisorSetup: flexAdvisorNotCalledSetup,
			wantExistingGap:  wantGap{observed: false},
			wantSelectedGap:  wantGap{observed: false},
		},
		{
			name:    "spot provisioning mode label",
			options: []expander.Option{optExisting1, optNewSpot},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.60})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.85})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeSpot, value: 0.25},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeSpot, value: 0},
		},
		{
			name: "flex_start provisioning mode label",
			boolFlags: map[string]bool{
				experiments.FlexAdvisorDWSEnabledFlag:      true,
				experiments.FlexAdvisorDWSMinCAVersionFlag: true,
			},
			options: []expander.Option{optExisting1, optNewFlexStart},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.70})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.90})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeFlexStart, value: 0.20},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeFlexStart, value: 0},
		},
		{
			name:    "only upcoming option backed off does not count as healthy existing for existing gap",
			options: []expander.Option{optUpcoming, optNew1},
			backoff: newFakeBackoff().withBackedOffUncreated("n1-standard-1", "us-central1-a"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.95})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0},
		},
		{
			name:    "backed off upcoming option excluded from bestExistingScore when healthy existing also exists",
			options: []expander.Option{optUpcomingBackedOff, optExisting1, optNew1},
			backoff: newFakeBackoff().withBackedOffUncreated("n1-standard-4", "us-central1-a"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.99})
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.40})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.40},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0},
		},
		{
			name:     "all options backed off skips both metrics",
			options:  []expander.Option{optUpcoming, optNew1},
			fallback: &recordingFallback{},
			backoff: newFakeBackoff().
				withBackedOffUncreated("n1-standard-1", "us-central1-a").
				withBackedOffUncreated("n2-standard-2", "us-central1-a"),
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.80})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: false},
		},
		{
			name:          "tie break with nil fallback skips both metrics",
			toleranceFlag: "0.05",
			options:       []expander.Option{optExisting1, optNew1},
			fallback:      nil,
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.78})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: false},
		},
		{
			name:          "multiple existing options where highest raw score is existing and fallback picks new",
			toleranceFlag: "0.05",
			options:       []expander.Option{optExisting1, optExisting2, optNew2},
			fallback:      &recordingFallback{selectNodeGroupID: optNew2.NodeGroup.Id()},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.85})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.60})
				setupMockSnapshot(m, "n1-standard-4", map[string]float64{"us-central1-a": 0.82})
			},
			wantExistingGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0},
			wantSelectedGap: wantGap{observed: true, ngType: metrics.FleetEfficiencyNodeGroupTypeNew, mode: metrics.FleetEfficiencyProvisioningModeOnDemand, value: 0.03},
		},
		{
			name:          "tie break with fallback returning nil skips both metrics",
			toleranceFlag: "0.05",
			options:       []expander.Option{optExisting1, optNew1},
			fallback:      &recordingFallback{returnNil: true},
			flexAdvisorSetup: func(m *instanceavailability.MockProvider) {
				setupMockSnapshot(m, "n1-standard-1", map[string]float64{"us-central1-a": 0.78})
				setupMockSnapshot(m, "n2-standard-2", map[string]float64{"us-central1-a": 0.80})
			},
			wantExistingGap: wantGap{observed: false},
			wantSelectedGap: wantGap{observed: false},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			metrics.ResetAllForTest()

			flexAdvisor := &instanceavailability.MockProvider{}
			tc.flexAdvisorSetup(flexAdvisor)

			lister := listerutils.NewMockCrdListerWithLabel([]crd.CRD{fixture.crdRuleFleet}, gkelabels.ComputeClassLabel)
			lister.SetDefaultCrdName(fixture.crdRuleFleet.Name())

			cloudProvider := gke.NewTestAutoprovisioningCloudProviderBuilder().
				WithMachineConfigProvider(machinetypes.NewMachineConfigProvider(nil)).
				WithAutoprovisioningLocations("us-central1-a").
				Build()

			var stringFlags map[string]string
			if tc.toleranceFlag != "" || tc.bonusFlag != "" {
				stringFlags = map[string]string{}
				if tc.toleranceFlag != "" {
					stringFlags[experiments.FleetEfficiencyStrategyScoreToleranceFlag] = tc.toleranceFlag
				}
				if tc.bonusFlag != "" {
					stringFlags[experiments.FleetEfficiencyStrategyExistingNodeGroupScoreBonusFlag] = tc.bonusFlag
				}
			}
			em := experiments.NewMockManagerWithOptions(version.Version{}, tc.boolFlags, stringFlags)
			optionsTracker := optstracking.NewOptionsTracker(options.AutoscalingOptions{}, em)

			filter := NewFilter(
				flexAdvisor,
				lister,
				nil,
				tc.fallback,
				cloudProvider,
				localssdsize.NewSimpleLocalSSDProvider(),
				options.ClusterDefaultAllocationStrategyLowestCost,
				true,
				em,
				tc.backoff,
				optionsTracker,
				nil,
			)

			_ = filter.BestOptions(t.Context(), tc.options, map[string]*framework.NodeInfo{})
			flexAdvisor.AssertExpectations(t)

			existingSamples, err := totalScoreGapSamples(metrics.GetFleetEfficiencyExistingNodeGroupScoreGapForTest)
			assert.NoError(t, err)
			if tc.wantExistingGap.observed {
				assert.Equal(t, uint64(1), existingSamples)
				count, sum, err := metrics.GetFleetEfficiencyExistingNodeGroupScoreGapForTest(tc.wantExistingGap.ngType, tc.wantExistingGap.mode)
				assert.NoError(t, err)
				assert.Equal(t, uint64(1), count)
				assert.InDelta(t, tc.wantExistingGap.value, sum, 1e-9)
			} else {
				assert.Equal(t, uint64(0), existingSamples)
			}

			selectedSamples, err := totalScoreGapSamples(metrics.GetFleetEfficiencySelectedScoreGapForTest)
			assert.NoError(t, err)
			if tc.wantSelectedGap.observed {
				assert.Equal(t, uint64(1), selectedSamples)
				count, sum, err := metrics.GetFleetEfficiencySelectedScoreGapForTest(tc.wantSelectedGap.ngType, tc.wantSelectedGap.mode)
				assert.NoError(t, err)
				assert.Equal(t, uint64(1), count)
				assert.InDelta(t, tc.wantSelectedGap.value, sum, 1e-9)
			} else {
				assert.Equal(t, uint64(0), selectedSamples)
			}
		})
	}
}

func TestProvisioningMode(t *testing.T) {
	tests := []struct {
		name      string
		nodeGroup cloudprovider.NodeGroup
		want      metrics.FleetEfficiencyProvisioningMode
	}{
		{
			name:      "non-GKE node group",
			nodeGroup: testprovider.NewTestNodeGroup("non-gke", 0, 0, 0, false, false, "", nil, nil),
			want:      metrics.FleetEfficiencyProvisioningModeUnknown,
		},
		{
			name:      "GKE node group with nil spec",
			nodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-nil").SetSpec(nil).Build(),
			want:      metrics.FleetEfficiencyProvisioningModeUnknown,
		},
		{
			name:      "on-demand",
			nodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-od").SetSpec(&gkeclient.NodePoolSpec{}).Build(),
			want:      metrics.FleetEfficiencyProvisioningModeOnDemand,
		},
		{
			name:      "spot",
			nodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-spot").SetSpec(&gkeclient.NodePoolSpec{Spot: true}).Build(),
			want:      metrics.FleetEfficiencyProvisioningModeSpot,
		},
		{
			name:      "flex_start takes precedence over spot",
			nodeGroup: gke.NewTestGkeMigBuilder().SetNodePoolName("pool-flex").SetSpec(&gkeclient.NodePoolSpec{FlexStart: true, Spot: true}).Build(),
			want:      metrics.FleetEfficiencyProvisioningModeFlexStart,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, provisioningMode(tc.nodeGroup))
		})
	}
}
