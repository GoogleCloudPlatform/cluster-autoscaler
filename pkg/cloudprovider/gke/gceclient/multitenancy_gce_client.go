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

package gceclient

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"k8s.io/klog/v2"

	gce_api "google.golang.org/api/compute/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/cloudprovider/gce"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/experiments"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/multitenancy"
)

// ErrMissingClient is returned when no GCE client is registered for a tenant project.
var ErrMissingClient = errors.New("unable to find GCE client")

type projectIrretrievableMigsClearer interface {
	ClearIrretrievableMigsForProject(projectID string)
}

type MultitenancyGCEClient interface {
	AutoscalingInternalGceClient
	multitenancy.ProviderConfigEventHandler
}

type multitenancyGCEClient struct {
	// gceClients contains the mapping from projectID to the GCE client.
	// MT tenants are 1:1 with ProviderConfig but many ProviderConfigs
	// can map to the same project. For the purposes of the GCE client
	// we only care about the project.
	gceClients map[string]AutoscalingInternalGceClient
	// projectToProviderConfig holds all the ProviderConfigs for a project.
	// We track this to handle proper addition/deletion as we only want to
	// create a client for the first ProviderConfig in a project, and delete
	// for the last ProviderConfig.
	projectToProviderConfig map[string]sets.Set[string]
	// clusterProjectID is the projectID where the cluster resource lives. The supervisor workloads
	// also run in this project.
	clusterProjectID     string
	clusterProjectNumber int64
	experimentsManager   experiments.Manager
	// createClientFunc creates a AutoscalingInternalGceClient for a given project.
	createClientFunc func(projectID string, pc *multitenancy.ProviderConfig) (AutoscalingInternalGceClient, error)
	// onClientAdded is invoked (without holding mutex) after a new project client is added.
	onClientAdded func(projectID string)
	// mutex guards gceClients and projectToProviderConfig.
	mutex sync.RWMutex
}

func (m *multitenancyGCEClient) SetRecommendationApplier(applier RecommendationApplier) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	for _, client := range m.gceClients {
		client.SetRecommendationApplier(applier)
	}
}

var _ MultitenancyGCEClient = &multitenancyGCEClient{}

// NewMultitenancyGCEClient wraps multiple AutoscalingInternalGceClient in GKE MT clusters
// and handles dispatch for GCE API calls across multiple projects.
//
// NOTE: The MT client uses the cluster project tokenSource for all GCE API calls
// which means the cluster GKE P4SA needs to have permissions on all tenant projects.
// This will change when MT specific Auth server changes have been made.
func NewMultitenancyGCEClient(client *http.Client, migInfoProvider MigInfoProvider, clusterProjectID string, clusterProjectNumber int64, clusterName string, userAgent string, waitTimeout, pollInterval time.Duration, experimentsManager experiments.Manager, filterMigsByClusterNameEnabled bool) (*multitenancyGCEClient, error) {
	// Create cluster project client as the default client otherwise during cluster startup
	// nodes won't be created since ProviderConfig for cluster project does not exist.
	clusterProjectClient, err := NewAutoscalingInternalGceClient(client, migInfoProvider, clusterProjectID, clusterName, userAgent, waitTimeout, pollInterval, experimentsManager, WithFilterMigsByClusterName(filterMigsByClusterNameEnabled))
	if err != nil {
		return nil, fmt.Errorf("unable to create cluster project client: %v", err)
	}
	gceClientsMap := map[string]AutoscalingInternalGceClient{
		clusterProjectID: clusterProjectClient,
	}
	var onClientAdded func(projectID string)
	if clearer, ok := migInfoProvider.(projectIrretrievableMigsClearer); ok {
		onClientAdded = clearer.ClearIrretrievableMigsForProject
	}
	return &multitenancyGCEClient{
		clusterProjectID:        clusterProjectID,
		clusterProjectNumber:    clusterProjectNumber,
		gceClients:              gceClientsMap,
		experimentsManager:      experimentsManager,
		projectToProviderConfig: map[string]sets.Set[string]{},
		onClientAdded:           onClientAdded,
		createClientFunc: func(tenantProjectID string, pc *multitenancy.ProviderConfig) (AutoscalingInternalGceClient, error) {
			if experimentsManager != nil && experimentsManager.DirectLaunchBoolFlag(experiments.MultitenancyEnablePerTenantP4SAFlag) {
				return NewPerTenantAutoscalingInternalGceClient(client, migInfoProvider, tenantProjectID, clusterProjectNumber, clusterName, userAgent, waitTimeout, pollInterval, experimentsManager, pc, filterMigsByClusterNameEnabled)
			}
			return NewAutoscalingInternalGceClient(client, migInfoProvider, tenantProjectID, clusterName, userAgent, waitTimeout, pollInterval, experimentsManager, WithFilterMigsByClusterName(filterMigsByClusterNameEnabled))
		},
	}, nil
}

func NewPerTenantAutoscalingInternalGceClient(client *http.Client, migInfoProvider MigInfoProvider, projectID string, clusterProjectNumber int64, clusterName string, userAgent string, waitTimeout, pollInterval time.Duration, experimentsManager experiments.Manager, providerConfig *multitenancy.ProviderConfig, filterMigsByClusterNameEnabled bool) (AutoscalingInternalGceClient, error) {
	timeout := client.Timeout
	if providerConfig != nil {
		klog.Infof("NewPerTenantAutoscalingInternalGceClient called for providerConfig: %s", providerConfig.Name)
		if providerConfig.AuthConfig != nil {
			klog.Infof("NewPerTenantAutoscalingInternalGceClient using AuthConfig TokenURL: %s", providerConfig.AuthConfig.TokenURL)
			ts := multitenancy.NewTenantTokenSource(providerConfig.AuthConfig, clusterProjectNumber, providerConfig.ProjectNumber)
			client = oauth2.NewClient(context.Background(), ts)
			client.Timeout = timeout
		} else {
			klog.Warningf("NewPerTenantAutoscalingInternalGceClient: AuthConfig is nil for %s, falling back to default client", providerConfig.Name)
		}
	} else {
		klog.Warningf("NewPerTenantAutoscalingInternalGceClient: providerConfig is nil")
	}

	return NewAutoscalingInternalGceClient(client, migInfoProvider, projectID, clusterName, userAgent, waitTimeout, pollInterval, experimentsManager, WithFilterMigsByClusterName(filterMigsByClusterNameEnabled))
}

// AddProviderConfig should be called when a new ProviderConfig is created.
func (m *multitenancyGCEClient) AddProviderConfig(providerConfig *multitenancy.ProviderConfig) error {
	clientCreated, err := m.addLocked(providerConfig)
	if err != nil {
		return err
	}
	if clientCreated && m.onClientAdded != nil {
		m.onClientAdded(providerConfig.ProjectID)
	}
	return nil
}

func (m *multitenancyGCEClient) addLocked(providerConfig *multitenancy.ProviderConfig) (bool, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	tenantProjectID := providerConfig.ProjectID

	if _, exists := m.projectToProviderConfig[tenantProjectID]; !exists {
		m.projectToProviderConfig[tenantProjectID] = sets.Set[string]{}
	}
	m.projectToProviderConfig[tenantProjectID].Insert(providerConfig.Name)

	if _, clientExists := m.gceClients[tenantProjectID]; clientExists {
		klog.Infof("Reusing existing GCE client for project %s (tenant %s)", tenantProjectID, providerConfig.Name)
		return false, nil
	}

	klog.Infof("Creating new GCE client for project %s (tenant %s)", tenantProjectID, providerConfig.Name)
	gceService, err := m.createClientFunc(tenantProjectID, providerConfig)
	if err != nil {
		return false, err
	}
	m.gceClients[tenantProjectID] = gceService
	return true, nil
}

// DeleteProviderConfig removes any ProviderConfig state for the GCE client.
// This **MUST** only be called when all cleanup operations are complete for the ProviderConfig.
func (m *multitenancyGCEClient) DeleteProviderConfig(providerConfig *multitenancy.ProviderConfig) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	tenantProjectID := providerConfig.ProjectID
	if !m.projectToProviderConfig[tenantProjectID].Has(providerConfig.Name) {
		return fmt.Errorf("unable to delete ProviderConfig %s as its not registered", providerConfig.Name)
	}
	m.projectToProviderConfig[tenantProjectID].Delete(providerConfig.Name)
	if m.projectToProviderConfig[tenantProjectID].Len() == 0 {
		delete(m.gceClients, tenantProjectID)
	}
	return nil
}

// TODO(b/385776259): Evaluate aggregating information across all tenant projects.
func (m *multitenancyGCEClient) FetchAcceleratorTypes(zone string) (*gce_api.AcceleratorTypeList, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchAcceleratorTypes(zone)
}

func (m *multitenancyGCEClient) FetchMachineType(ctx context.Context, zone, machineType string) (*gce_api.MachineType, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchMachineType(ctx, zone, machineType)
}

func (m *multitenancyGCEClient) FetchMachineTypes(zone string) ([]*gce_api.MachineType, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchMachineTypes(zone)
}

// FetchAllMigs returns all MIGs across all known projects in a MT cluster.
// Errors from individual projects are logged and skipped so a broken tenant
// project does not break MIG discovery for healthy projects. An error is
// returned only when every project fails.
//
// TODO(b/385776258): Parallelize the GCE API calls across projects.
func (m *multitenancyGCEClient) FetchAllMigs(zone string) ([]*gce_api.InstanceGroupManager, error) {
	clients := m.snapshot()
	var allMigs []*gce_api.InstanceGroupManager
	var errs []error
	for _, projectID := range slices.Sorted(maps.Keys(clients)) {
		migs, err := clients[projectID].FetchAllMigs(zone)
		if err != nil {
			errs = append(errs, fmt.Errorf("fetching all MIGs for project %s in zone %s: %w", projectID, zone, err))
			continue
		}
		allMigs = append(allMigs, migs...)
	}
	if len(errs) > 0 {
		if len(errs) == len(clients) {
			if len(clients) == 1 {
				return nil, errs[0]
			}
			// Format with %v rather than wrapping individual project errors so
			// zone-wide callers like fillMigInfoCache do not classify one project's
			// 404, 403, or rate-limit error against MIGs in another project. Each
			// MIG falls back to per-MIG FetchMig with its own project's error.
			return nil, fmt.Errorf("fetching all MIGs in zone %s failed for all %d projects: %v", zone, len(clients), errors.Join(errs...))
		}
		for _, err := range errs {
			klog.Errorf("Ignoring per-project error while listing MIGs: %v", err)
		}
	}
	return allMigs, nil
}

// TODO(b/385784728): Update call stack to fetch for all projects or create new function in client for it.
func (m *multitenancyGCEClient) FetchAllInstances(ctx context.Context, project, zone string, filter string) ([]gce.GceInstance, error) {
	gceService, err := m.gceService(project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchAllInstances(ctx, project, zone, filter)
}

func (m *multitenancyGCEClient) FetchMigTargetSize(ctx context.Context, ref gce.GceRef) (int64, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return 0, err
	}
	return gceService.FetchMigTargetSize(ctx, ref)
}

func (m *multitenancyGCEClient) FetchMigBasename(ctx context.Context, ref gce.GceRef) (string, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return "", err
	}
	return gceService.FetchMigBasename(ctx, ref)
}

func (m *multitenancyGCEClient) FetchMigInstances(ctx context.Context, ref gce.GceRef) ([]gce.GceInstance, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchMigInstances(ctx, ref)
}

func (m *multitenancyGCEClient) FetchMig(ctx context.Context, ref gce.GceRef) (*gce_api.InstanceGroupManager, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchMig(ctx, ref)
}

func (m *multitenancyGCEClient) FetchMigTemplateName(ctx context.Context, ref gce.GceRef) (gce.InstanceTemplateName, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return gce.InstanceTemplateName{}, err
	}
	return gceService.FetchMigTemplateName(ctx, ref)
}

func (m *multitenancyGCEClient) FetchMigTemplate(ctx context.Context, ref gce.GceRef, templateName string, regional bool) (*gce_api.InstanceTemplate, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchMigTemplate(ctx, ref, templateName, regional)
}

// FetchMigsWithName returns matching MIG self-links across all known projects
// in a MT cluster. GKE MT registers node groups via the GKE API and does not
// call FetchMigsWithName; keep it fail-fast to preserve the AutoscalingGceClient
// contract (gceManagerImpl.fetchAutoMigs treats omitted MIGs as deleted).
//
// TODO(b/385776258): Parallelize the GCE API calls across projects.
func (m *multitenancyGCEClient) FetchMigsWithName(ctx context.Context, zone string, filter *regexp.Regexp) ([]string, error) {
	clients := m.snapshot()
	var foundMigs []string
	for _, projectID := range slices.Sorted(maps.Keys(clients)) {
		migs, err := clients[projectID].FetchMigsWithName(ctx, zone, filter)
		if err != nil {
			return nil, fmt.Errorf("fetching MIGs with filter for project %s in zone %s: %w", projectID, zone, err)
		}
		foundMigs = append(foundMigs, migs...)
	}
	return foundMigs, nil
}

func (m *multitenancyGCEClient) FetchZones(ctx context.Context, region string) ([]string, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchZones(ctx, region)
}

// TODO(b/385776259): Evaluate aggregating information across all tenant projects.
func (m *multitenancyGCEClient) FetchAvailableCpuPlatforms() (map[string][]string, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchAvailableCpuPlatforms()
}

// TODO(b/385776259): Evaluate aggregating information across all tenant projects.
func (m *multitenancyGCEClient) FetchAvailableDiskTypes(zone string) ([]string, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchAvailableDiskTypes(zone)
}

func (m *multitenancyGCEClient) FetchReservations() ([]*gce_api.Reservation, error) {
	clusterProjectGceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return clusterProjectGceService.FetchReservations()
}

func (m *multitenancyGCEClient) FetchReservationsInProject(projectId string) ([]*gce_api.Reservation, error) {
	gceService, err := m.reservationGceService(projectId)
	if err != nil {
		return nil, err
	}
	return gceService.FetchReservationsInProject(projectId)
}

func (m *multitenancyGCEClient) FetchReservationBlocksInReservation(reservationRef ReservationRef) ([]*GceReservationBlock, error) {
	gceService, err := m.reservationGceService(reservationRef.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchReservationBlocksInReservation(reservationRef)
}

func (m *multitenancyGCEClient) FetchReservationSubBlocksInReservationBlock(reservationRef ReservationRef) ([]*GceReservationSubBlock, error) {
	gceService, err := m.reservationGceService(reservationRef.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchReservationSubBlocksInReservationBlock(reservationRef)
}

func (m *multitenancyGCEClient) FetchFutureReservationsInProject(projectID string) ([]*GceFutureReservation, error) {
	gceService, err := m.reservationGceService(projectID)
	if err != nil {
		return nil, err
	}
	return gceService.FetchFutureReservationsInProject(projectID)
}

func (m *multitenancyGCEClient) FetchResourcePolicies(projectId, region string) ([]*GceResourcePolicy, error) {
	gceService, err := m.gceService(projectId)
	if err != nil {
		return nil, err
	}
	return gceService.FetchResourcePolicies(projectId, region)
}

func (m *multitenancyGCEClient) FetchListManagedInstancesResults(ctx context.Context, ref gce.GceRef) (string, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return "", err
	}
	return gceService.FetchListManagedInstancesResults(ctx, ref)
}

func (m *multitenancyGCEClient) ResizeMig(ctx context.Context, ref gce.GceRef, size int64) error {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return err
	}
	return gceService.ResizeMig(ctx, ref, size)
}

func (m *multitenancyGCEClient) DeleteInstances(ctx context.Context, ref gce.GceRef, instances []gce.GceRef) error {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return err
	}
	return gceService.DeleteInstances(ctx, ref, instances)
}

func (m *multitenancyGCEClient) CreateInstances(ctx context.Context, ref gce.GceRef, basename string, delta int64, instanceNames []string) ([]string, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return nil, err
	}
	return gceService.CreateInstances(ctx, ref, basename, delta, instanceNames)
}

func (m *multitenancyGCEClient) CreateInstancesWithRecommendation(ref gce.GceRef, basename string, delta int64, instanceNames []string, recommendation string) ([]string, error) {
	gceService, err := m.gceService(ref.Project)
	if err != nil {
		return nil, err
	}
	return gceService.CreateInstancesWithRecommendation(ref, basename, delta, instanceNames, recommendation)
}

func (m *multitenancyGCEClient) ResumeInstances(migRef gce.GceRef, instances []gce.GceRef) error {
	gceClient, err := m.gceService(migRef.Project)
	if err != nil {
		return err
	}
	return gceClient.ResumeInstances(migRef, instances)
}

// PollUntilActionStops implements AutoscalingInternalGceClient by delegating to the client of
// migRef's project. When that client cannot be resolved there is nothing to poll, so the lookup
// error is reported once for every instance the caller asked about.
func (m *multitenancyGCEClient) PollUntilActionStops(ctx context.Context, action InstanceAction, migRef gce.GceRef, instances []gce.GceRef) ActionPollSeq {
	gceClient, err := m.gceService(migRef.Project)
	if err != nil {
		return AllAborted(instances, err)
	}
	return gceClient.PollUntilActionStops(ctx, action, migRef, instances)
}

func (m *multitenancyGCEClient) SuspendInstances(migRef gce.GceRef, instances []gce.GceRef, forceSuspend bool) error {
	gceClient, err := m.gceService(migRef.Project)
	if err != nil {
		return err
	}
	return gceClient.SuspendInstances(migRef, instances, forceSuspend)
}

// FetchManagedInstances implements AutoscalingInternalGceClient by delegating to the client of
// migRef's project.
func (m *multitenancyGCEClient) FetchManagedInstances(migRef gce.GceRef, filter string) ([]*ManagedInstance, error) {
	gceService, err := m.gceService(migRef.Project)
	if err != nil {
		return nil, err
	}
	return gceService.FetchManagedInstances(migRef, filter)
}

func (m *multitenancyGCEClient) WaitForOperation(ctx context.Context, operationName, operationType, project, zone string) error {
	gceService, err := m.gceService(project)
	if err != nil {
		return err
	}
	return gceService.WaitForOperation(ctx, operationName, operationType, project, zone)
}

func (m *multitenancyGCEClient) FetchNetwork(projectId, name string) (*gce_api.Network, error) {
	gceClient, err := m.gceService(projectId)
	if err != nil {
		return nil, err
	}
	return gceClient.FetchNetwork(projectId, name)
}

func (m *multitenancyGCEClient) snapshot() map[string]AutoscalingInternalGceClient {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	return maps.Clone(m.gceClients)
}

func (m *multitenancyGCEClient) gceService(projectID string) (AutoscalingInternalGceClient, error) {
	m.mutex.RLock()
	gceService, exists := m.gceClients[projectID]
	m.mutex.RUnlock()
	if !exists {
		return nil, fmt.Errorf("%w for projectID: %s", ErrMissingClient, projectID)
	}
	return gceService, nil
}

func (m *multitenancyGCEClient) reservationGceService(projectID string) (AutoscalingInternalGceClient, error) {
	m.mutex.RLock()
	gceService, exists := m.gceClients[projectID]
	m.mutex.RUnlock()
	if exists {
		return gceService, nil
	}

	service, clientCreated, err := m.getOrCreateReservationGceServiceLocked(projectID)
	if err != nil {
		return nil, err
	}
	if clientCreated && m.onClientAdded != nil {
		m.onClientAdded(projectID)
	}
	return service, nil
}

func (m *multitenancyGCEClient) getOrCreateReservationGceServiceLocked(projectID string) (AutoscalingInternalGceClient, bool, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if gceService, exists := m.gceClients[projectID]; exists {
		return gceService, false, nil
	}
	if m.experimentsManager != nil && m.experimentsManager.DirectLaunchBoolFlag(experiments.MultitenancyEnableLazyReservationGCEClientFlag) {
		klog.Infof("Lazily creating GCE client for reservation operations in project %s", projectID)
		service, err := m.createClientFunc(projectID, nil)
		if err != nil {
			return nil, false, fmt.Errorf("unable to lazily create GCE client for reservation projectID %s: %v", projectID, err)
		}
		m.gceClients[projectID] = service
		return service, true, nil
	}
	return nil, false, fmt.Errorf("%w for projectID: %s", ErrMissingClient, projectID)
}

// clusterProjectGCEService returns the GCE service for the GKE cluster project.
// This is useful for making certain types of calls where only a single project suffices and dispatch isn't required.
func (m *multitenancyGCEClient) clusterProjectGCEService() (AutoscalingInternalGceClient, error) {
	m.mutex.RLock()
	gceService, exists := m.gceClients[m.clusterProjectID]
	m.mutex.RUnlock()
	if !exists {
		return nil, fmt.Errorf("unable to find GCE client for m.clusterProjectID: %s", m.clusterProjectID)
	}
	return gceService, nil
}

func (m *multitenancyGCEClient) GetHttpTimeout() time.Duration {
	m.mutex.RLock()
	gceService := m.gceClients[m.clusterProjectID]
	m.mutex.RUnlock()
	if gceService == nil {
		return 0
	}
	return gceService.GetHttpTimeout()
}

func (m *multitenancyGCEClient) FetchStandardZones(region string) ([]string, error) {
	gceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return gceService.FetchStandardZones(region)
}

func (m *multitenancyGCEClient) FetchAIZones(region string) ([]string, error) {
	gceService, err := m.clusterProjectGCEService()
	if err != nil {
		return nil, err
	}
	return gceService.FetchAIZones(region)
}
