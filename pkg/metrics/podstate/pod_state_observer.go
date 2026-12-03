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

package podstate

import (
	"context"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	npc_lister "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/computeclass/lister"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/logging"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/ccc"
	podstatetypes "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/metrics/podstate/types"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/podkind"
	podutils "k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/pod"
	"k8s.io/gke-autoscaling/cluster-autoscaler/pkg/utils/systempods"
	"k8s.io/klog/v2"
	podv1 "k8s.io/kubernetes/pkg/api/v1/pod"
	"k8s.io/utils/clock"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	coreutils "sigs.k8s.io/cluster-autoscaler/pkg/core/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/loopstart"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/annotations"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"
	osspodutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

const (
	defaultPeriodicCheckFrequency = 30 * time.Second
	loggingThreshold              = 1 * time.Minute
	logLimit                      = 100
	logWindow                     = 1 * time.Minute
)

var (
	RegisterPendingPodsCollectorFunc       = RegisterPendingPodsCollector
	RegisterPendingPodsPerCccCollectorFunc = ccc.RegisterPendingPodsPerCccCollector
)

type reactionTimeMetrics interface {
	ObserveFirstReactionTime(duration time.Duration, systemPod bool, hasPVC bool, hasCSI bool, reactionType metrics.ReactionType, deviceAllocationMode string)
	ObservePodLoopsWaited(loopsWaited int, reactionType metrics.ReactionType)
}

// Options configures PodStateObserver behavior.
type Options struct {
	EnablePendingPodsMetric       bool
	EnablePendingPodsPerCccMetric bool
	ExpendablePodsPriorityCutoff  int
	// PodOwnershipFiltering should be set when this CA instance runs with
	// --autoscaler-names and shares the cluster with other instances.
	PodOwnershipFiltering bool
	AllowedSchedulers     map[string]bool
	NewPodScaleUpDelay    time.Duration
}

type PodStateObserver struct {
	autoscalerStartTime          time.Time
	informerFactory              informers.SharedInformerFactory
	reactionTimeMetrics          reactionTimeMetrics
	systemPodsClassifier         systempods.Classifier
	clock                        clock.WithTicker
	periodicCheckFrequency       time.Duration
	logLimiter                   *logging.LogRateLimiter
	npcCrdLister                 npc_lister.Lister
	expendablePodsPriorityCutoff int
	// podOwnershipFiltering is set when this CA instance shares the cluster
	// with other instances (--autoscaler-names). A tracked pod can then become
	// owned by another instance, e.g. when its ComputeClass is created after
	// the pod or changes owner. Such pods are dropped without being reported,
	// so that their reaction time isn't charged to this instance.
	podOwnershipFiltering bool
	// allowedSchedulers mirrors --allowed-scheduler-names. When non-empty, CA
	// ignores pods targeting any other scheduler.
	allowedSchedulers map[string]bool
	// newPodScaleUpDelay mirrors --new-pod-scale-up-delay. CA withholds pods
	// from scale-up until they are older than this or their pod-scale-up-delay
	// annotation, whichever is longer.
	newPodScaleUpDelay time.Duration

	// mux guards unreportedPodStates, reportedPodStates, and the *podStateData
	// entries they point to.
	mux                 sync.Mutex
	unreportedPodStates map[types.UID]*podStateData
	reportedPodStates   map[types.UID]*podStateData
}

var _ loopstart.Observer = &PodStateObserver{}

// NewPodStateObserver returns a new PodStateObserver.
func NewPodStateObserver(informerFactory informers.SharedInformerFactory, reactionMetrics reactionTimeMetrics, podsClassifier systempods.Classifier, npcCrdLister npc_lister.Lister, opts Options) (*PodStateObserver, error) {
	return newPodStateObserver(informerFactory, reactionMetrics, podsClassifier, npcCrdLister, defaultPeriodicCheckFrequency, clock.RealClock{}, opts)
}

func newPodStateObserver(informerFactory informers.SharedInformerFactory, reactionMetrics reactionTimeMetrics, podsClassifier systempods.Classifier, npcCrdLister npc_lister.Lister, periodicCheckFrequency time.Duration, clockSource clock.WithTicker, opts Options) (*PodStateObserver, error) {
	o := &PodStateObserver{
		autoscalerStartTime:    clockSource.Now(),
		informerFactory:        informerFactory,
		reactionTimeMetrics:    reactionMetrics,
		systemPodsClassifier:   podsClassifier,
		clock:                  clockSource,
		periodicCheckFrequency: periodicCheckFrequency,

		npcCrdLister:                 npcCrdLister,
		expendablePodsPriorityCutoff: opts.ExpendablePodsPriorityCutoff,
		podOwnershipFiltering:        opts.PodOwnershipFiltering,
		allowedSchedulers:            opts.AllowedSchedulers,
		newPodScaleUpDelay:           opts.NewPodScaleUpDelay,
		unreportedPodStates:          make(map[types.UID]*podStateData),
		reportedPodStates:            make(map[types.UID]*podStateData),
	}

	podInformer := o.informerFactory.Core().V1().Pods()
	if _, err := podInformer.Informer().AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc:    o.onAdd,
			UpdateFunc: o.onUpdate,
			DeleteFunc: o.onDelete,
		},
	); err != nil {
		klog.Errorf("Initialization of PodStateObserver failed with: %v", err)
		return nil, err
	}
	if opts.EnablePendingPodsMetric {
		RegisterPendingPodsCollectorFunc(o.calculatePendingPods)
	}
	if opts.EnablePendingPodsPerCccMetric {
		RegisterPendingPodsPerCccCollectorFunc(o.calculatePendingPodsPerCcc)
	}
	o.logLimiter = logging.NewLogRateLimiter(logLimit, logWindow)

	return o, nil
}

// Run starts the periodic checks and waits until the context is canceled.
func (o *PodStateObserver) Run(ctx context.Context) {
	ticker := o.clock.NewTicker(o.periodicCheckFrequency)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C():
			o.reportTimeoutPods()
			o.logLimiter.ReportDrops()
		case <-ctx.Done():
			klog.Infof("PodStateObserver received stop signal. Status: %v. Stopping.", ctx.Err())
			return
		}
	}
}

// Refresh implements loopstart.Observer. StaticAutoscaler.RunOnce calls it
// once per CA loop, after CloudProvider.Refresh succeeds, so loops that end
// before that are not counted. Because Refresh uses o.clock.Now() rather than
// RunOnce's loop start time, a pod whose scale-up delay expires in between can
// be counted one loop early. It records the loop for every unreported pod that
// is already unschedulable and eligible for CA scale-up.
func (o *PodStateObserver) Refresh(_ context.Context) {
	now := o.clock.Now()
	o.mux.Lock()
	defer o.mux.Unlock()

	for _, sd := range o.unreportedPodStates {
		sd.observeLoop(now)
	}
}

// Process analyses the scale up status and emits appropriate visibility events.
func (o *PodStateObserver) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleUpStatus *status.ScaleUpStatus) {
	o.ObserveReaction(scaleUpStatus.PodsTriggeredScaleUp, metrics.ScaleUp)

	pods := make([]*v1.Pod, len(scaleUpStatus.PodsRemainUnschedulable))
	for i, ns := range scaleUpStatus.PodsRemainUnschedulable {
		pods[i] = ns.Pod
	}
	o.ObserveReaction(pods, metrics.Unhelpable)
}

func (o *PodStateObserver) ObserveReaction(pods []*v1.Pod, reactionType metrics.ReactionType) {
	loggingQuota := logging.OverdueReactionsLoggingQuota()
	now := o.clock.Now()
	filteredPods := make([]*v1.Pod, 0, len(pods))
	var unownedPods []*v1.Pod
	for _, pod := range pods {
		if o.shouldIgnorePod(pod) {
			continue
		}
		if !o.ownsPod(pod) {
			unownedPods = append(unownedPods, pod)
			continue
		}
		filteredPods = append(filteredPods, pod)
	}
	o.dropUnowned(unownedPods)

	reactionDataToReportReactionTime := o.updateAndGetReactionDataToReport(filteredPods, reactionType)
	for pod, sd := range reactionDataToReportReactionTime {
		t := sd.elapsedReactionTime(now)
		o.recordFirstReaction(t, sd, reactionType)
		if t > loggingThreshold {
			klogx.V(1).UpTo(loggingQuota).Infof("PodStateObserver: overdue reaction for pod %v (UID=%v) - %v after %v (%d loops waited)", pod.Name, pod.UID, reactionType, t, sd.loopsWaited)
		}
	}
	klogx.V(1).Over(loggingQuota).Infof("PodStateObserver: There are also %d other pods experiencing overdue reaction %v", -loggingQuota.Left(), reactionType)
}

// CleanUp cleans up
func (o *PodStateObserver) CleanUp() {
	o.reportTimeoutPods()
}

func (o *PodStateObserver) recordFirstReaction(duration time.Duration, sd podStateData, reactionType metrics.ReactionType) {
	o.reactionTimeMetrics.ObserveFirstReactionTime(duration, sd.systemPod, sd.hasPVC, sd.hasCSI, reactionType, sd.allocationMode.String())
	o.reactionTimeMetrics.ObservePodLoopsWaited(sd.loopsWaited, reactionType)
}

// shouldIgnorePod reports whether the pod is out of scope for the reaction
// time SLO, because CA either never acts on it or handles it outside the
// regular scale-up loop.
func (o *PodStateObserver) shouldIgnorePod(pod *v1.Pod) bool {
	return osspodutils.IsDaemonSetPod(pod) ||
		coreutils.IsExpendablePod(pod, o.expendablePodsPriorityCutoff) ||
		// Covers pods injected by CA processors as well as real pods consuming a
		// ProvisioningRequest, which CA ignores in the regular scale-up loop.
		podkind.IsSynthetic(pod) ||
		(len(o.allowedSchedulers) > 0 && !o.allowedSchedulers[pod.Spec.SchedulerName]) ||
		hasSchedulingGates(pod)
}

// isPodAlreadyTrackedNoLock checks if the pod is present in either the unreported or reported map.
func (o *PodStateObserver) isPodAlreadyTrackedNoLock(pod *v1.Pod) bool {
	return o.getPodStateDataNoLock(pod) != nil
}

// getPodStateDataNoLock returns the podStateData from either reported or unreported state map.
func (o *PodStateObserver) getPodStateDataNoLock(pod *v1.Pod) *podStateData {
	if podStateData, ok := o.unreportedPodStates[pod.UID]; ok {
		return podStateData
	}
	if podStateData, ok := o.reportedPodStates[pod.UID]; ok {
		return podStateData
	}
	return nil
}

func (o *PodStateObserver) updatePodUnschedulableTime(oldPod, newPod *v1.Pod) {
	transitionTime := o.getPodUnschedulableTime(newPod)
	if transitionTime == nil {
		return
	}
	if isSchedulingGated(oldPod) {
		// The condition status stays False on SchedulingGated -> Unschedulable, so
		// LastTransitionTime is still from when the pod was gated. The same holds
		// if the informer coalesced the SchedulingGated update with the ungating.
		now := o.clock.Now()
		transitionTime = &now
	}
	o.mux.Lock()
	defer o.mux.Unlock()
	if sd := o.getPodStateDataNoLock(newPod); sd != nil {
		sd.setUnschedulableSinceIfUnset(transitionTime)
	}
}

func (o *PodStateObserver) onAdd(obj interface{}) {
	pod, ok := obj.(*v1.Pod)
	if !ok {
		klog.Warningf("Informer has incorrect object type: %v", obj)
		return
	}
	o.track(pod, o.getPodUnschedulableTime(pod))
	if hasNominatedNode(pod) {
		o.observeNominated(pod)
	}
}

// track starts tracking the pod if it is pending and in scope for the reaction
// time SLO.
func (o *PodStateObserver) track(pod *v1.Pod, unschedulableSince *time.Time) {
	if pod.Spec.NodeName != "" {
		return
	}
	// CA skips terminating pods (see kube_util.ArrangePodsBySchedulability).
	if pod.DeletionTimestamp != nil {
		return
	}
	if o.shouldIgnorePod(pod) {
		return
	}
	if !o.ownsPod(pod) {
		return
	}

	o.mux.Lock()
	defer o.mux.Unlock()

	if o.isPodAlreadyTrackedNoLock(pod) {
		klog.Warningf("PodStateObserver.track: %v (UID=%v) unscheduled already existing", pod.Name, pod.UID)
		return
	}
	o.logLimiter.Logf(5, "PodStateObserver.track: %v (UID=%v) unscheduled", pod.Name, pod.UID)

	o.unreportedPodStates[pod.UID] = &podStateData{
		namespace:          pod.Namespace,
		name:               pod.Name,
		systemPod:          o.systemPodsClassifier.IsSystemPod(pod),
		hasPVC:             HasPVC(pod),
		hasCSI:             HasCSI(pod),
		reactionType:       metrics.NoReaction,
		unschedulableSince: unschedulableSince,
		scaleUpEligibleAt:  o.scaleUpEligibleAt(pod),
		cccName:            o.getPodCccName(pod),
		allocationMode:     podutils.DeviceAllocationModeForPod(pod),
	}
}

func (o *PodStateObserver) getPodCccName(pod *v1.Pod) string {
	_, name, err := o.npcCrdLister.PodCrd(pod)
	if err != nil {
		klog.Warningf("Failed to get CCC for pod %s/%s: %v", pod.Namespace, pod.Name, err)
	}
	return name
}

func (o *PodStateObserver) onUpdate(oldObj, newObj interface{}) {
	newPod, ok := newObj.(*v1.Pod)
	if !ok {
		klog.Warningf("Informer has incorrect object type: %v", newObj)
		return
	}
	oldPod, ok := oldObj.(*v1.Pod)
	if !ok {
		klog.Warningf("Informer has incorrect object type: %v", newObj)
		return
	}
	if hasSchedulingGates(oldPod) && !hasSchedulingGates(newPod) {
		// Gated pods are ignored. CA can act on the pod only once its gates are removed.
		o.track(newPod, nil)
	}
	// if pod is marked as unscheduled we want to store the last transition timestamp
	o.updatePodUnschedulableTime(oldPod, newPod)
	if oldPod.Annotations[annotations.PodScaleUpDelayAnnotationKey] != newPod.Annotations[annotations.PodScaleUpDelayAnnotationKey] {
		o.updateScaleUpEligibleAt(newPod)
	}
	switch {
	case oldPod.Spec.NodeName == "" && newPod.Spec.NodeName != "":
		// Pods are only scheduled once in their lifetime, so we can safely delete it now.
		o.observeReactionAndForgetPod(newPod, metrics.Scheduled)
	case oldPod.DeletionTimestamp == nil && newPod.DeletionTimestamp != nil:
		// A pod waiting on finalizers can stay around long after it starts
		// terminating, but CA stops acting on it right away.
		o.observeReactionAndForgetPod(newPod, metrics.Deleted)
	case hasNominatedNode(newPod):
		// CA treats pods with Status.NominatedNodeName set as allocated on that
		// node (kube_util.ArrangePodsBySchedulability) and never acts on them.
		// Checked on every update, not only when the nomination appears, as the
		// pod may be marked Unschedulable only after it was nominated.
		o.observeNominated(newPod)
	}
}

// observeNominated reports NoActionNeeded for a tracked pod once kube-scheduler
// nominates a node for it, e.g. while preempted pods terminate. Pods that were
// never marked unschedulable, e.g. nominated via
// NominatedNodeNameForExpectation while PreBind runs, can't time out and are
// reported as Scheduled once bound. Pods already reported as NoActionNeeded
// are skipped.
func (o *PodStateObserver) observeNominated(pod *v1.Pod) {
	o.mux.Lock()
	data := o.getPodStateDataNoLock(pod)
	shouldReport := data != nil && data.unschedulableSince != nil && data.reactionType != metrics.NoActionNeeded
	o.mux.Unlock()
	if shouldReport {
		o.ObserveReaction([]*v1.Pod{pod}, metrics.NoActionNeeded)
	}
}

func (o *PodStateObserver) onDelete(obj interface{}) {
	// If the watch dropped before the deletion was seen, the informer passes a
	// tombstone instead of the pod.
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*v1.Pod)
	if !ok {
		klog.Warningf("Informer has incorrect object type: %v", obj)
		return
	}
	if pod.Spec.NodeName != "" {
		return
	}
	o.observeReactionAndForgetPod(pod, metrics.Deleted)
}

func (o *PodStateObserver) observeReactionAndForgetPod(pod *v1.Pod, reactionType metrics.ReactionType) {
	info := o.getReactionDataAndRemove(pod)
	if info == nil {
		// No data - skip.
		return
	}
	if !o.ownsPod(pod) {
		o.logLimiter.Logf(4, "PodStateObserver: not reporting pod %v (UID=%v) %v, it's owned by another autoscaler instance", pod.Name, pod.UID, reactionType)
		return
	}
	reactionTime := info.elapsedReactionTime(o.clock.Now())
	var logMessage string
	var logLevel klog.Level
	o.recordFirstReaction(reactionTime, *info, reactionType)
	if reactionTime > loggingThreshold {
		logMessage = "PodStateObserver: overdue reaction for pod %v (UID=%v) - %v after %v (%d loops waited)"
		logLevel = klog.Level(1)
	} else {
		logMessage = "PodStateObserver: Pod %v (UID=%v) %v after %v (%d loops waited)"
		logLevel = klog.Level(5)
	}

	o.logLimiter.Logf(logLevel, logMessage, pod.Name, pod.UID, reactionType, reactionTime, info.loopsWaited)
}

func (o *PodStateObserver) getReactionDataAndRemove(pod *v1.Pod) *podStateData {
	o.mux.Lock()
	defer o.mux.Unlock()

	if info, found := o.unreportedPodStates[pod.UID]; found {
		delete(o.unreportedPodStates, pod.UID)
		return info
	}

	delete(o.reportedPodStates, pod.UID)
	return nil
}

func (o *PodStateObserver) updateAndGetReactionDataToReport(pods []*v1.Pod, reactionType metrics.ReactionType) map[*v1.Pod]podStateData {
	o.mux.Lock()
	defer o.mux.Unlock()

	res := make(map[*v1.Pod]podStateData, len(pods))
	for _, pod := range pods {
		if info, found := o.unreportedPodStates[pod.UID]; found {
			delete(o.unreportedPodStates, pod.UID)
			o.reportedPodStates[pod.UID] = info

			info.reactionType = reactionType
			res[pod] = *info
		} else if info, found := o.reportedPodStates[pod.UID]; found {
			info.reactionType = reactionType
		} else {
			listerPod, err := o.informerFactory.Core().V1().Pods().Lister().Pods(pod.Namespace).Get(pod.Name)
			if err == nil && listerPod != nil && listerPod.UID == pod.UID && listerPod.Spec.NodeName == "" {
				// TODO(b/586889370): With ownership filtering, a pod also gets
				// here when it becomes owned by this instance after creation
				// (e.g. its ComputeClass is created later or handed over).
				// Until we start tracking pods on ownership changes, they are
				// omitted from reaction-time/pending-pod metrics and trigger
				// the warning below. For the future fix: clamp
				// unschedulableSince to handover time (e.g. via a ComputeClass
				// informer) rather than using PodScheduled.LastTransitionTime,
				// so the new owner isn't charged for pre-handover wait time.
				// An active, unscheduled pod that still exists in the cluster but is missing
				// from the tracking maps represents an anomaly (e.g. due to informer lag,
				// missed OnAdd events, or startup sync timing issues).
				// We log this warning to catch cases where the observer loses track of active
				// unscheduled pods, which helps identify metric tracking gaps or race conditions.
				o.logLimiter.Warningf(0, "PodStateObserver.updateAndGetReactionDataToReport: pod %v (UID=%v) still exists in cluster but is missing from tracking in reaction %v",
					pod.Name, pod.UID, reactionType)
			}
		}
	}
	return res
}

func (o *PodStateObserver) processTimedOutPods() map[types.UID]podStateData {
	o.mux.Lock()
	defer o.mux.Unlock()

	now := o.clock.Now()
	timeoutPods := make(map[types.UID]podStateData)

	for uid, sd := range o.unreportedPodStates {
		if !sd.isTimedOut(now) {
			continue
		}
		sd.reactionType = metrics.Timeout
		timeoutPods[uid] = *sd
		delete(o.unreportedPodStates, uid)
		o.reportedPodStates[uid] = sd
	}
	return timeoutPods
}

func (o *PodStateObserver) reportTimeoutPods() {
	o.forgetUnownedPods()
	loggingQuota := logging.OverdueReactionsLoggingQuota()
	timeoutPods := o.processTimedOutPods()
	for uid, info := range timeoutPods {
		o.recordFirstReaction(metrics.MaxReactionTime, info, metrics.Timeout)
		klogx.V(1).UpTo(loggingQuota).Infof("PodStateObserver: timeout for pod (systemPod=%v, hasPVC=%v, hasCSI=%v, loopsWaited=%d) with UID=%v", info.systemPod, info.hasPVC, info.hasCSI, info.loopsWaited, uid)
	}
	klogx.V(1).Over(loggingQuota).Infof("PodStateObserver: There are also %d other pods experiencing timeout for reaction", -loggingQuota.Left())
}

// ownsPod reports whether this CA instance still owns the pod. Without
// ownership filtering every pod is owned.
func (o *PodStateObserver) ownsPod(pod *v1.Pod) bool {
	return !o.podOwnershipFiltering || o.npcCrdLister == nil || o.npcCrdLister.IsPodOwned(pod)
}

// dropUnowned removes pods owned by another CA instance from tracking
// without reporting them.
func (o *PodStateObserver) dropUnowned(pods []*v1.Pod) {
	if len(pods) == 0 {
		return
	}
	o.mux.Lock()
	var count int
	var example *v1.Pod
	for _, pod := range pods {
		if o.isPodAlreadyTrackedNoLock(pod) {
			delete(o.unreportedPodStates, pod.UID)
			delete(o.reportedPodStates, pod.UID)
			example = pod
			count++
		}
	}
	o.mux.Unlock()
	if count > 0 {
		o.logLimiter.Logf(4, "PodStateObserver: stopped tracking %d pods (e.g. %v, UID=%v) owned by another autoscaler instance", count, example.Name, example.UID)
	}
}

// forgetUnownedPods stops tracking, without reporting them, the pods another CA
// instance owns now. Creating or updating a ComputeClass does not trigger a Pod
// event, so re-checking ownership only in ObserveReaction and
// observeReactionAndForgetPod is not enough for pods that stay pending: without
// this periodic sweep they would hit a false timeout on this instance, stay in
// the pending-pod gauges (including reportedPodStates), and keep a stale
// unschedulableSince if ownership later returned.
func (o *PodStateObserver) forgetUnownedPods() {
	if !o.podOwnershipFiltering || o.npcCrdLister == nil {
		return
	}

	type trackedPod struct {
		uid       types.UID
		namespace string
		name      string
	}
	// Look the pods up outside the lock: there can be many of them.
	o.mux.Lock()
	tracked := make([]trackedPod, 0, len(o.unreportedPodStates)+len(o.reportedPodStates))
	for _, states := range []map[types.UID]*podStateData{o.unreportedPodStates, o.reportedPodStates} {
		for uid, data := range states {
			tracked = append(tracked, trackedPod{uid: uid, namespace: data.namespace, name: data.name})
		}
	}
	o.mux.Unlock()

	podLister := o.informerFactory.Core().V1().Pods().Lister()
	var unowned []*v1.Pod
	for _, p := range tracked {
		pod, err := podLister.Pods(p.namespace).Get(p.name)
		if err != nil || pod.UID != p.uid {
			// The pod is gone; onDelete forgets it.
			continue
		}
		if !o.npcCrdLister.IsPodOwned(pod) {
			unowned = append(unowned, pod)
		}
	}
	o.dropUnowned(unowned)
}

// Creating podStates snapshot is expected to minimize the time that the lock is held on the mutex.
// The temporal additional memory consumption is an accepted tradeoff (this memory will quickly be garbage collected)
func (o *PodStateObserver) getPodStatesSnapshot() []podStateData {
	o.mux.Lock()
	defer o.mux.Unlock()
	totalPods := len(o.unreportedPodStates) + len(o.reportedPodStates)
	podData := make([]podStateData, 0, totalPods)

	for _, data := range o.unreportedPodStates {
		podData = append(podData, *data)
	}
	for _, data := range o.reportedPodStates {
		podData = append(podData, *data)
	}

	return podData
}

func (o *PodStateObserver) calculatePendingPods() []podstatetypes.PendingPodsMetric {
	podData := o.getPodStatesSnapshot()
	return calculatePendingPodsMetricFromPodData(podData)
}

func (o *PodStateObserver) calculatePendingPodsPerCcc() []podstatetypes.PendingPodsPerCccMetric {
	podData := o.getPodStatesSnapshot()
	podsPerCcc := make(map[string][]podStateData)

	for _, pod := range podData {
		podsPerCcc[pod.cccName] = append(podsPerCcc[pod.cccName], pod)
	}
	cccNames := o.getCCCNames()
	for cccName := range cccNames {
		if _, ok := podsPerCcc[cccName]; !ok {
			podsPerCcc[cccName] = nil
		}
	}

	var result []podstatetypes.PendingPodsPerCccMetric
	for cccName, podData := range podsPerCcc {
		podsMetrics := calculatePendingPodsMetricFromPodData(podData)
		for _, metric := range podsMetrics {
			result = append(result, podstatetypes.PendingPodsPerCccMetric{PendingPodsMetric: metric, CccName: cccName})
		}
	}

	return result
}

func (o *PodStateObserver) getCCCNames() map[string]bool {
	cccNames := make(map[string]bool)
	crds, err := o.npcCrdLister.ListCrds()
	if err != nil {
		klog.Warningf("PodStateObserver.getCCCNames: failed to list CRDs: %v", err)
	} else {
		for _, crd := range crds {
			cccNames[crd.Name()] = true
		}
	}

	if defaultCrd, _, found := o.npcCrdLister.Default(); found {
		cccNames[defaultCrd] = true
	}
	return cccNames
}

func (o *PodStateObserver) getPodUnschedulableTime(pod *v1.Pod) *time.Time {
	// if pod is marked as unscheduled we want to store the last transition timestamp
	_, condition := podv1.GetPodCondition(&pod.Status, v1.PodScheduled)
	if condition != nil && condition.Status == v1.ConditionFalse && condition.Reason == v1.PodReasonUnschedulable {
		res := condition.LastTransitionTime.Time
		if o.autoscalerStartTime.After(res) {
			res = o.autoscalerStartTime
		}
		return &res
	}
	return nil
}

// scaleUpEligibleAt returns when the pod's scale-up delay ends, i.e. when
// StaticAutoscaler.filterOutYoungPods stops withholding it from scale-up. For a
// pod without a delay, that's its creation time. Like filterOutYoungPods, it
// ignores pod-scale-up-delay annotations that are invalid or shorter than
// --new-pod-scale-up-delay.
// TODO(b/587286812): Use a helper shared with filterOutYoungPods once upstream
// exports one, so the two can't drift.
func (o *PodStateObserver) scaleUpEligibleAt(pod *v1.Pod) time.Time {
	delay := o.newPodScaleUpDelay
	if val, ok := pod.Annotations[annotations.PodScaleUpDelayAnnotationKey]; ok {
		if parsed, err := time.ParseDuration(val); err == nil && parsed > delay {
			delay = parsed
		}
	}
	return pod.CreationTimestamp.Add(delay)
}

// updateScaleUpEligibleAt recomputes scaleUpEligibleAt for a pod whose reaction
// hasn't been reported yet, as filterOutYoungPods re-reads the
// pod-scale-up-delay annotation on every loop. Already reported reactions are
// not changed.
func (o *PodStateObserver) updateScaleUpEligibleAt(pod *v1.Pod) {
	eligibleAt := o.scaleUpEligibleAt(pod)
	o.mux.Lock()
	defer o.mux.Unlock()
	if data, ok := o.unreportedPodStates[pod.UID]; ok {
		data.scaleUpEligibleAt = eligibleAt
	}
}

func hasSchedulingGates(pod *v1.Pod) bool {
	return len(pod.Spec.SchedulingGates) > 0
}

// hasNominatedNode reports whether a node is nominated for the pod, e.g. by
// kube-scheduler after preempting pods there. Like
// kube_util.ArrangePodsBySchedulability, CA treats such pods as allocated on
// that node rather than unschedulable, so it never acts on them.
func hasNominatedNode(pod *v1.Pod) bool {
	return pod.Status.NominatedNodeName != ""
}

// isSchedulingGated reports whether the pod is gated, or was gated the last
// time kube-scheduler set its PodScheduled condition.
func isSchedulingGated(pod *v1.Pod) bool {
	if hasSchedulingGates(pod) {
		return true
	}
	_, condition := podv1.GetPodCondition(&pod.Status, v1.PodScheduled)
	return condition != nil && condition.Reason == v1.PodReasonSchedulingGated
}

type pendingPodCounts struct {
	provisioningInProgress int
	unableToProvision      int
	unprocessed            int
	noActionTaken          int
}

func calculatePendingPodsMetricFromPodData(podData []podStateData) []podstatetypes.PendingPodsMetric {
	systemPodCounts := pendingPodCounts{}
	nonSystemPodCounts := pendingPodCounts{}
	for _, data := range podData {
		// Skip pods that are no longer considered pending for this metric.
		if data.reactionType == metrics.Scheduled || data.reactionType == metrics.Deleted {
			continue
		}
		counts := selectCounts(data.systemPod, &systemPodCounts, &nonSystemPodCounts)
		switch data.reactionType {
		case metrics.ScaleUp, metrics.EkUpsize:
			counts.provisioningInProgress++
		case metrics.Unhelpable:
			counts.unableToProvision++
		case metrics.NoActionNeeded:
			counts.noActionTaken++
		case metrics.NoReaction, metrics.Timeout:
			counts.unprocessed++
		}
	}
	var result []podstatetypes.PendingPodsMetric
	for _, systemPod := range []bool{true, false} {
		counts := selectCounts(systemPod, &systemPodCounts, &nonSystemPodCounts)
		result = append(result, podstatetypes.PendingPodsMetric{Kind: podstatetypes.ProvisioningInProgress, SystemPod: systemPod, Count: counts.provisioningInProgress})
		result = append(result, podstatetypes.PendingPodsMetric{Kind: podstatetypes.UnableToProvision, SystemPod: systemPod, Count: counts.unableToProvision})
		result = append(result, podstatetypes.PendingPodsMetric{Kind: podstatetypes.Unprocessed, SystemPod: systemPod, Count: counts.unprocessed})
		result = append(result, podstatetypes.PendingPodsMetric{Kind: podstatetypes.NoActionTaken, SystemPod: systemPod, Count: counts.noActionTaken})
	}
	return result
}

func selectCounts(systemPod bool, systemCounts, nonSystemCounts *pendingPodCounts) *pendingPodCounts {
	if systemPod {
		return systemCounts
	}
	return nonSystemCounts
}

func HasPVC(pod *v1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.PersistentVolumeClaim != nil {
			return true
		}
	}
	return false
}

func HasCSI(pod *v1.Pod) bool {
	for _, vol := range pod.Spec.Volumes {
		if vol.CSI != nil {
			return true
		}
	}
	return false
}
