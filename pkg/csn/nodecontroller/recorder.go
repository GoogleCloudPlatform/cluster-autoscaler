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

package nodecontroller

import (
	"context"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	cbv1beta1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	v1core "k8s.io/client-go/kubernetes/typed/core/v1"
	kube_record "k8s.io/client-go/tools/record"
	kubeutil "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

const (
	// eventRecorderQPS sets the token-bucket rate to 0.1 QPS (1 token per 10s,
	// 6/min) per (CapacityBuffer, Type, Reason) so long-lived standby buffers
	// serving recurring Consume -> Replenish -> Suspend cycles do not run dry
	// after their initial 25-token burst.
	//
	// client-go evaluates token accrual and flushes lazily on incoming Events (no
	// background timer): once the 25-token burst is exhausted, throttled aggregate
	// Count increments stay in memory unless a subsequent matching Event arrives
	// once >=1 token has accrued and within eventAggregatorMaxIntervalSeconds of
	// the previous matching Event.
	eventRecorderQPS = 0.1

	// eventAggregatorMaxIntervalSeconds resets the EventAggregator streak after
	// 30s of quiet (down from client-go's 600s idle timeout) so steady-state
	// operations (>30s apart) stay individual rather than sticking in
	// "(combined from similar events)", while still grouping staggered multi-zone
	// completions, back-to-back 10s loops, and jittered retries.
	//
	// Because EventAggregator measures the sliding idle gap since the previous
	// Event (and PopAny pins localKeys at MaxEvents-1 once triggered), a larger
	// window (e.g. 90s) would accumulate healthy 3-zone consumption waves ~45-85s
	// apart into combined mode even with a full 25-token bucket. Meanwhile, >30s
	// of quiet after an exhausted burst already accrues >=3 tokens at 0.1 QPS
	// (covering all 3 zones of a standard regional GKE wave), while keeping
	// MaxEvents=10 preserves individual events on healthy 4-9 MIG buffers.
	// Buffers can have many MIGs especially when used with CCC.
	eventAggregatorMaxIntervalSeconds = 30

	eventSourceComponent = "cluster-autoscaler"
)

var recorderScheme = runtime.NewScheme()

func init() {
	utilruntime.Must(scheme.AddToScheme(recorderScheme))
	utilruntime.Must(cbv1beta1.AddToScheme(recorderScheme))
}

// NewEventRecorder creates an EventRecorder configured for CSNNodeController's
// one-shot node-lifecycle events on CapacityBuffers.
//
// Unlike CA's shared loop recorder (BurstSize=1, QPS=1/300 per object+reason to
// suppress 10s polling noise), CSN emits events only when async MIG operations
// complete or permanently fail, and a healthy Standby CapacityBuffer repeatedly
// cycles through Consume and Suspend across traffic spikes. It keeps client-go's
// defaults for BurstSize (25) and MaxEvents (10) while overriding QPS,
// MaxIntervalInSeconds, and SpamKeyFunc.
func NewEventRecorder(ctx context.Context, kubeClient clientset.Interface) kube_record.EventRecorder {
	var sink kube_record.EventSink
	if kubeClient != nil {
		sink = kubeutil.WrapEventSinkWithLogging(&v1core.EventSinkImpl{
			Interface: kubeClient.CoreV1().Events(""),
		})
	}
	return newEventRecorder(ctx, sink)
}

func newEventRecorder(ctx context.Context, sink kube_record.EventSink) kube_record.EventRecorder {
	broadcaster := kube_record.NewBroadcaster(
		kube_record.WithContext(ctx),
		kube_record.WithCorrelatorOptions(kube_record.CorrelatorOptions{
			QPS:                  eventRecorderQPS,
			MaxIntervalInSeconds: eventAggregatorMaxIntervalSeconds,
			SpamKeyFunc:          spamKey,
		}),
	)
	if sink != nil {
		broadcaster.StartRecordingToSink(sink)
	}
	return broadcaster.NewRecorder(recorderScheme, v1.EventSource{Component: eventSourceComponent})
}

// spamKey includes event.Reason and event.Type (unlike client-go's default
// getSpamKey, which omits Reason) so StandbyBufferNodesSuspended and
// StandbyBufferNodesConsumed have independent token buckets per CapacityBuffer.
// It intentionally excludes event.Message because unique GCE VM suffixes would
// otherwise allocate a fresh bucket per event and bypass rate limiting.
func spamKey(event *v1.Event) string {
	return strings.Join([]string{
		event.Reason,
		event.Type,
		event.Source.Component,
		event.Source.Host,
		event.InvolvedObject.Kind,
		event.InvolvedObject.Namespace,
		event.InvolvedObject.Name,
		string(event.InvolvedObject.UID),
		event.InvolvedObject.APIVersion,
	}, "|")
}
