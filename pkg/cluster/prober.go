/*
Copyright 2026 The Prober Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/tcherry/prober/api/v1alpha1"
	"github.com/tcherry/prober/pkg/common"
	"github.com/tcherry/prober/pkg/probe"
	"github.com/tcherry/prober/pkg/queue"
	"github.com/tcherry/prober/pkg/scheduler"
	customTypes "github.com/tcherry/prober/pkg/types"
)

// Prober manages network diagnostic tasks for cluster-level targets.
//
// Scheduling model (v2 — heap-based):
//
//	Scheduler (O(log N)) → RingHPQueue → N Workers → processProber → CR update
//
// Replaces the O(N) round-robin scan with a priority-queue scheduler that
// scales to 100k+ tasks. Tasks are self-re-scheduling: the scheduler
// pops a due task, enqueues it, and immediately re-inserts at now+interval.
type Prober struct {
	Client client.Client

	scheduler    *scheduler.Scheduler
	clusterQueue *queue.RingHPQueue[string]

	minSystemWait time.Duration
	inFlight      sync.Map
	lastExec      sync.Map

	pool *Pool
}

// NewProber creates a new cluster Prober.
func NewProber(c client.Client, pool *Pool, capacity int) *Prober {
	q := queue.NewRingHPQueue[string](capacity)
	adapter := scheduler.QueueAdapter{EnqueueFunc: q.EnqueueFront}
	return &Prober{
		Client:        c,
		scheduler:     scheduler.New(adapter, customTypes.DefaultMinSystemWait),
		clusterQueue:  q,
		minSystemWait: customTypes.DefaultMinSystemWait,
		pool:          pool,
	}
}

// MaxWorkers returns the configured number of workers for this prober.
func (m *Prober) MaxWorkers() int { return m.pool.maxWorkers }

// Scheduler returns the underlying scheduler for introspection.
func (m *Prober) Scheduler() *scheduler.Scheduler { return m.scheduler }

// QueueLen returns the current work queue depth.
func (m *Prober) QueueLen() int { return m.clusterQueue.Len() }

// Add registers a new cluster target for probing.
// The key is enqueued immediately for first execution; the scheduler
// handles subsequent re-enqueues.
func (m *Prober) Add(key string) {
	if m.scheduler.Contains(key) {
		return
	}
	m.scheduler.Add(key)
	m.clusterQueue.EnqueueFront(key) // immediate first enqueue
}

// Remove unregisters a cluster target.
func (m *Prober) Remove(key string) {
	m.scheduler.Remove(key)
	m.inFlight.Delete(key)
	m.lastExec.Delete(key)
}

// ScheduleDynamic runs the heap-based scheduling loop.
// Replaces the O(N) round-robin scan. Blocks until ctx is cancelled.
func (m *Prober) ScheduleDynamic(ctx context.Context) {
	m.scheduler.Run(ctx)
}

// Worker blocks on the queue, dispatches each task via common.RunTask with slot acquisition.
func (m *Prober) Worker(resultCh chan<- customTypes.ProbeResult, ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		key, err := m.clusterQueue.DequeueBlocking(ctx)
		if err != nil {
			return
		}

		if common.TryStartProcessing(&m.inFlight, &m.lastExec, key, m.minSystemWait) {
			common.RunTask(ctx, key, m.pool, m.processProber, resultCh, &m.lastExec, &m.inFlight)
		}
	}
}

// processProber performs the actual diagnostic for a given cluster target.
func (m *Prober) processProber(ctx context.Context, key string, resultCh chan<- customTypes.ProbeResult) {
	logging := log.FromContext(ctx)
	logging.Info(fmt.Sprintf("start to process cluster prober %s at %v", key, time.Now()))

	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		utilruntime.HandleError(err)
		m.Remove(key)
		return
	}

	namespacedName := k8stypes.NamespacedName{Namespace: namespace, Name: name}
	err = common.UpdateProberWithRetry(
		ctx, m.Client, namespacedName, m.syncHandler,
		func() {
			m.Remove(key)
		}, resultCh, key)

	if err != nil {
		utilruntime.HandleError(fmt.Errorf("failed to process cluster prober %s/%s: %v", namespace, name, err))
	}
}

func (m *Prober) syncHandler(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool {
	logging := log.FromContext(ctx)

	// Check if kubeconfig is specified
	if proberCR.Spec.Kubeconfig == "" {
		logging.Error(fmt.Errorf("kubeconfig is empty"), "cannot probe cluster", "prober", proberCR.Name)
		return false
	}

	// Load kubeconfig
	config, err := clientcmd.BuildConfigFromFlags("", proberCR.Spec.Kubeconfig)
	if err != nil {
		logging.Error(err, "failed to load kubeconfig", "prober", proberCR.Name, "kubeconfig", proberCR.Spec.Kubeconfig)
		return false
	}

	// Probe the API server's /healthz endpoint
	healthzURL := fmt.Sprintf("%s/healthz", config.Host)
	timeout := 5 * time.Second

	if proberCR.Spec.Probe != nil && proberCR.Spec.Probe.Timeout != nil {
		timeout = proberCR.Spec.Probe.Timeout.Duration
	}

	p := probe.NewHTTPProbe(healthzURL, nil, timeout)
	result := p.Run(ctx)

	// Update status
	now := metav1.Now()
	proberCR.Status.LastProbeTime = &now
	proberCR.Status.ProbeResult = &v1alpha1.ProbeStatus{
		Success:   result.Success,
		Latency:   &metav1.Duration{Duration: result.Latency},
		Error:     result.Error,
		Timestamp: &now,
	}

	if result.Success {
		proberCR.Status.LastHealthy = &now
		proberCR.Status.Phase = v1alpha1.NetWorkProberPhaseRunning
		proberCR.Status.Message = fmt.Sprintf("API server healthy (latency: %v)", result.Latency)
	} else {
		proberCR.Status.Phase = v1alpha1.NetWorkProberPhaseFailed
		proberCR.Status.Message = fmt.Sprintf("API server probe failed: %s", result.Error)
	}

	logging.V(1).Info("cluster probe result",
		"prober", proberCR.Name,
		"apiServer", config.Host,
		"success", result.Success,
		"latency", result.Latency,
		"error", result.Error,
	)

	return result.Success
}

// Close closes the underlying queue.
func (m *Prober) Close() {
	m.clusterQueue.Close()
}
