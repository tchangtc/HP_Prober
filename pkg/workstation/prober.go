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
package workstation

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/tcherry/prober/api/v1alpha1"
	"github.com/tcherry/prober/pkg/common"
	"github.com/tcherry/prober/pkg/probe"
	"github.com/tcherry/prober/pkg/queue"
	"github.com/tcherry/prober/pkg/scheduler"
	customTypes "github.com/tcherry/prober/pkg/types"
)

// Prober manages network diagnostic tasks for workstation-level targets.
//
// Scheduling model (v2 — heap-based, priority-aware):
//
//	PriorityScheduler → PriorityRingHPQueue ─┐
//	CommonScheduler   → CommonRingHPQueue   ─┤→ N Workers (priority-first polling)
//
// The worker checks the priority queue non-blockingly before blocking on
// the common queue, eliminating priority starvation.
type Prober struct {
	Client client.Client

	priorityScheduler *scheduler.Scheduler
	commonScheduler   *scheduler.Scheduler

	priorityWorkStationQueue *queue.RingHPQueue[string]
	commonWorkStationQueue   *queue.RingHPQueue[string]

	minSystemWait time.Duration
	inFlight      sync.Map
	lastExec      sync.Map

	pool *Pool
}

// NewProber creates a new workstation Prober.
func NewProber(c client.Client, pool *Pool, priorityCap, commonCap int) *Prober {
	pq := queue.NewRingHPQueue[string](priorityCap)
	cq := queue.NewRingHPQueue[string](commonCap)

	pAdapter := scheduler.QueueAdapter{EnqueueFunc: pq.EnqueueFront}
	cAdapter := scheduler.QueueAdapter{EnqueueFunc: cq.EnqueueFront}

	return &Prober{
		Client:                    c,
		priorityScheduler:         scheduler.New(pAdapter, customTypes.DefaultMinSystemWait),
		commonScheduler:           scheduler.New(cAdapter, customTypes.DefaultMinSystemWait),
		priorityWorkStationQueue:  pq,
		commonWorkStationQueue:    cq,
		minSystemWait:             customTypes.DefaultMinSystemWait,
		pool:                      pool,
	}
}

// MaxWorkers returns the configured number of workers for this prober.
func (m *Prober) MaxWorkers() int { return m.pool.maxWorkers }

// Schedulers returns both schedulers for introspection.
func (m *Prober) Schedulers() (priority, common *scheduler.Scheduler) {
	return m.priorityScheduler, m.commonScheduler
}

// PriorityQueueLen returns the priority queue depth.
func (m *Prober) PriorityQueueLen() int { return m.priorityWorkStationQueue.Len() }

// CommonQueueLen returns the common queue depth.
func (m *Prober) CommonQueueLen() int { return m.commonWorkStationQueue.Len() }

// AddCommon registers a regular workstation target.
// Enqueues immediately for first execution; the scheduler handles re-scheduling.
func (m *Prober) AddCommon(key string) {
	if m.commonScheduler.Contains(key) {
		return
	}
	m.commonScheduler.Add(key)
	m.commonWorkStationQueue.EnqueueFront(key) // immediate first enqueue
}

// AddPriority registers a priority (ops) workstation target.
// Enqueues immediately for first execution; the scheduler handles re-scheduling.
func (m *Prober) AddPriority(key string) {
	if m.priorityScheduler.Contains(key) {
		return
	}
	m.priorityScheduler.Add(key)
	m.priorityWorkStationQueue.EnqueueFront(key) // immediate first enqueue
}

// Remove unregisters a workstation target from both schedulers.
func (m *Prober) Remove(key string) {
	m.commonScheduler.Remove(key)
	m.priorityScheduler.Remove(key)
	m.inFlight.Delete(key)
	m.lastExec.Delete(key)
}

// ScheduleDynamic runs both heap-based scheduling loops.
// Priority scheduler runs independently to prevent head-of-line blocking.
func (m *Prober) ScheduleDynamic(ctx context.Context) {
	innerCtx, cancel := context.WithCancel(ctx)

	go func() {
		m.priorityScheduler.Run(innerCtx)
	}()

	m.commonScheduler.Run(innerCtx)
	cancel()
}

// Worker polls both queues with priority preference.
//
// v2 fix: previously the worker blocked on common DequeueBlocking before
// checking priority, causing up to ~1s starvation when common queue was empty.
// Now priority tasks are always checked first every iteration.
func (m *Prober) Worker(resultCh chan<- customTypes.ProbeResult, ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Non-blocking priority check — every iteration.
		if pkey, pok := m.priorityWorkStationQueue.TryDequeue(); pok {
			if common.TryStartProcessing(&m.inFlight, &m.lastExec, pkey, m.minSystemWait) {
				common.RunTaskPriority(ctx, pkey, m.pool, m.processProber, resultCh, &m.lastExec, &m.inFlight)
			} else {
				m.priorityWorkStationQueue.EnqueueFront(pkey)
			}
			continue // re-check priority before falling to common
		}

		// Block on common queue.
		ckey, err := m.commonWorkStationQueue.DequeueBlocking(ctx)
		if err != nil {
			return
		}

		if common.TryStartProcessing(&m.inFlight, &m.lastExec, ckey, m.minSystemWait) {
			common.RunTask(ctx, ckey, m.pool, m.processProber, resultCh, &m.lastExec, &m.inFlight)
		}
	}
}

// processProber performs the actual diagnostic for a given key.
func (m *Prober) processProber(ctx context.Context, key string, resultCh chan<- customTypes.ProbeResult) {
	logging := log.FromContext(ctx)
	logging.Info(fmt.Sprintf("start to process prober %s at %v", key, time.Now()))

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
		utilruntime.HandleError(fmt.Errorf("failed to process workstation prober %s/%s: %v", namespace, name, err))
	}
}

func (m *Prober) syncHandler(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool {
	logging := log.FromContext(ctx)

	// Check if targetAddress is specified
	if proberCR.Spec.TargetAddress == "" {
		logging.Error(fmt.Errorf("targetAddress is empty"), "cannot probe workstation", "prober", proberCR.Name)
		return false
	}

	// Build probe configuration
	var p *probe.Probe
	timeout := 5 * time.Second

	if proberCR.Spec.Probe != nil {
		// Use explicit probe configuration from spec
		if proberCR.Spec.Probe.Timeout != nil {
			timeout = proberCR.Spec.Probe.Timeout.Duration
		}

		strategy := probe.Strategy(proberCR.Spec.Probe.Strategy)
		if strategy == "" {
			// Auto-detect if strategy not specified
			strategy = probe.AutoDetect(proberCR.Spec.TargetAddress)
		}

		p = &probe.Probe{
			Strategy: strategy,
			Target:   proberCR.Spec.TargetAddress,
			Timeout:  timeout,
			Headers:  proberCR.Spec.Probe.Headers,
		}
	} else {
		// Auto-detect probe strategy
		p = probe.NewProbe(proberCR.Spec.TargetAddress, timeout)
	}

	// Execute probe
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
		proberCR.Status.Message = fmt.Sprintf("Probe successful (latency: %v)", result.Latency)
	} else {
		proberCR.Status.Phase = v1alpha1.NetWorkProberPhaseFailed
		proberCR.Status.Message = fmt.Sprintf("Probe failed: %s", result.Error)
	}

	logging.V(1).Info("workstation probe result",
		"prober", proberCR.Name,
		"target", proberCR.Spec.TargetAddress,
		"strategy", p.Strategy,
		"success", result.Success,
		"latency", result.Latency,
		"error", result.Error,
	)

	return result.Success
}

// Close closes both queues.
func (m *Prober) Close() {
	m.priorityWorkStationQueue.Close()
	m.commonWorkStationQueue.Close()
}
