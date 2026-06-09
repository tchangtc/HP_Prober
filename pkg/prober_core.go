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
package prober

import (
	"context"
	"sync"
	"sync/atomic"

	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/tcherry/prober/pkg/cluster"
	"github.com/tcherry/prober/pkg/types"
	"github.com/tcherry/prober/pkg/workstation"
)

const resultChBufSize = 256

// Prober orchestrates all sub-probers (cluster, workstation, ...).
type Prober struct {
	Client client.Client

	WorkStationProber *workstation.Prober
	ClusterProber     *cluster.Prober

	ready atomic.Bool
}

// IsReady returns true once Run has been called and the diagnostic loop is active.
func (m *Prober) IsReady() bool { return m.ready.Load() }

// IsAlive returns true while the process is running.
func (m *Prober) IsAlive() bool { return true }

// Run starts all sub-prober diagnostic loops.
//
// Architecture: fan-out / fan-in over a bounded ring buffer.
//
//	ScheduleDynamic (producer) → RingHPQueue → N Workers (fan-out)
//	N Workers → resultCh → 1 Collector (fan-in)
//
// Shutdown: close(stopCh) → cancel internal ctx → Close() queues →
// Wait for producers + workers → close(resultCh) → Collector exits.
func (m *Prober) Run(stopCh <-chan struct{}) error {
	defer utilruntime.HandleCrash()
	m.ready.Store(true)

	ctx := context.Background()
	logging := log.FromContext(ctx)
	logging.Info("Starting prober")

	resultCh := make(chan types.ProbeResult, resultChBufSize)

	var wgProducers, wgWorkers, wgCollector sync.WaitGroup
	ctx, cancel := context.WithCancel(ctx)

	wgProducers.Add(1)
	go func() {
		defer wgProducers.Done()
		m.WorkStationProber.ScheduleDynamic(ctx)
	}()

	wgProducers.Add(1)
	go func() {
		defer wgProducers.Done()
		m.ClusterProber.ScheduleDynamic(ctx)
	}()

	wgCollector.Add(1)
	go func() {
		defer wgCollector.Done()
		probeResultCollector(ctx, resultCh, stopCh)
	}()

	logging.Info("Starting workstation prober workers", "count", m.WorkStationProber.MaxWorkers())
	for range m.WorkStationProber.MaxWorkers() {
		wgWorkers.Add(1)
		go func() {
			defer wgWorkers.Done()
			m.WorkStationProber.Worker(resultCh, ctx)
		}()
	}

	logging.Info("Starting cluster prober workers", "count", m.ClusterProber.MaxWorkers())
	for range m.ClusterProber.MaxWorkers() {
		wgWorkers.Add(1)
		go func() {
			defer wgWorkers.Done()
			m.ClusterProber.Worker(resultCh, ctx)
		}()
	}

	<-stopCh
	logging.Info("prober received stop signal; shutting down ...")
	cancel()

	m.WorkStationProber.Close()
	m.ClusterProber.Close()

	wgProducers.Wait()
	wgWorkers.Wait()

	close(resultCh)
	wgCollector.Wait()

	return nil
}

func probeResultCollector(ctx context.Context, resultCh <-chan types.ProbeResult, stopCh <-chan struct{}) {
	logging := ctrl.Log.WithName("result-collector")
	logging.Info("Starting probe result collector")
	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		case r, ok := <-resultCh:
			if !ok {
				return
			}
			logging.V(2).Info("diagnostic status", "key", r.Key, "success", r.Success)
		}
	}
}
