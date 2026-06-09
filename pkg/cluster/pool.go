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
	"sync"
)

// Pool holds configuration and runtime state for cluster workers.
type Pool struct {
	maxWorkers int

	mu     sync.Mutex
	active int
	sema   chan struct{}
}

// NewPool creates a new cluster Pool.
func NewPool(maxWorkers int) *Pool {
	return &Pool{
		maxWorkers: maxWorkers,
		sema:       make(chan struct{}, maxWorkers),
	}
}

// AcquireSlot acquires a concurrency slot, blocking until available or context cancelled.
func (p *Pool) AcquireSlot(ctx context.Context) (func(), bool) {
	select {
	case p.sema <- struct{}{}:
		p.mu.Lock()
		p.active++
		p.mu.Unlock()
		return func() {
			p.mu.Lock()
			p.active--
			p.mu.Unlock()
			<-p.sema
		}, true
	case <-ctx.Done():
		return nil, false
	}
}
