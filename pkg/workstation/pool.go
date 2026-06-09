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
	"sync"
)

// Pool holds configuration and runtime state for workstation workers.
//
// Slot model:
//
//	┌──────────────────────────────────────────────────────┐
//	│  sharedSema (cap = maxWorkers - priorityReserved)    │ ← common + priority
//	│  prioritySema (cap = priorityReserved)               │ ← priority only
//	└──────────────────────────────────────────────────────┘
//
// Common tasks can only use shared slots. Priority tasks can use either,
// guaranteeing priority is never blocked when all shared slots are full.
type Pool struct {
	maxWorkers       int
	priorityReserved int

	mu     sync.Mutex
	active int

	sharedSema   chan struct{}
	prioritySema chan struct{}
}

// NewPool creates a new workstation Pool.
// priorityReserved slots are reserved exclusively for priority tasks.
// The remaining (maxWorkers - priorityReserved) slots are shared.
func NewPool(maxWorkers, priorityReserved int) *Pool {
	if priorityReserved < 0 {
		priorityReserved = 0
	}
	if priorityReserved > maxWorkers {
		priorityReserved = maxWorkers
	}
	return &Pool{
		maxWorkers:       maxWorkers,
		priorityReserved: priorityReserved,
		sharedSema:       make(chan struct{}, maxWorkers-priorityReserved),
		prioritySema:     make(chan struct{}, priorityReserved),
	}
}

// AcquireSlot acquires a shared concurrency slot for common tasks.
// Blocks until a shared slot is available or context is cancelled.
func (p *Pool) AcquireSlot(ctx context.Context) (func(), bool) {
	return p.acquire(ctx, p.sharedSema)
}

// AcquirePrioritySlot acquires a slot for priority tasks.
// Tries priority-reserved slots first, falls back to shared slots.
// This guarantees priority is never blocked by common tasks filling shared slots.
func (p *Pool) AcquirePrioritySlot(ctx context.Context) (func(), bool) {
	// Try reserved slot first (non-blocking).
	select {
	case p.prioritySema <- struct{}{}:
		p.mu.Lock()
		p.active++
		p.mu.Unlock()
		return func() {
			p.mu.Lock()
			p.active--
			p.mu.Unlock()
			<-p.prioritySema
		}, true
	default:
	}
	// Fall back to shared slot (blocking).
	return p.acquire(ctx, p.sharedSema)
}

func (p *Pool) acquire(ctx context.Context, sema chan struct{}) (func(), bool) {
	select {
	case sema <- struct{}{}:
		p.mu.Lock()
		p.active++
		p.mu.Unlock()
		return func() {
			p.mu.Lock()
			p.active--
			p.mu.Unlock()
			<-sema
		}, true
	case <-ctx.Done():
		return nil, false
	}
}

// MaxWorkers returns the total worker count.
func (p *Pool) MaxWorkers() int { return p.maxWorkers }

// PriorityReserved returns the number of reserved priority slots.
func (p *Pool) PriorityReserved() int { return p.priorityReserved }
