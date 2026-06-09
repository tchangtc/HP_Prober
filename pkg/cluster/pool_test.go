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
	"testing"
	"time"
)

func TestNewPool(t *testing.T) {
	p := NewPool(4)
	if p.maxWorkers != 4 {
		t.Errorf("maxWorkers = %d, want 4", p.maxWorkers)
	}
	if cap(p.sema) != 4 {
		t.Errorf("sema capacity = %d, want 4", cap(p.sema))
	}
}

func TestAcquireSlot_Success(t *testing.T) {
	p := NewPool(2)

	release, ok := p.AcquireSlot(context.Background())
	if !ok {
		t.Fatal("should acquire slot successfully")
	}
	if release == nil {
		t.Fatal("release function should not be nil")
	}

	p.mu.Lock()
	if p.active != 1 {
		t.Errorf("active = %d, want 1", p.active)
	}
	p.mu.Unlock()

	release()

	p.mu.Lock()
	if p.active != 0 {
		t.Errorf("active = %d, want 0 after release", p.active)
	}
	p.mu.Unlock()
}

func TestAcquireSlot_FullPool(t *testing.T) {
	p := NewPool(1)

	// Acquire the only slot.
	release, ok := p.AcquireSlot(context.Background())
	if !ok {
		t.Fatal("should acquire first slot")
	}

	// Try to acquire another with a short timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, ok = p.AcquireSlot(ctx)
	if ok {
		t.Error("should fail when pool is full")
	}

	release()
}

func TestAcquireSlot_ContextCancelled(t *testing.T) {
	p := NewPool(1)

	// Acquire the only slot.
	release, _ := p.AcquireSlot(context.Background())
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately.

	_, ok := p.AcquireSlot(ctx)
	if ok {
		t.Error("should fail when context is already cancelled")
	}
}

func TestAcquireSlot_ConcurrentAccess(t *testing.T) {
	p := NewPool(4)
	var wg sync.WaitGroup
	const numGoroutines = 20

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, ok := p.AcquireSlot(context.Background())
			if !ok {
				return
			}
			// Simulate work.
			time.Sleep(10 * time.Millisecond)
			release()
		}()
	}

	wg.Wait()

	p.mu.Lock()
	if p.active != 0 {
		t.Errorf("active = %d, want 0 after all releases", p.active)
	}
	p.mu.Unlock()
}
