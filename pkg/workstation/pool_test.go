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
	"testing"
	"time"
)

func TestNewPool(t *testing.T) {
	p := NewPool(8, 4)
	if p.maxWorkers != 8 {
		t.Errorf("maxWorkers = %d, want 8", p.maxWorkers)
	}
	if p.priorityReserved != 4 {
		t.Errorf("priorityReserved = %d, want 4", p.priorityReserved)
	}
	if cap(p.sharedSema) != 4 {
		t.Errorf("sharedSema capacity = %d, want 4", cap(p.sharedSema))
	}
	if cap(p.prioritySema) != 4 {
		t.Errorf("prioritySema capacity = %d, want 4", cap(p.prioritySema))
	}
}

func TestAcquireSlot_Success(t *testing.T) {
	p := NewPool(4, 2)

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
	p := NewPool(1, 0)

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
	p := NewPool(1, 0)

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
	p := NewPool(4, 2)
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

// --- Priority Slot Tests ---

func TestAcquirePrioritySlot_UsesReservedSlot(t *testing.T) {
	p := NewPool(8, 4)

	// Fill all 4 shared slots with common tasks.
	releases := make([]func(), 4)
	for i := range 4 {
		release, ok := p.AcquireSlot(context.Background())
		if !ok {
			t.Fatalf("should acquire shared slot %d", i)
		}
		releases[i] = release
	}

	// Priority should still acquire via reserved slot (non-blocking).
	pRelease, ok := p.AcquirePrioritySlot(context.Background())
	if !ok {
		t.Fatal("priority should acquire reserved slot even when shared slots are full")
	}
	pRelease()

	// Clean up shared slots.
	for _, r := range releases {
		r()
	}
}

func TestAcquirePrioritySlot_FallsBackToShared(t *testing.T) {
	p := NewPool(4, 2) // 2 shared + 2 reserved

	// Fill all 2 reserved slots.
	pReleases := make([]func(), 2)
	for i := range 2 {
		release, ok := p.AcquirePrioritySlot(context.Background())
		if !ok {
			t.Fatalf("should acquire priority slot %d", i)
		}
		pReleases[i] = release
	}

	// Third priority call should fall back to shared slot.
	release, ok := p.AcquirePrioritySlot(context.Background())
	if !ok {
		t.Fatal("priority should fall back to shared slot")
	}
	release()

	for _, r := range pReleases {
		r()
	}
}

func TestAcquirePrioritySlot_CommonBlocked_PriorityNotBlocked(t *testing.T) {
	// Simulate the extreme scenario: all shared slots consumed by common tasks.
	// Priority task arrives — must NOT be blocked.
	p := NewPool(8, 4) // 4 shared + 4 reserved

	// 8 goroutines try to fill all shared slots.
	var wg sync.WaitGroup
	sharedHeld := make(chan struct{}, 4)

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, ok := p.AcquireSlot(context.Background())
			if !ok {
				return
			}
			sharedHeld <- struct{}{}
			time.Sleep(200 * time.Millisecond) // hold the slot
			release()
		}()
	}

	// Wait for all shared slots to be held.
	for range 4 {
		<-sharedHeld
	}

	// Now a priority task arrives. With reserved slots, it must succeed immediately.
	start := time.Now()
	pRelease, ok := p.AcquirePrioritySlot(context.Background())
	elapsed := time.Since(start)

	if !ok {
		t.Fatal("priority must acquire slot when all shared slots are full")
	}
	if elapsed > 10*time.Millisecond {
		t.Errorf("priority took %v, should be instant (<10ms)", elapsed)
	}
	pRelease()

	wg.Wait()
}

func TestNewPool_EdgeCases(t *testing.T) {
	// priorityReserved > maxWorkers → clamped.
	p := NewPool(4, 10)
	if cap(p.sharedSema) != 0 {
		t.Errorf("sharedSema cap = %d, want 0", cap(p.sharedSema))
	}
	if cap(p.prioritySema) != 4 {
		t.Errorf("prioritySema cap = %d, want 4", cap(p.prioritySema))
	}

	// priorityReserved < 0 → clamped to 0.
	p2 := NewPool(4, -1)
	if cap(p2.sharedSema) != 4 {
		t.Errorf("sharedSema cap = %d, want 4", cap(p2.sharedSema))
	}
	if cap(p2.prioritySema) != 0 {
		t.Errorf("prioritySema cap = %d, want 0", cap(p2.prioritySema))
	}

	// priorityReserved = 0 → no reserved slots.
	p3 := NewPool(4, 0)
	if cap(p3.sharedSema) != 4 {
		t.Errorf("sharedSema cap = %d, want 4", cap(p3.sharedSema))
	}
	if cap(p3.prioritySema) != 0 {
		t.Errorf("prioritySema cap = %d, want 0", cap(p3.prioritySema))
	}
}
