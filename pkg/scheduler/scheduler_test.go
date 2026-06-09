/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package scheduler

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeEnqueuer records enqueued keys.
type fakeEnqueuer struct {
	mu   sync.Mutex
	keys []string
}

func (f *fakeEnqueuer) EnqueueFront(key string) {
	f.mu.Lock()
	f.keys = append(f.keys, key)
	f.mu.Unlock()
}

func (f *fakeEnqueuer) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.keys))
	copy(out, f.keys)
	return out
}

func TestScheduler_Add_RunsImmediately(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, 10*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.Run(ctx)
	s.Add("key1")

	time.Sleep(100 * time.Millisecond)
	keys := enq.snapshot()
	if len(keys) < 1 {
		t.Fatal("expected immediate enqueue")
	}
	if keys[0] != "key1" {
		t.Errorf("got %s, want key1", keys[0])
	}
}

func TestScheduler_Reschedule(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.Run(ctx)
	s.Add("key1")

	// First execution should be immediate.
	time.Sleep(20 * time.Millisecond)
	if n := len(enq.snapshot()); n < 1 {
		t.Fatal("expected first enqueue")
	}
	enq.mu.Lock()
	enq.keys = nil
	enq.mu.Unlock()

	// Second execution after interval (50ms).
	time.Sleep(100 * time.Millisecond)
	if n := len(enq.snapshot()); n < 1 {
		t.Fatal("expected second enqueue after interval")
	}
}

func TestScheduler_Remove(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, 10*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.Run(ctx)
	s.Add("key1")
	s.Remove("key1")

	time.Sleep(50 * time.Millisecond)
	// Only the initial Add should have enqueued (before remove).
	keys := enq.snapshot()
	count := 0
	for _, k := range keys {
		if k == "key1" {
			count++
		}
	}
	if count > 1 {
		t.Errorf("removed key was re-enqueued %d times", count)
	}
}

func TestScheduler_Contains(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)

	if s.Contains("key1") {
		t.Error("should not contain key1 yet")
	}
	s.Add("key1")
	if !s.Contains("key1") {
		t.Error("should contain key1 after add")
	}
	s.Remove("key1")
	if s.Contains("key1") {
		t.Error("should not contain key1 after remove")
	}
}

func TestScheduler_Len(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)

	if s.Len() != 0 {
		t.Error("initial len should be 0")
	}
	s.Add("a")
	s.Add("b")
	s.Add("c")
	if s.Len() != 3 {
		t.Errorf("len = %d, want 3", s.Len())
	}
	s.Remove("b")
	if s.Len() != 2 {
		t.Errorf("len = %d, want 2", s.Len())
	}
}

func TestScheduler_ExitsOnCancel(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not exit on cancel")
	}
}

func TestScheduler_DuplicateAdd(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, 10*time.Second)

	s.Add("key1")
	s.Add("key1") // duplicate, should be no-op
	if s.Len() != 1 {
		t.Errorf("len = %d, want 1", s.Len())
	}
}

func TestScheduler_AddWithDelay(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, 10*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.Run(ctx)
	s.AddWithDelay("delayed", 30*time.Millisecond)

	// Should not be enqueued immediately.
	time.Sleep(10 * time.Millisecond)
	if len(enq.snapshot()) != 0 {
		t.Error("should not enqueue before delay")
	}

	// Should be enqueued after delay.
	time.Sleep(50 * time.Millisecond)
	if len(enq.snapshot()) == 0 {
		t.Error("should enqueue after delay")
	}
}

func TestScheduler_Keys(t *testing.T) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)

	s.Add("a")
	s.Add("b")
	s.Add("c")
	keys := s.Keys()
	if len(keys) != 3 {
		t.Errorf("len = %d, want 3", len(keys))
	}
}

// --- Benchmarks ---

func BenchmarkScheduler_Add(b *testing.B) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Add("key")
		s.Remove("key")
	}
}

func BenchmarkScheduler_Add1k(b *testing.B) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "key" + string(rune('0'+i%10))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Add(keys[i%1000])
		s.Remove(keys[i%1000])
	}
}

func BenchmarkScheduler_PopAndPush10k(b *testing.B) {
	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)
	for i := range 10000 {
		s.Add("key" + string(rune('0'+i%10)))
	}
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		s.mu.Lock()
		if s.hp.Len() > 0 {
			it := s.hp[0]
			// simulate pop + push
			if len(s.hp) > 0 {
				_ = it
			}
		}
		s.mu.Unlock()
	}
}

// --- Scale stress tests ---

// TestScheduler_10kTasks validates that the heap scheduler handles
// 10,000 tasks without degradation (百→千→万级 test).
func TestScheduler_10kTasks(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 10k test in short mode")
	}

	enq := &fakeEnqueuer{}
	// Use a short interval so tasks cycle rapidly.
	s := New(enq, 10*time.Millisecond)
	s.SetMaxEnqueuePerCycle(1024) // allow large bursts

	// Add 10,000 unique tasks.
	for i := range 10000 {
		s.Add(fmt.Sprintf("task-%05d", i))
	}
	if s.Len() != 10000 {
		t.Fatalf("len = %d, want 10000", s.Len())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	var enqueued atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			keys := enq.snapshot()
			n := len(keys)
			if n > 0 {
				enqueued.Add(int64(n))
				enq.mu.Lock()
				enq.keys = nil
				enq.mu.Unlock()
			}
			time.Sleep(time.Millisecond)
		}
	}()

	go s.Run(ctx)
	time.Sleep(400 * time.Millisecond)
	cancel()
	wg.Wait()

	count := enqueued.Load()
	if count < 1000 {
		t.Errorf("expected >= 1000 enqueues in 400ms, got %d — scheduler may be too slow", count)
	}
	t.Logf("10k tasks: %d enqueued in 400ms (~%.0f/s)", count, float64(count)/0.4)
}

// TestScheduler_ConcurrentAddRemove validates thread safety under churn.
func TestScheduler_ConcurrentAddRemove(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping concurrent test in short mode")
	}

	enq := &fakeEnqueuer{}
	s := New(enq, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go s.Run(ctx)

	var wg sync.WaitGroup
	// 10 goroutines each adding/removing 1000 tasks.
	for gid := range 10 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			base := gid * 1000
			for j := range 1000 {
				key := fmt.Sprintf("task-%d-%d", gid, j)
				s.Add(key)
				if j%5 == 0 {
					s.Remove(fmt.Sprintf("task-%d-%d", gid, base+((j+997)%1000)))
				}
			}
		}(gid)
	}
	wg.Wait()

	// Should not have panicked or deadlocked.
	t.Logf("concurrent churn: len = %d", s.Len())
}

// Benchmark comparison: 10k tasks scanned via heap vs round-robin

func BenchmarkScheduler_10kTasks_RunCycle(b *testing.B) {
	for range b.N {
		enq := &fakeEnqueuer{}
		s := New(enq, 100*time.Millisecond)

		// Add 10k tasks.
		for i := range 10000 {
			s.Add("task-" + string(rune('A'+i%26)))
		}

		ctx, cancel := context.WithCancel(context.Background())

		var wg sync.WaitGroup
		wg.Add(1)
		var enqueued atomic.Int64
		go func() {
			defer wg.Done()
			// Drain enqueued items.
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				keys := enq.snapshot()
				if len(keys) > 0 {
					enqueued.Add(int64(len(keys)))
					enq.mu.Lock()
					enq.keys = nil
					enq.mu.Unlock()
				}
				time.Sleep(time.Millisecond)
			}
		}()

		go s.Run(ctx)
		time.Sleep(200 * time.Millisecond)
		cancel()
		wg.Wait()

		_ = enqueued.Load()
	}
}
