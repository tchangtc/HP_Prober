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
package queue

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestEnqueueFront_Dequeue(t *testing.T) {
	q := NewRingHPQueue[string](4)
	q.EnqueueFront("a")
	q.EnqueueFront("b")
	q.EnqueueFront("c")

	// Order should be c, b, a (LIFO due to EnqueueFront).
	for _, expected := range []string{"c", "b", "a"} {
		got, ok := q.Dequeue()
		if !ok {
			t.Fatalf("expected item %q but queue was empty", expected)
		}
		if got != expected {
			t.Errorf("got %q, want %q", got, expected)
		}
	}

	// Queue should now be empty.
	_, ok := q.Dequeue()
	if ok {
		t.Error("queue should be empty after draining")
	}
}

func TestTryDequeue_Empty(t *testing.T) {
	q := NewRingHPQueue[string](4)
	_, ok := q.TryDequeue()
	if ok {
		t.Error("TryDequeue on empty queue should return false")
	}
}

func TestTryDequeue_WithData(t *testing.T) {
	q := NewRingHPQueue[string](4)
	q.EnqueueFront("hello")

	got, ok := q.TryDequeue()
	if !ok {
		t.Fatal("TryDequeue should return true when data exists")
	}
	if got != "hello" {
		t.Errorf("got %q, want hello", got)
	}
}

func TestEnqueueFront_Overflow_DropsOldest(t *testing.T) {
	q := NewRingHPQueue[string](3)
	q.EnqueueFront("a") // queue: [a]
	q.EnqueueFront("b") // queue: [b, a]
	q.EnqueueFront("c") // queue: [c, b, a]
	q.EnqueueFront("d") // queue: [d, c, b] — 'a' is dropped

	if q.Len() != 3 {
		t.Errorf("len = %d, want 3", q.Len())
	}

	// Should get d, c, b (a was dropped as oldest).
	for _, expected := range []string{"d", "c", "b"} {
		got, ok := q.Dequeue()
		if !ok {
			t.Fatalf("expected %q but queue was empty", expected)
		}
		if got != expected {
			t.Errorf("got %q, want %q", got, expected)
		}
	}
}

func TestLen(t *testing.T) {
	q := NewRingHPQueue[int](10)
	if q.Len() != 0 {
		t.Errorf("len = %d, want 0", q.Len())
	}

	q.EnqueueFront(1)
	q.EnqueueFront(2)
	q.EnqueueFront(3)
	if q.Len() != 3 {
		t.Errorf("len = %d, want 3", q.Len())
	}

	q.Dequeue()
	if q.Len() != 2 {
		t.Errorf("len = %d, want 2", q.Len())
	}
}

func TestDequeueBlocking_WithExistingData(t *testing.T) {
	q := NewRingHPQueue[string](4)
	q.EnqueueFront("fast")

	ctx := context.Background()
	got, err := q.DequeueBlocking(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "fast" {
		t.Errorf("got %q, want fast", got)
	}
}

func TestDequeueBlocking_WaitsForData(t *testing.T) {
	q := NewRingHPQueue[string](4)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Enqueue after a short delay.
	go func() {
		time.Sleep(100 * time.Millisecond)
		q.EnqueueFront("delayed")
	}()

	got, err := q.DequeueBlocking(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "delayed" {
		t.Errorf("got %q, want delayed", got)
	}
}

func TestDequeueBlocking_ContextCancelled(t *testing.T) {
	q := NewRingHPQueue[string](4)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := q.DequeueBlocking(ctx)
	if err == nil {
		t.Fatal("expected error when context is cancelled")
	}
}

func TestClose_UnblocksDequeueBlocking(t *testing.T) {
	q := NewRingHPQueue[string](4)
	ctx := context.Background()

	// Close after a short delay.
	go func() {
		time.Sleep(100 * time.Millisecond)
		q.Close()
	}()

	_, err := q.DequeueBlocking(ctx)
	if err != ErrQueueClosed {
		t.Errorf("expected ErrQueueClosed, got %v", err)
	}
}

func TestClose_DrainsRemainingItems(t *testing.T) {
	q := NewRingHPQueue[string](4)
	q.EnqueueFront("remaining")
	q.Close()

	// Should still be able to dequeue existing items after close.
	got, ok := q.Dequeue()
	if !ok {
		t.Fatal("should still dequeue remaining items after close")
	}
	if got != "remaining" {
		t.Errorf("got %q, want remaining", got)
	}

	// Now the queue is empty and closed.
	_, ok = q.Dequeue()
	if ok {
		t.Error("should return false on empty closed queue")
	}
}

func TestConcurrent_EnqueueDequeue(t *testing.T) {
	q := NewRingHPQueue[int](16)
	const numItems = 100
	var wg sync.WaitGroup

	// Producer.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numItems; i++ {
			q.EnqueueFront(i)
		}
	}()

	// Consumer.
	received := make(chan int, numItems)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for len(received) < numItems {
			got, err := q.DequeueBlocking(ctx)
			if err != nil {
				return
			}
			received <- got
		}
	}()

	wg.Wait()
	close(received)

	count := 0
	for range received {
		count++
	}
	// We may not receive all items due to ring buffer overflow, but we should
	// receive at least some items without any panics or deadlocks.
	if count == 0 {
		t.Error("should have received at least some items")
	}
}

func TestNewRingHPQueue_MinCapacity(t *testing.T) {
	q := NewRingHPQueue[string](0)
	if q.cap < 1 {
		t.Errorf("capacity should be at least 1, got %d", q.cap)
	}
}

func TestNewRingHPQueue_NegativeCapacity(t *testing.T) {
	q := NewRingHPQueue[string](-5)
	if q.cap < 1 {
		t.Errorf("capacity should be at least 1, got %d", q.cap)
	}
}

func TestDequeueBlocking_WakesOnEnqueue(t *testing.T) {
	q := NewRingHPQueue[string](4)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	done := make(chan string, 1)
	go func() {
		got, err := q.DequeueBlocking(ctx)
		if err != nil {
			done <- ""
			return
		}
		done <- got
	}()

	// Give the goroutine time to block.
	time.Sleep(50 * time.Millisecond)
	q.EnqueueFront("wakeup")

	select {
	case got := <-done:
		if got != "wakeup" {
			t.Errorf("got %q, want wakeup", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("DequeueBlocking did not wake up after EnqueueFront")
	}
}

func TestEnqueueFront_SignalDoesNotBlock(t *testing.T) {
	// The notify channel has buffer=2. EnqueueFront should never block
	// even when nobody is reading from notify.
	q := NewRingHPQueue[string](4)
	for i := 0; i < 10; i++ {
		q.EnqueueFront("item")
	}
	// If we reach here without deadlock, the test passes.
	if q.Len() == 0 {
		t.Error("queue should have items")
	}
}
