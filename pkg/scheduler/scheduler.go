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
package scheduler

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

// Enqueuer is the interface the scheduler calls when a task is due.
type Enqueuer interface {
	EnqueueFront(key string)
}

// QueueAdapter adapts a RingHPQueue to the Enqueuer interface.
// Prevents import cycles between scheduler and queue packages.
type QueueAdapter struct {
	EnqueueFunc func(key string)
}

func (a QueueAdapter) EnqueueFront(key string) { a.EnqueueFunc(key) }

// item is a heap element: (nextExecTime, key).
type item struct {
	key      string
	nextExec time.Time
	index    int
}

type itemHeap []*item

func (h itemHeap) Len() int           { return len(h) }
func (h itemHeap) Less(i, j int) bool { return h[i].nextExec.Before(h[j].nextExec) }
func (h itemHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *itemHeap) Push(x any) {
	n := len(*h)
	it := x.(*item)
	it.index = n
	*h = append(*h, it)
}

func (h *itemHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	it.index = -1
	*h = old[0 : n-1]
	return it
}

// DefaultMaxEnqueuePerCycle caps how many tasks the scheduler drains per Run cycle.
// This prevents overwhelming the work queue on cold start when all tasks are due.
const DefaultMaxEnqueuePerCycle = 512

// Scheduler manages periodic task scheduling with a min-heap priority queue.
//
// Complexity: O(log N) per Add/Remove/Next cycle, vs the O(N) round-robin
// scan it replaces. This scales to 100k+ tasks without degradation.
//
// Architecture:
//
//	Scheduler.Run → collects due items → Enqueuer.EnqueueFront → RingHPQueue → Worker
//
// Burst control: maxEnqueuePerCycle caps the number of tasks drained per cycle,
// preventing queue overflow when all tasks fire simultaneously (e.g., cold start).
type Scheduler struct {
	mu                 sync.Mutex
	hp                 itemHeap
	keys               map[string]*item
	interval           time.Duration
	maxEnqueuePerCycle int
	notify             chan struct{} // wakes Run goroutine on Add
	enqueuer           Enqueuer
}

// New creates a Scheduler that enqueues ready tasks to enq.
// interval is the base re-schedule interval after each execution.
func New(enq Enqueuer, interval time.Duration) *Scheduler {
	return &Scheduler{
		keys:               make(map[string]*item),
		interval:           interval,
		maxEnqueuePerCycle: DefaultMaxEnqueuePerCycle,
		notify:             make(chan struct{}, 1),
		enqueuer:           enq,
	}
}

// SetMaxEnqueuePerCycle configures the per-cycle enqueue cap.
// Set to 0 for unlimited (not recommended for large task sets).
func (s *Scheduler) SetMaxEnqueuePerCycle(n int) {
	s.mu.Lock()
	s.maxEnqueuePerCycle = n
	s.mu.Unlock()
}

// Interval returns the configured re-schedule interval.
func (s *Scheduler) Interval() time.Duration { return s.interval }

// Len returns the number of tracked tasks.
func (s *Scheduler) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys)
}

// Contains checks whether key is already tracked.
func (s *Scheduler) Contains(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.keys[key]
	return ok
}

// Add inserts a task for immediate execution.
// No-op if the key already exists.
func (s *Scheduler) Add(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addLocked(key, time.Now())
}

// AddWithDelay inserts a task scheduled after delay.
func (s *Scheduler) AddWithDelay(key string, delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addLocked(key, time.Now().Add(delay))
}

func (s *Scheduler) addLocked(key string, next time.Time) {
	if _, exists := s.keys[key]; exists {
		return
	}
	it := &item{key: key, nextExec: next}
	heap.Push(&s.hp, it)
	s.keys[key] = it
	s.signal()
}

// Remove deletes a task from the scheduler.
// No-op if the key doesn't exist.
func (s *Scheduler) Remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if it, exists := s.keys[key]; exists {
		heap.Remove(&s.hp, it.index)
		delete(s.keys, key)
	}
}

// Reschedule re-inserts a task for next execution at now + interval.
// If the key doesn't exist, it is added with now + interval.
func (s *Scheduler) Reschedule(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if it, exists := s.keys[key]; exists {
		it.nextExec = time.Now().Add(s.interval)
		heap.Fix(&s.hp, it.index)
	} else {
		s.addLocked(key, time.Now().Add(s.interval))
	}
	s.signal()
}

// signal wakes the Run loop without blocking.
func (s *Scheduler) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// Run starts the scheduling loop. It blocks until ctx is cancelled.
//
// Algorithm:
//  1. Under lock: collect up to maxEnqueuePerCycle due tasks (pop + re-insert)
//  2. Release lock, enqueue collected keys to the work queue
//  3. Sleep until the next task is due, or wake on Add/ctx cancel
//
// Lock is held only for heap operations, not during EnqueueFront calls,
// preventing deadlocks and minimising contention.
func (s *Scheduler) Run(ctx context.Context) {
	for {
		// Collect due items under lock.
		var due []string
		cap := s.maxEnqueuePerCycle

		s.mu.Lock()
		now := time.Now()

		for s.hp.Len() > 0 && len(due) < cap {
			it := s.hp[0]
			if it.nextExec.After(now) {
				break
			}
			heap.Pop(&s.hp)
			due = append(due, it.key)
			it.nextExec = now.Add(s.interval)
			heap.Push(&s.hp, it)
		}

		// Calculate sleep duration.
		var wait time.Duration
		if s.hp.Len() > 0 {
			wait = s.hp[0].nextExec.Sub(time.Now())
			if wait < 0 {
				wait = 0
			}
			if wait > s.interval {
				wait = s.interval // cap to avoid oversleep
			}
		} else {
			wait = time.Second
		}
		s.mu.Unlock()

		// Enqueue outside lock.
		for _, key := range due {
			s.enqueuer.EnqueueFront(key)
		}

		select {
		case <-ctx.Done():
			return
		case <-s.notify:
			// New task added, re-check immediately.
		case <-time.After(wait):
			// Earliest task is due.
		}
	}
}

// Keys returns a snapshot of all tracked keys.
func (s *Scheduler) Keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.keys))
	for k := range s.keys {
		out = append(out, k)
	}
	return out
}
