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
	"errors"
	"sync"
)

var ErrQueueClosed = errors.New("queue closed")

// RingHPQueue is a generic ring-buffer queue. EnqueueFront inserts at the head;
// Dequeue / DequeueBlocking remove from the head. When full, the oldest item
// at the tail is silently dropped.
type RingHPQueue[T any] struct {
	mu     sync.Mutex
	notify chan struct{}
	closed bool

	buf  []T
	head int
	tail int
	size int
	cap  int
}

func NewRingHPQueue[T any](capacity int) *RingHPQueue[T] {
	if capacity < 1 {
		capacity = 1
	}
	return &RingHPQueue[T]{
		buf:    make([]T, capacity+1),
		cap:    capacity,
		notify: make(chan struct{}, 2),
	}
}

func (q *RingHPQueue[T]) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *RingHPQueue[T]) EnqueueFront(item T) {
	q.mu.Lock()
	// When the ring is full, drop the oldest item (at tail-1) to make room.
	// This is intentional: the queue is a moving window of pending work;
	// old entries that haven't been processed will be re-enqueued by
	// ScheduleDynamic on the next scan cycle.
	if q.size >= q.cap {
		q.tail = (q.tail - 1 + len(q.buf)) % len(q.buf)
		var zero T
		q.buf[q.tail] = zero
		q.size--
	}
	q.head = (q.head - 1 + len(q.buf)) % len(q.buf)
	q.buf[q.head] = item
	q.size++
	q.mu.Unlock()
	q.signal()
}

func (q *RingHPQueue[T]) Dequeue() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.size == 0 {
		var zero T
		return zero, false
	}

	item := q.buf[q.head]
	var zero T
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.size--
	return item, true
}

func (q *RingHPQueue[T]) TryDequeue() (T, bool) {
	return q.Dequeue()
}

func (q *RingHPQueue[T]) DequeueBlocking(ctx context.Context) (T, error) {
	for {
		q.mu.Lock()
		if q.size > 0 {
			break
		}
		if q.closed {
			q.mu.Unlock()
			var zero T
			return zero, ErrQueueClosed
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-q.notify:
		}
	}

	item := q.buf[q.head]
	var zero T
	q.buf[q.head] = zero
	q.head = (q.head + 1) % len(q.buf)
	q.size--

	if q.size > 0 {
		q.signal()
	}
	q.mu.Unlock()

	return item, nil
}

func (q *RingHPQueue[T]) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.signal()
}

func (q *RingHPQueue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size
}
