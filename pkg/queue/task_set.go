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

import "sync"

// TaskSet is a thread-safe set for tracking unique task keys.
// It caches the key slice to avoid allocation on every Keys() call.
type TaskSet struct {
	mu    sync.RWMutex
	data  map[string]struct{}
	keys  []string
	dirty bool
}

func NewTaskSet() *TaskSet {
	return &TaskSet{data: make(map[string]struct{})}
}

func (s *TaskSet) Add(key string) {
	s.mu.Lock()
	s.data[key] = struct{}{}
	s.dirty = true
	s.mu.Unlock()
}

func (s *TaskSet) Remove(key string) {
	s.mu.Lock()
	delete(s.data, key)
	s.dirty = true
	s.mu.Unlock()
}

func (s *TaskSet) Contains(key string) bool {
	s.mu.RLock()
	_, ok := s.data[key]
	s.mu.RUnlock()
	return ok
}

func (s *TaskSet) Len() int {
	s.mu.RLock()
	n := len(s.data)
	s.mu.RUnlock()
	return n
}

func (s *TaskSet) rebuildLocked() {
	s.keys = make([]string, 0, len(s.data))
	for k := range s.data {
		s.keys = append(s.keys, k)
	}
	s.dirty = false
}

// Keys returns a snapshot of all keys. The returned slice is a copy,
// safe to iterate without holding the lock.
func (s *TaskSet) Keys() []string {
	s.mu.RLock()
	if !s.dirty {
		out := make([]string, len(s.keys))
		copy(out, s.keys)
		s.mu.RUnlock()
		return out
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.dirty {
		s.rebuildLocked()
	}
	out := make([]string, len(s.keys))
	copy(out, s.keys)
	s.mu.Unlock()
	return out
}

// Items returns a fresh copy of all keys. Alias for Keys.
func (s *TaskSet) Items() []string { return s.Keys() }
