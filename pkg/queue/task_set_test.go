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

import "testing"

func TestTaskSetAddContains(t *testing.T) {
	s := NewTaskSet()

	if s.Contains("a") {
		t.Error("expected empty set to not contain 'a'")
	}

	s.Add("a")
	if !s.Contains("a") {
		t.Error("expected set to contain 'a' after Add")
	}
}

func TestTaskSetRemove(t *testing.T) {
	s := NewTaskSet()
	s.Add("a")
	s.Add("b")

	if s.Len() != 2 {
		t.Errorf("expected len 2, got %d", s.Len())
	}

	s.Remove("a")
	if s.Contains("a") {
		t.Error("expected set to not contain 'a' after Remove")
	}
	if s.Len() != 1 {
		t.Errorf("expected len 1, got %d", s.Len())
	}
}

func TestTaskSetLen(t *testing.T) {
	s := NewTaskSet()
	if s.Len() != 0 {
		t.Errorf("expected len 0, got %d", s.Len())
	}
	s.Add("x")
	s.Add("y")
	s.Add("z")
	if s.Len() != 3 {
		t.Errorf("expected len 3, got %d", s.Len())
	}
}

func TestTaskSetItems(t *testing.T) {
	s := NewTaskSet()
	s.Add("a")
	s.Add("b")

	items := s.Items()
	if len(items) != 2 {
		t.Errorf("expected 2 items, got %d", len(items))
	}

	seen := map[string]bool{}
	for _, item := range items {
		seen[item] = true
	}
	if !seen["a"] || !seen["b"] {
		t.Error("Items missing expected elements")
	}
}

func TestTaskSetDuplicateAdd(t *testing.T) {
	s := NewTaskSet()
	s.Add("a")
	s.Add("a")
	if s.Len() != 1 {
		t.Errorf("expected len 1 after duplicate Add, got %d", s.Len())
	}
}
