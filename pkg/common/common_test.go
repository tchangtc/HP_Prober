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
package common

import (
	"context"
	"sync"
	"testing"
	"time"

	customTypes "github.com/tcherry/prober/pkg/types"
)

func TestSleepForBacklog_HighBacklog(t *testing.T) {
	d := SleepForBacklog(600, time.Second)
	if d != 3000*time.Millisecond {
		t.Errorf("sleep = %v, want 3s", d)
	}
}

func TestSleepForBacklog_MediumBacklog(t *testing.T) {
	d := SleepForBacklog(200, time.Second)
	if d != 2000*time.Millisecond {
		t.Errorf("sleep = %v, want 2s", d)
	}
}

func TestSleepForBacklog_LowBacklog(t *testing.T) {
	d := SleepForBacklog(50, time.Second)
	if d != 1500*time.Millisecond {
		t.Errorf("sleep = %v, want 1.5s", d)
	}
}

func TestSleepForBacklog_NoBacklog(t *testing.T) {
	base := time.Second
	d := SleepForBacklog(0, base)
	if d != base {
		t.Errorf("sleep = %v, want %v", d, base)
	}
}

func TestSleepForBacklog_ExactlyAtThreshold(t *testing.T) {
	// At exactly 512, should match the 512 rule (> 512 is false, so next rule).
	d := SleepForBacklog(512, time.Second)
	// 512 is NOT > 512, so falls through to next rule: 512 > 128 → 2s.
	if d != 2000*time.Millisecond {
		t.Errorf("sleep = %v, want 2s (512 is not > 512)", d)
	}
}

func TestShouldEnqueue_NeverExecuted(t *testing.T) {
	var lastExec sync.Map
	if !ShouldEnqueue(&lastExec, "key1", time.Second) {
		t.Error("should enqueue when key was never executed")
	}
}

func TestShouldEnqueue_RecentlyExecuted(t *testing.T) {
	var lastExec sync.Map
	lastExec.Store("key1", time.Now())
	if ShouldEnqueue(&lastExec, "key1", time.Minute) {
		t.Error("should not enqueue when recently executed and minWait not passed")
	}
}

func TestShouldEnqueue_MinWaitPassed(t *testing.T) {
	var lastExec sync.Map
	lastExec.Store("key1", time.Now().Add(-2*time.Minute))
	if !ShouldEnqueue(&lastExec, "key1", time.Minute) {
		t.Error("should enqueue when minWait has passed")
	}
}

func TestMinInt(t *testing.T) {
	tests := []struct {
		a, b, expected int
	}{
		{1, 2, 1},
		{5, 3, 3},
		{0, 0, 0},
		{-1, 1, -1},
		{100, 100, 100},
	}
	for _, tt := range tests {
		if got := MinInt(tt.a, tt.b); got != tt.expected {
			t.Errorf("MinInt(%d, %d) = %d, want %d", tt.a, tt.b, got, tt.expected)
		}
	}
}

func TestTryStartProcessing_Success(t *testing.T) {
	var inFlight, lastExec sync.Map
	ok := TryStartProcessing(&inFlight, &lastExec, "key1", time.Second)
	if !ok {
		t.Error("should return true when key is not in-flight and not recently executed")
	}

	// Verify in-flight was set.
	if _, loaded := inFlight.Load("key1"); !loaded {
		t.Error("in-flight should be set")
	}
}

func TestTryStartProcessing_AlreadyInFlight(t *testing.T) {
	var inFlight, lastExec sync.Map
	inFlight.Store("key1", struct{}{})

	ok := TryStartProcessing(&inFlight, &lastExec, "key1", time.Second)
	if ok {
		t.Error("should return false when key is already in-flight")
	}
}

func TestTryStartProcessing_RecentlyExecuted(t *testing.T) {
	var inFlight, lastExec sync.Map
	lastExec.Store("key1", time.Now())

	ok := TryStartProcessing(&inFlight, &lastExec, "key1", time.Minute)
	if ok {
		t.Error("should return false when recently executed")
	}

	// Verify in-flight was cleaned up.
	if _, loaded := inFlight.Load("key1"); loaded {
		t.Error("in-flight should be deleted when returning false")
	}
}

// fakePool implements SlotAcquire for testing.
type fakePool struct {
	sema chan struct{}
}

func newFakePool(capacity int) *fakePool {
	return &fakePool{sema: make(chan struct{}, capacity)}
}

func (p *fakePool) AcquireSlot(ctx context.Context) (func(), bool) {
	select {
	case p.sema <- struct{}{}:
		return func() { <-p.sema }, true
	case <-ctx.Done():
		return nil, false
	}
}

func TestRunTask_Success(t *testing.T) {
	pool := newFakePool(1)
	var lastExec, inFlight sync.Map
	resultCh := make(chan customTypes.ProbeResult, 1)

	processed := false
	process := func(ctx context.Context, key string, ch chan<- customTypes.ProbeResult) {
		processed = true
		ch <- customTypes.ProbeResult{Key: key, Success: true}
	}

	RunTask(context.Background(), "key1", pool, process, resultCh, &lastExec, &inFlight)

	if !processed {
		t.Error("process function should have been called")
	}

	select {
	case r := <-resultCh:
		if !r.Success {
			t.Error("result should be successful")
		}
		if r.Key != "key1" {
			t.Errorf("key = %s, want key1", r.Key)
		}
	default:
		t.Error("result should be available on resultCh")
	}

	// Verify lastExec was updated.
	if _, ok := lastExec.Load("key1"); !ok {
		t.Error("lastExec should be updated")
	}
	// Verify inFlight was cleaned up.
	if _, loaded := inFlight.Load("key1"); loaded {
		t.Error("inFlight should be deleted after completion")
	}
}

func TestRunTask_SlotUnavailable(t *testing.T) {
	pool := newFakePool(1) // 1 slot available
	var lastExec, inFlight sync.Map
	resultCh := make(chan customTypes.ProbeResult, 1)

	// Pre-acquire the only slot so the pool is full.
	release, _ := pool.AcquireSlot(context.Background())

	processed := false
	process := func(ctx context.Context, key string, ch chan<- customTypes.ProbeResult) {
		processed = true
	}

	// Mark as in-flight first so RunTask can clean it up.
	inFlight.Store("key1", struct{}{})

	// Use a short-timeout context so AcquireSlot fails quickly.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	RunTask(ctx, "key1", pool, process, resultCh, &lastExec, &inFlight)

	if processed {
		t.Error("process should not be called when slot is unavailable")
	}
	// Verify in-flight was cleaned up.
	if _, loaded := inFlight.Load("key1"); loaded {
		t.Error("inFlight should be deleted when slot is unavailable")
	}

	release()
}
