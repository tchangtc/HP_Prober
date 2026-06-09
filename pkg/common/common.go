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
	"github.com/tcherry/prober/api/v1alpha1"
	customTypes "github.com/tcherry/prober/pkg/types"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sync"
	"time"
)

// MaxBatch is the default maximum number of keys scanned per ScheduleDynamic cycle.
const MaxBatch = 64

// BacklogRule defines an adaptive sleep threshold: when the queue backlog exceeds
// Threshold, ScheduleDynamic sleeps for Sleep instead of the base interval.
type BacklogRule struct {
	Threshold int
	Sleep     time.Duration
}

// DefaultBacklogRules provides adaptive backoff: larger backlog → longer sleep,
// giving workers time to drain the queue before more items are enqueued.
var DefaultBacklogRules = []BacklogRule{
	{512, 3000 * time.Millisecond},
	{128, 2000 * time.Millisecond},
	{32, 1500 * time.Millisecond},
}

// SleepForBacklog returns the sleep duration for a given queue backlog.
func SleepForBacklog(backlog int, base time.Duration) time.Duration {
	for _, r := range DefaultBacklogRules {
		if backlog > r.Threshold {
			return r.Sleep
		}
	}
	return base
}

// ShouldEnqueue returns true if key has never been executed or its last execution
// was more than minWait ago.
func ShouldEnqueue(lastExec *sync.Map, key string, minWait time.Duration) bool {
	v, ok := lastExec.Load(key)
	if !ok {
		return true
	}
	t, ok := v.(time.Time)
	if !ok {
		return true
	}
	return time.Since(t) > minWait
}

// MinInt returns the smaller of a and b.
func MinInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// SlotAcquire abstracts pool slot acquisition for RunTask.
type SlotAcquire interface {
	AcquireSlot(ctx context.Context) (release func(), ok bool)
}

// PrioritySlotAcquire is an optional interface for pools that support
// priority slot acquisition. Pools implementing this interface provide
// reserved slots that are never blocked by common tasks.
type PrioritySlotAcquire interface {
	SlotAcquire
	AcquirePrioritySlot(ctx context.Context) (release func(), ok bool)
}

// TryStartProcessing atomically checks whether a key is already in-flight or was
// recently executed (within minWait). If clear, it marks it in-flight and returns true.
func TryStartProcessing(inFlight, lastExec *sync.Map, key string, minWait time.Duration) bool {
	if _, loaded := inFlight.LoadOrStore(key, struct{}{}); loaded {
		return false
	}
	if v, ok := lastExec.Load(key); ok && time.Since(v.(time.Time)) < minWait {
		inFlight.Delete(key)
		return false
	}
	return true
}

// RunTask acquires a pool slot, executes process, and updates lastExec/inFlight.
func RunTask(ctx context.Context, key string, pool SlotAcquire,
	process func(context.Context, string, chan<- customTypes.ProbeResult),
	resultCh chan<- customTypes.ProbeResult, lastExec, inFlight *sync.Map) {

	release, ok := pool.AcquireSlot(ctx)
	if !ok {
		inFlight.Delete(key)
		return
	}
	defer release()

	process(ctx, key, resultCh)
	lastExec.Store(key, time.Now())
	inFlight.Delete(key)
}

// RunTaskPriority acquires a priority slot (with fallback to shared),
// executes process, and updates lastExec/inFlight.
// If pool implements PrioritySlotAcquire, AcquirePrioritySlot is used;
// otherwise falls back to RunTask (shared slot).
func RunTaskPriority(ctx context.Context, key string, pool SlotAcquire,
	process func(context.Context, string, chan<- customTypes.ProbeResult),
	resultCh chan<- customTypes.ProbeResult, lastExec, inFlight *sync.Map) {

	var release func()
	var ok bool

	if ps, hasPriority := pool.(PrioritySlotAcquire); hasPriority {
		release, ok = ps.AcquirePrioritySlot(ctx)
	} else {
		release, ok = pool.AcquireSlot(ctx)
	}

	if !ok {
		inFlight.Delete(key)
		return
	}
	defer release()

	process(ctx, key, resultCh)
	lastExec.Store(key, time.Now())
	inFlight.Delete(key)
}

// UpdateProberWithRetry performs a read-modify-write on a NetWorkProber CR
// with conflict retry. On success the result is sent to resultCh. If the CR
// was deleted (NotFound) or syncHandler returns false, cleanup is called to
// unregister the target from the prober.
func UpdateProberWithRetry(ctx context.Context, client client.Client, namespaceName types.NamespacedName,
	syncHandler func(ctx context.Context, prober *v1alpha1.NetWorkProber) bool, cleanup func(),
	resultCh chan<- customTypes.ProbeResult, key string) error {

	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		m := &v1alpha1.NetWorkProber{}
		if err := client.Get(ctx, namespaceName, m); err != nil {
			if errors.IsNotFound(err) {
				if cleanup != nil {
					cleanup()
				}
				return nil
			}
			return err
		}

		success := syncHandler(ctx, m)
		if !success && cleanup != nil {
			cleanup()
		}

		if err := client.Update(ctx, m); err != nil {
			return err
		}

		resultCh <- customTypes.ProbeResult{Key: key, Success: success}
		return nil
	})

}
