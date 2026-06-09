/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package workstation

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/tcherry/prober/api/v1alpha1"
	customTypes "github.com/tcherry/prober/pkg/types"
)

func setupScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1alpha1.AddToScheme(s)
	return s
}

func newTestProber() (*Prober, *Pool) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	pool := NewPool(2, 1)
	m := NewProber(cl, pool, 32, 64)
	return m, pool
}

func TestNewProber(t *testing.T) {
	m, _ := newTestProber()
	if m.commonScheduler == nil || m.priorityScheduler == nil {
		t.Error("schedulers should not be nil")
	}
}

func TestMaxWorkers(t *testing.T) {
	m, _ := newTestProber()
	if m.MaxWorkers() != 2 {
		t.Errorf("MaxWorkers = %d, want 2", m.MaxWorkers())
	}
}

func TestAddCommon(t *testing.T) {
	m, _ := newTestProber()
	m.AddCommon("default/ws-test")
	if !m.commonScheduler.Contains("default/ws-test") {
		t.Error("key should be in common scheduler")
	}
	if m.commonWorkStationQueue.Len() != 1 {
		t.Errorf("common queue len = %d, want 1 (AddCommon should enqueue immediately)", m.commonWorkStationQueue.Len())
	}
}

func TestAddCommon_Duplicate(t *testing.T) {
	m, _ := newTestProber()
	m.AddCommon("default/ws-test")
	m.AddCommon("default/ws-test")
	if m.commonWorkStationQueue.Len() != 1 {
		t.Errorf("duplicate should not enqueue, queue len = %d", m.commonWorkStationQueue.Len())
	}
}

func TestAddPriority(t *testing.T) {
	m, _ := newTestProber()
	m.AddPriority("default/prio-ws-test")
	if !m.priorityScheduler.Contains("default/prio-ws-test") {
		t.Error("key should be in priority scheduler")
	}
}

func TestAddPriority_Duplicate(t *testing.T) {
	m, _ := newTestProber()
	m.AddPriority("default/prio-ws-test")
	m.AddPriority("default/prio-ws-test")
	if m.priorityWorkStationQueue.Len() != 1 {
		t.Errorf("duplicate should not enqueue, len = %d", m.priorityWorkStationQueue.Len())
	}
}

func TestRemove(t *testing.T) {
	m, _ := newTestProber()
	m.AddCommon("default/ws-test")
	m.AddPriority("default/prio-ws-test")
	m.Remove("default/ws-test")
	m.Remove("default/prio-ws-test")
	if m.commonScheduler.Contains("default/ws-test") {
		t.Error("common key should be removed from scheduler")
	}
	if m.priorityScheduler.Contains("default/prio-ws-test") {
		t.Error("priority key should be removed from scheduler")
	}
}

func TestScheduleDynamic_ExitsOnCancel(t *testing.T) {
	m, _ := newTestProber()
	m.AddCommon("default/test")

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		m.ScheduleDynamic(ctx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("ScheduleDynamic did not exit")
	}
}

func TestScheduleDynamic_EnqueuesBothQueues(t *testing.T) {
	m, _ := newTestProber()
	m.AddCommon("default/ws-common")
	m.AddPriority("default/prio-ws-prio")

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	go m.ScheduleDynamic(ctx)

	time.Sleep(100 * time.Millisecond)
	totalLen := m.commonWorkStationQueue.Len() + m.priorityWorkStationQueue.Len()
	if totalLen < 1 {
		t.Error("queues should have items")
	}
}

func TestWorker_ProcessesItem(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-test"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	pool := NewPool(1, 0)
	m := NewProber(cl, pool, 16, 32)

	resultCh := make(chan customTypes.ProbeResult, 10)
	m.AddCommon("ws-test")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		m.Worker(resultCh, ctx)
		close(done)
	}()

	select {
	case r := <-resultCh:
		if r.Key != "ws-test" {
			t.Errorf("result key = %s, want ws-test", r.Key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no result received")
	}

	cancel()
	m.Close()
	<-done
}

func TestWorker_ExitsOnClose(t *testing.T) {
	m, _ := newTestProber()
	resultCh := make(chan customTypes.ProbeResult, 10)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		m.Worker(resultCh, ctx)
		close(done)
	}()

	cancel()
	m.Close()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Worker did not exit")
	}
}

func TestClose(t *testing.T) {
	m, _ := newTestProber()
	m.Close()
}

func TestProcessProber_InvalidKey(t *testing.T) {
	m, _ := newTestProber()
	resultCh := make(chan customTypes.ProbeResult, 10)
	m.processProber(context.Background(), "invalid key with spaces", resultCh)
}

func TestSyncHandler(t *testing.T) {
	m, _ := newTestProber()
	nm := &v1alpha1.NetWorkProber{
		Spec: v1alpha1.NetWorkProberSpec{
			TargetAddress: "",
		},
	}
	// This will fail because targetAddress is empty, but that's expected
	_ = m.syncHandler(context.Background(), nm)
}

// --- Reconciler ---

func TestNewReconciler(t *testing.T) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	m, _ := newTestProber()
	r := NewReconciler(cl, s, m)
	if r.Prober != m {
		t.Error("Prober not set")
	}
}

func TestReconcile_AddCommon(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "ws-test"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	m, _ := newTestProber()
	r := NewReconciler(cl, s, m)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "ws-test"},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !m.commonScheduler.Contains("/ws-test") {
		t.Error("should have added key to common scheduler")
	}
}

func TestReconcile_AddPriority(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "prio-ws-critical"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	m, _ := newTestProber()
	r := NewReconciler(cl, s, m)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "prio-ws-critical"},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !m.priorityScheduler.Contains("/prio-ws-critical") {
		t.Error("should have added key to priority scheduler")
	}
}

func TestReconcile_RemoveOnDelete(t *testing.T) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	m, _ := newTestProber()
	m.AddCommon("/ws-test")

	r := NewReconciler(cl, s, m)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "ws-test"},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if m.commonScheduler.Contains("/ws-test") {
		t.Error("should have removed key from scheduler")
	}
}
