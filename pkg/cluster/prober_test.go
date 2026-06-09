/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package cluster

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
	pool := NewPool(2)
	m := NewProber(cl, pool, 64)
	return m, pool
}

func TestNewProber(t *testing.T) {
	m, _ := newTestProber()
	if m.scheduler == nil {
		t.Error("clusterSet should not be nil")
	}
	if m.clusterQueue == nil {
		t.Error("clusterQueue should not be nil")
	}
}

func TestMaxWorkers(t *testing.T) {
	m, _ := newTestProber()
	if m.MaxWorkers() != 2 {
		t.Errorf("MaxWorkers = %d, want 2", m.MaxWorkers())
	}
}

func TestAdd(t *testing.T) {
	m, _ := newTestProber()
	m.Add("default/cluster-test")
	if !m.scheduler.Contains("default/cluster-test") {
		t.Error("key should be in set")
	}
	if m.clusterQueue.Len() != 1 {
		t.Errorf("queue len = %d, want 1", m.clusterQueue.Len())
	}
}

func TestAdd_Duplicate(t *testing.T) {
	m, _ := newTestProber()
	m.Add("default/cluster-test")
	m.Add("default/cluster-test") // duplicate
	if m.clusterQueue.Len() != 1 {
		t.Errorf("duplicate add should not enqueue, queue len = %d", m.clusterQueue.Len())
	}
}

func TestRemove(t *testing.T) {
	m, _ := newTestProber()
	m.Add("default/cluster-test")
	m.Remove("default/cluster-test")
	if m.scheduler.Contains("default/cluster-test") {
		t.Error("key should be removed from set")
	}
}

func TestScheduleDynamic_ExitsOnCancel(t *testing.T) {
	m, _ := newTestProber()
	m.Add("default/test")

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

func TestScheduleDynamic_EnqueuesKeys(t *testing.T) {
	m, _ := newTestProber()
	m.Add("default/test1")
	m.Add("default/test2")

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	go m.ScheduleDynamic(ctx)

	// Wait for keys to be enqueued.
	time.Sleep(100 * time.Millisecond)
	if m.clusterQueue.Len() < 1 {
		t.Error("queue should have items after ScheduleDynamic")
	}
}

func TestWorker_ProcessesItem(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-test"},
		// No kubeconfig specified, so probe will fail - that's expected
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	pool := NewPool(1)
	m := NewProber(cl, pool, 64)

	resultCh := make(chan customTypes.ProbeResult, 10)

	// Add a key and enqueue it.
	m.Add("cluster-test")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		m.Worker(resultCh, ctx)
		close(done)
	}()

	select {
	case r := <-resultCh:
		if r.Key != "cluster-test" {
			t.Errorf("result key = %s, want cluster-test", r.Key)
		}
		// Probe will fail because kubeconfig is empty, so Success should be false
		if r.Success {
			t.Error("expected probe to fail due to missing kubeconfig")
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
	// Should not panic.
}

func TestProcessProber_InvalidKey(t *testing.T) {
	m, _ := newTestProber()
	resultCh := make(chan customTypes.ProbeResult, 10)

	// Invalid key format — SplitMetaNamespaceKey should handle it.
	m.processProber(context.Background(), "invalid key with spaces", resultCh)
	// Should not panic; key should be removed.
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

func TestReconcile_AddProber(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-test"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	m, _ := newTestProber()
	r := NewReconciler(cl, s, m)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "cluster-test"},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !m.scheduler.Contains("/cluster-test") {
		t.Error("should have added key to prober")
	}
}

func TestReconcile_RemoveOnDelete(t *testing.T) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	m, _ := newTestProber()
	m.Add("/cluster-test")

	r := NewReconciler(cl, s, m)
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "cluster-test"},
	})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if m.scheduler.Contains("/cluster-test") {
		t.Error("should have removed key from prober")
	}
}

func TestSyncHandler(t *testing.T) {
	m, _ := newTestProber()
	nm := &v1alpha1.NetWorkProber{
		Spec: v1alpha1.NetWorkProberSpec{
			Kubeconfig: "/nonexistent/kubeconfig",
		},
	}
	// This will fail because kubeconfig doesn't exist, but that's expected
	_ = m.syncHandler(context.Background(), nm)
}
