/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package prober

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/tcherry/prober/api/v1alpha1"
)

func TestProberReconciler_Reconcile(t *testing.T) {
	// Initialize handlerMap with a mock handler.
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1alpha1.AddToScheme(s)

	GlobalProber = nil
	handlerMap = nil
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	InitHandler(cl, s, DefaultConfig())

	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-test-prober"},
	}
	cl = fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()
	// Re-init with the new client.
	GlobalProber = nil
	handlerMap = nil
	InitHandler(cl, s, DefaultConfig())

	r := &ProberReconciler{Client: cl, Scheme: s}
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "cluster-test-prober"},
	})
	if err != nil {
		t.Errorf("Reconcile: %v", err)
	}
}

func TestProberReconciler_UnsupportedType(t *testing.T) {
	s := runtime.NewScheme()
	_ = corev1.AddToScheme(s)
	_ = v1alpha1.AddToScheme(s)

	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "unknown-type-prober"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()

	// Initialize with empty handlerMap.
	GlobalProber = nil
	handlerMap = nil
	InitHandler(cl, s, DefaultConfig())

	r := &ProberReconciler{Client: cl, Scheme: s}
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "unknown-type-prober"},
	})
	if err == nil {
		t.Error("expected error for unsupported type")
	}
}

func TestGetHandler_Registered(t *testing.T) {
	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	GlobalProber = nil
	handlerMap = nil
	InitHandler(cl, s, DefaultConfig())

	h, err := getHandler("cluster-my-api")
	if err != nil {
		t.Errorf("getHandler: %v", err)
	}
	if h == nil {
		t.Error("handler should not be nil")
	}
}

func TestGetHandler_Workstation(t *testing.T) {
	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	GlobalProber = nil
	handlerMap = nil
	InitHandler(cl, s, DefaultConfig())

	h, err := getHandler("ws-my-workstation")
	if err != nil {
		t.Errorf("getHandler: %v", err)
	}
	if h == nil {
		t.Error("handler should not be nil")
	}
}

func TestInitClusters_BadKubeconfig(t *testing.T) {
	ms := NewProbeServer("cluster", ":0", []ClusterRef{
		{Name: "bad-cluster", KubeconfigPath: "/nonexistent/kubeconfig"},
	})
	ms.InitClusters() // should log error and continue, not panic
}

func TestProbeCluster_ConnectionRefused(t *testing.T) {
	s := NewStore()
	p := NewDiagnosticPipeline(s, 1, 1)

	// Use an invalid host that will refuse connection.
	p.UpsertCluster("refused", &rest.Config{Host: "http://127.0.0.1:1"})
	p.Run(context.Background())

	results := s.SnapshotResults()
	if len(results) != 1 {
		t.Fatalf("results = %d, want 1", len(results))
	}
	if results[0].Healthy {
		t.Error("should be unhealthy when connection refused")
	}
	if results[0].Error == "" {
		t.Error("error message should be set")
	}
}
