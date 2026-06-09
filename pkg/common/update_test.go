/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package common

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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

func TestUpdateProberWithRetry_Success(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster-test"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()

	resultCh := make(chan customTypes.ProbeResult, 10)
	cleaned := false

	err := UpdateProberWithRetry(context.Background(), cl,
		types.NamespacedName{Name: "cluster-test"},
		func(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool { return true },
		func() { cleaned = true },
		resultCh, "cluster-test",
	)
	if err != nil {
		t.Fatalf("UpdateProberWithRetry: %v", err)
	}
	if cleaned {
		t.Error("cleanup should not be called on success")
	}

	select {
	case r := <-resultCh:
		if !r.Success {
			t.Error("result should be successful")
		}
		if r.Key != "cluster-test" {
			t.Errorf("key = %s, want cluster-test", r.Key)
		}
	default:
		t.Error("no result on channel")
	}
}

func TestUpdateProberWithRetry_NotFound(t *testing.T) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build() // no CR exists

	resultCh := make(chan customTypes.ProbeResult, 10)
	cleaned := false

	err := UpdateProberWithRetry(context.Background(), cl,
		types.NamespacedName{Name: "nonexistent"},
		func(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool { return true },
		func() { cleaned = true },
		resultCh, "nonexistent",
	)
	if err != nil {
		t.Fatalf("should not error on NotFound: %v", err)
	}
	if !cleaned {
		t.Error("cleanup should be called on NotFound")
	}
}

func TestUpdateProberWithRetry_SyncReturnsFalse(t *testing.T) {
	s := setupScheme()
	nm := &v1alpha1.NetWorkProber{
		ObjectMeta: metav1.ObjectMeta{Name: "failing-prober"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(nm).Build()

	resultCh := make(chan customTypes.ProbeResult, 10)
	cleaned := false

	err := UpdateProberWithRetry(context.Background(), cl,
		types.NamespacedName{Name: "failing-prober"},
		func(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool { return false },
		func() { cleaned = true },
		resultCh, "failing-prober",
	)
	if err != nil {
		t.Fatalf("UpdateProberWithRetry: %v", err)
	}
	if !cleaned {
		t.Error("cleanup should be called when syncHandler returns false")
	}

	select {
	case r := <-resultCh:
		if r.Success {
			t.Error("result should not be successful")
		}
	default:
		t.Error("no result on channel")
	}
}

func TestUpdateProberWithRetry_NilCleanup(t *testing.T) {
	s := setupScheme()
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	resultCh := make(chan customTypes.ProbeResult, 10)

	// NotFound with nil cleanup — should not panic.
	err := UpdateProberWithRetry(context.Background(), cl,
		types.NamespacedName{Name: "nonexistent"},
		func(ctx context.Context, proberCR *v1alpha1.NetWorkProber) bool { return true },
		nil, // nil cleanup
		resultCh, "test",
	)
	if err != nil {
		t.Fatalf("should not error: %v", err)
	}
}
