/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package prober

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/tcherry/prober/api/v1alpha1"
	"github.com/tcherry/prober/pkg/types"
)

func TestIsReady_DefaultFalse(t *testing.T) {
	m := &Prober{}
	if m.IsReady() {
		t.Error("should not be ready before Run")
	}
}

func TestIsAlive(t *testing.T) {
	m := &Prober{}
	if !m.IsAlive() {
		t.Error("IsAlive should always return true")
	}
}

func TestNewGlobalProber(t *testing.T) {
	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	m := NewGlobalProber(cl, DefaultConfig())
	if m == nil {
		t.Fatal("NewGlobalProber returned nil")
	}
	if m.WorkStationProber == nil {
		t.Error("WorkStationProber should not be nil")
	}
	if m.ClusterProber == nil {
		t.Error("ClusterProber should not be nil")
	}
}

func TestInitHandler(t *testing.T) {
	// Reset global state.
	GlobalProber = nil
	handlerMap = nil

	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	InitHandler(cl, s, DefaultConfig())

	if GlobalProber == nil {
		t.Fatal("GlobalProber should be set")
	}
	if handlerMap == nil {
		t.Fatal("handlerMap should be set")
	}
	if _, ok := handlerMap[types.ClusterProberType]; !ok {
		t.Error("cluster handler not registered")
	}
	if _, ok := handlerMap[types.WorkStationProberType]; !ok {
		t.Error("workstation handler not registered")
	}
}

func TestInitHandler_Idempotent(t *testing.T) {
	GlobalProber = nil
	handlerMap = nil

	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	InitHandler(cl, s, DefaultConfig())
	first := GlobalProber

	InitHandler(cl, s, DefaultConfig())
	if GlobalProber != first {
		t.Error("GlobalProber should not change on second call")
	}
}

func TestRun_StopImmediately(t *testing.T) {
	s := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(s)
	cl := fake.NewClientBuilder().WithScheme(s).Build()

	m := NewGlobalProber(cl, DefaultConfig())

	stopCh := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- m.Run(stopCh)
	}()

	// Wait for ready.
	time.Sleep(100 * time.Millisecond)
	if !m.IsReady() {
		t.Error("should be ready after Run starts")
	}

	close(stopCh)

	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("Run returned: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after stop")
	}
}

func TestProbeResultCollector(t *testing.T) {
	resultCh := make(chan types.ProbeResult, 10)
	stopCh := make(chan struct{})

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		probeResultCollector(ctx, resultCh, stopCh)
		close(done)
	}()

	// Send a result.
	resultCh <- types.ProbeResult{Key: "test", Success: true}

	// Cancel and verify exit.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not exit")
	}
}

func TestCollector_ExitsOnStopCh(t *testing.T) {
	resultCh := make(chan types.ProbeResult, 10)
	stopCh := make(chan struct{})

	done := make(chan struct{})
	go func() {
		probeResultCollector(context.Background(), resultCh, stopCh)
		close(done)
	}()

	close(stopCh)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not exit on stopCh")
	}
}

func TestCollector_ExitsOnChannelClose(t *testing.T) {
	resultCh := make(chan types.ProbeResult)
	stopCh := make(chan struct{})

	done := make(chan struct{})
	go func() {
		probeResultCollector(context.Background(), resultCh, stopCh)
		close(done)
	}()

	close(resultCh)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("collector did not exit on channel close")
	}
}
