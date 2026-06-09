/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package prober

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"k8s.io/client-go/rest"

	"github.com/tcherry/prober/pkg/types"
)

// --- Store ---

func TestNewStore(t *testing.T) {
	s := NewStore()
	if s == nil {
		t.Fatal("NewStore returned nil")
	}
}

func TestStore_PutCluster(t *testing.T) {
	s := NewStore()
	s.PutCluster(ClusterInfo{Name: "c1", Endpoint: "https://c1:6443"})
	// No assertion needed — just verify no panic.
}

func TestStore_PutAndSnapshot(t *testing.T) {
	s := NewStore()
	s.PutResult("r1", DiagnosticResult{Name: "r1", Healthy: true})
	s.PutResult("r2", DiagnosticResult{Name: "r2", Healthy: false})

	results := s.SnapshotResults()
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
}

func TestStore_SnapshotEmpty(t *testing.T) {
	s := NewStore()
	results := s.SnapshotResults()
	if len(results) != 0 {
		t.Errorf("results = %d, want 0", len(results))
	}
}

// --- DiagnosticPipeline ---

func TestNewDiagnosticPipeline(t *testing.T) {
	s := NewStore()
	p := NewDiagnosticPipeline(s, 4, 8)
	if p == nil {
		t.Fatal("nil pipeline")
	}
}

func TestPipeline_UpsertCluster(t *testing.T) {
	s := NewStore()
	p := NewDiagnosticPipeline(s, 2, 4)
	p.UpsertCluster("c1", &rest.Config{Host: "https://c1:6443"})
	// No panic.
}

func TestPipeline_RunWithHealthyCluster(t *testing.T) {
	// Create a healthy test server.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s := NewStore()
	p := NewDiagnosticPipeline(s, 2, 4)
	p.UpsertCluster("test-cluster", &rest.Config{Host: srv.URL})

	p.Run(context.Background())

	results := s.SnapshotResults()
	if len(results) != 1 {
		t.Fatalf("results = %d, want 1", len(results))
	}
	if !results[0].Healthy {
		t.Error("cluster should be healthy")
	}
}

func TestPipeline_RunWithUnhealthyCluster(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	s := NewStore()
	p := NewDiagnosticPipeline(s, 2, 4)
	p.UpsertCluster("bad-cluster", &rest.Config{Host: srv.URL})

	p.Run(context.Background())

	results := s.SnapshotResults()
	if len(results) != 1 {
		t.Fatalf("results = %d, want 1", len(results))
	}
	if results[0].Healthy {
		t.Error("cluster should be unhealthy")
	}
}

func TestPipeline_RunNoClusters(t *testing.T) {
	s := NewStore()
	p := NewDiagnosticPipeline(s, 2, 4)
	p.Run(context.Background())
	results := s.SnapshotResults()
	if len(results) != 0 {
		t.Errorf("results = %d, want 0", len(results))
	}
}

func TestPipeline_Stop(t *testing.T) {
	s := NewStore()
	p := NewDiagnosticPipeline(s, 2, 4)
	p.Stop() // should not panic
}

// --- ProbeServer ---

func TestNewProbeServer(t *testing.T) {
	ms := NewProbeServer("cluster", ":0", nil)
	if ms == nil {
		t.Fatal("nil ProbeServer")
	}
	if ms.Store() == nil {
		t.Error("store should not be nil")
	}
	if ms.Pipeline() == nil {
		t.Error("pipeline should not be nil")
	}
}

func TestProbeServer_Init(t *testing.T) {
	ms := NewProbeServer("cluster", ":0", nil)
	ms.Init() // no refs, should not panic
}

func TestProbeServer_InitEmptyType(t *testing.T) {
	ms := NewProbeServer("", ":0", nil)
	ms.Init() // empty type → treated as cluster
}

func TestProbeServer_InitNonCluster(t *testing.T) {
	ms := NewProbeServer("workstation", ":0", nil)
	ms.Init() // non-cluster type → skip InitClusters
}

func TestProbeServer_StartHTTPServer(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()

	ms := NewProbeServer("cluster", addr, nil)
	ms.Store().PutResult("cluster-test", DiagnosticResult{
		Type:    TargetCluster,
		Name:    "test",
		Healthy: true,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- ms.StartHTTPServer(ctx) }()

	// Wait for server.
	for i := 0; i < 50; i++ {
		time.Sleep(50 * time.Millisecond)
		resp, err := http.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
	}

	// /healthz
	resp, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("/healthz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Errorf("/healthz = %d, want 200", resp.StatusCode)
	}

	// /status
	resp, err = http.Get("http://" + addr + "/status")
	if err != nil {
		t.Fatalf("/status: %v", err)
	}
	defer resp.Body.Close()
	var status RegionStatus
	json.NewDecoder(resp.Body).Decode(&status)
	if status.TotalClusters != 1 {
		t.Errorf("TotalClusters = %d, want 1", status.TotalClusters)
	}

	// /readyz (healthy cluster exists)
	resp2, err := http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("/readyz: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		t.Errorf("/readyz = %d, want 200", resp2.StatusCode)
	}

	cancel()
}

func TestProbeServer_ReadyzUnhealthy(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()

	ms := NewProbeServer("cluster", addr, nil)
	// No results → not ready.

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { _ = ms.StartHTTPServer(ctx) }()

	for i := 0; i < 50; i++ {
		time.Sleep(50 * time.Millisecond)
		resp, err := http.Get("http://" + addr + "/healthz")
		if err == nil {
			resp.Body.Close()
			break
		}
	}

	resp, _ := http.Get("http://" + addr + "/readyz")
	if resp != nil {
		resp.Body.Close()
		if resp.StatusCode != 503 {
			t.Errorf("/readyz = %d, want 503", resp.StatusCode)
		}
	}
}

func TestProbeServer_StartDiagnosticLoop(t *testing.T) {
	ms := NewProbeServer("cluster", ":0", nil)
	ctx, cancel := context.WithCancel(context.Background())

	ms.StartDiagnosticLoop(ctx)
	time.Sleep(100 * time.Millisecond)

	cancel()
	ms.Stop()
}

func TestProbeServer_Stop(t *testing.T) {
	ms := NewProbeServer("cluster", ":0", nil)
	ms.Stop() // should not panic
}

// --- Reconciler ---

func TestGetType_Unknown(t *testing.T) {
	_, err := getType("unknown-prefix")
	if err == nil {
		t.Error("expected error for unknown prefix")
	}
}

func TestGetHandler_NotRegistered(t *testing.T) {
	// handlerMap may or may not be initialized; test getHandler with unregistered type.
	old := handlerMap
	handlerMap = map[types.ProberType]types.ProberHandler{}
	defer func() { handlerMap = old }()

	_, err := getHandler("cluster-test")
	if err == nil {
		t.Error("expected error for unregistered handler")
	}
}
