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
package prober

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	defaultHTTPTimeout        = 10 * time.Second
	defaultDiagnosticInterval = 30 * time.Second
	defaultPipelineWorkers    = 4
	defaultPipelineQueueSize  = 8
)

// --- Target Type ---

type TargetType string

const (
	TargetCluster             TargetType = "cluster"
	TargetWorkstation         TargetType = "workstation"
	TargetPriorityWorkstation TargetType = "priority_workstation"
)

// --- ClusterInfo ---

type ClusterInfo struct {
	Name           string
	KubeconfigPath string
	Endpoint       string
}

// --- DiagnosticResult ---

type DiagnosticResult struct {
	Type      TargetType `json:"type"`
	Name      string     `json:"name"`
	Healthy   bool       `json:"healthy,omitempty"`
	Reachable bool       `json:"reachable,omitempty"`
	Latency   string     `json:"latency,omitempty"`
	Error     string     `json:"error,omitempty"`
	UpdatedAt string     `json:"updatedAt"`
}

// --- RegionStatus ---

type RegionStatus struct {
	Clusters           []DiagnosticResult `json:"clusters"`
	Instances          []DiagnosticResult `json:"instances"`
	TotalClusters      int                `json:"totalClusters"`
	HealthyClusters    int                `json:"healthyClusters"`
	TotalInstances     int                `json:"totalInstances"`
	ReachableInstances int                `json:"reachableInstances"`
	UpdatedAt          string             `json:"updatedAt"`
}

// --- Store ---

// Store is a thread-safe store for diagnostic results.
type Store struct {
	mu       sync.RWMutex
	clusters map[string]ClusterInfo
	results  map[string]DiagnosticResult
}

func NewStore() *Store {
	return &Store{
		clusters: make(map[string]ClusterInfo),
		results:  make(map[string]DiagnosticResult),
	}
}

func (s *Store) PutCluster(info ClusterInfo) {
	s.mu.Lock()
	s.clusters[info.Name] = info
	s.mu.Unlock()
}

func (s *Store) PutResult(key string, r DiagnosticResult) {
	s.mu.Lock()
	s.results[key] = r
	s.mu.Unlock()
}

func (s *Store) SnapshotResults() []DiagnosticResult {
	s.mu.RLock()
	out := make([]DiagnosticResult, 0, len(s.results))
	for _, r := range s.results {
		out = append(out, r)
	}
	s.mu.RUnlock()
	return out
}

// --- DiagnosticPipeline ---

// DiagnosticPipeline runs network diagnostics against registered targets.
type DiagnosticPipeline struct {
	store     *Store
	workers   int
	queueSize int

	clusters map[string]*rest.Config
	mu       sync.RWMutex

	taskCh chan string
	stopCh chan struct{}
}

func NewDiagnosticPipeline(store *Store, workers, queueSize int) *DiagnosticPipeline {
	return &DiagnosticPipeline{
		store:     store,
		workers:   workers,
		queueSize: queueSize,
		clusters:  make(map[string]*rest.Config),
		taskCh:    make(chan string, queueSize),
		stopCh:    make(chan struct{}),
	}
}

func (p *DiagnosticPipeline) UpsertCluster(name string, cfg *rest.Config) {
	p.mu.Lock()
	p.clusters[name] = cfg
	p.mu.Unlock()
}

// Run executes a single diagnostic pass for all registered targets.
func (p *DiagnosticPipeline) Run(ctx context.Context) {
	logger := ctrl.Log.WithName("diagnostic-pipeline")

	p.mu.RLock()
	clusterNames := make([]string, 0, len(p.clusters))
	for name := range p.clusters {
		clusterNames = append(clusterNames, name)
	}
	p.mu.RUnlock()

	for _, name := range clusterNames {
		p.mu.RLock()
		cfg := p.clusters[name]
		p.mu.RUnlock()

		start := time.Now()
		err := p.probeCluster(ctx, cfg)
		latency := time.Since(start)

		r := DiagnosticResult{
			Type:      TargetCluster,
			Name:      name,
			Healthy:   err == nil,
			Latency:   latency.String(),
			UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		}
		if err != nil {
			r.Error = err.Error()
		}
		p.store.PutResult("cluster-"+name, r)
		logger.V(1).Info("cluster diagnostic", "cluster", name, "healthy", r.Healthy, "latency", r.Latency)
	}
}

func (p *DiagnosticPipeline) probeCluster(ctx context.Context, cfg *rest.Config) error {
	transport, err := rest.TransportFor(cfg)
	if err != nil {
		return err
	}
	client := &http.Client{Transport: transport, Timeout: defaultHTTPTimeout}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.Host+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (p *DiagnosticPipeline) Stop() {
	close(p.stopCh)
}

// --- ProbeServer ---

// ProbeServer provides HTTP endpoints and diagnostic orchestration
// for the network prober.
type ProbeServer struct {
	proberType string
	listenAddr  string
	store       *Store
	pipeline    *DiagnosticPipeline
	clusterRefs []ClusterRef
	stopCh      chan struct{}
}

// ClusterRef holds a named cluster with its kubeconfig path.
type ClusterRef struct {
	Name           string
	KubeconfigPath string
}

// NewProbeServer creates a ProbeServer for the given type.
func NewProbeServer(mt string, listenAddr string, refs []ClusterRef) *ProbeServer {
	store := NewStore()
	return &ProbeServer{
		proberType: mt,
		listenAddr:  listenAddr,
		store:       store,
		pipeline:    NewDiagnosticPipeline(store, defaultPipelineWorkers, defaultPipelineQueueSize),
		clusterRefs: refs,
		stopCh:      make(chan struct{}),
	}
}

// Init initializes the server based on its type.
func (m *ProbeServer) Init() {
	if m.proberType == "cluster" || m.proberType == "" {
		m.InitClusters()
	}
}

// Store returns the shared Store.
func (m *ProbeServer) Store() *Store { return m.store }

// Pipeline returns the diagnostic pipeline.
func (m *ProbeServer) Pipeline() *DiagnosticPipeline { return m.pipeline }

// InitClusters loads kubeconfigs and registers clusters in the pipeline.
func (m *ProbeServer) InitClusters() {
	logger := ctrl.Log.WithName("prober")
	for _, ref := range m.clusterRefs {
		cfg, err := clientcmd.BuildConfigFromFlags("", ref.KubeconfigPath)
		if err != nil {
			logger.Error(err, "failed to load kubeconfig", "cluster", ref.Name)
			continue
		}
		m.store.PutCluster(ClusterInfo{Name: ref.Name, KubeconfigPath: ref.KubeconfigPath, Endpoint: cfg.Host})
		m.pipeline.UpsertCluster(ref.Name, cfg)
		logger.Info("cluster registered", "cluster", ref.Name)
	}
}

// StartDiagnosticLoop runs the periodic diagnostic task.
func (m *ProbeServer) StartDiagnosticLoop(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(defaultDiagnosticInterval)
		defer ticker.Stop()
		for {
			select {
			case <-m.stopCh:
				return
			case <-ticker.C:
				m.pipeline.Run(ctx)
			}
		}
	}()
}

// StartHTTPServer starts the /status, /healthz, /readyz endpoints.
func (m *ProbeServer) StartHTTPServer(ctx context.Context) error {
	logger := ctrl.Log.WithName("prober")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		results := m.store.SnapshotResults()
		var clusters, instances []DiagnosticResult
		for _, r := range results {
			switch r.Type {
			case TargetCluster:
				clusters = append(clusters, r)
			case TargetWorkstation, TargetPriorityWorkstation:
				instances = append(instances, r)
			}
		}
		healthyClusters := 0
		for _, c := range clusters {
			if c.Healthy {
				healthyClusters++
			}
		}
		reachableInst := 0
		for _, i := range instances {
			if i.Reachable {
				reachableInst++
			}
		}
		status := RegionStatus{
			Clusters: clusters, Instances: instances,
			TotalClusters: len(clusters), HealthyClusters: healthyClusters,
			TotalInstances: len(instances), ReachableInstances: reachableInst,
			UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		}
		data, _ := json.MarshalIndent(status, "", "  ")
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		results := m.store.SnapshotResults()
		healthy := false
		for _, r := range results {
			if (r.Type == TargetCluster && r.Healthy) || (r.Type == TargetWorkstation && r.Reachable) {
				healthy = true
				break
			}
		}
		if healthy {
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, "ok")
		} else {
			http.Error(w, "no healthy clusters or reachable instances", http.StatusServiceUnavailable)
		}
	})

	server := &http.Server{Addr: m.listenAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		close(m.stopCh)
		server.Shutdown(context.Background())
	}()
	logger.Info("HTTP server starting", "addr", m.listenAddr)
	return server.ListenAndServe()
}

// Stop shuts down the server.
func (m *ProbeServer) Stop() { close(m.stopCh) }
