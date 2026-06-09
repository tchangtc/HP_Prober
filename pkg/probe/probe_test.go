/*
Copyright 2026 The Prober Authors.
Licensed under the Apache License, Version 2.0.
*/
package probe

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// --- TCP Probe Tests ---

func TestTCPProbe_Success(t *testing.T) {
	// Start a TCP listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, _ := ln.Accept()
		if conn != nil {
			conn.Close()
		}
	}()

	result := TCPProbe(context.Background(), ln.Addr().String(), 2*time.Second)
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
	if result.Latency <= 0 {
		t.Error("latency should be positive")
	}
}

func TestTCPProbe_Failure(t *testing.T) {
	result := TCPProbe(context.Background(), "127.0.0.1:1", 100*time.Millisecond)
	if result.Success {
		t.Error("expected failure for unreachable port")
	}
	if result.Error == "" {
		t.Error("error should be set")
	}
}

func TestTCPProbeWithPort_Success(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, _ := ln.Accept()
		if conn != nil {
			conn.Close()
		}
	}()

	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	var port int
	fmt.Sscanf(portStr, "%d", &port)

	result := TCPProbeWithPort(context.Background(), "127.0.0.1", port, 2*time.Second)
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
}

// --- HTTP Probe Tests ---

func TestHTTPProbe_Success(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	result := HTTPProbe(context.Background(), ts.URL, 2*time.Second)
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
	if result.Latency <= 0 {
		t.Error("latency should be positive")
	}
}

func TestHTTPProbe_Failure_404(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	result := HTTPProbe(context.Background(), ts.URL, 2*time.Second)
	if result.Success {
		t.Error("expected failure for 404")
	}
	if result.Error == "" {
		t.Error("error should be set")
	}
}

func TestHTTPProbe_Failure_Unreachable(t *testing.T) {
	result := HTTPProbe(context.Background(), "http://127.0.0.1:1", 100*time.Millisecond)
	if result.Success {
		t.Error("expected failure for unreachable URL")
	}
}

func TestHTTPProbeWithHeaders_Success(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Custom") != "test" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	headers := map[string]string{"X-Custom": "test"}
	result := HTTPProbeWithHeaders(context.Background(), ts.URL, headers, 2*time.Second)
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
}

// --- ICMP Probe Tests ---

func TestICMPProbe_InvalidIP(t *testing.T) {
	result := ICMPProbe(context.Background(), "not-an-ip", 2*time.Second)
	if result.Success {
		t.Error("expected failure for invalid IP")
	}
	if result.Error == "" {
		t.Error("error should be set")
	}
}

func TestICMPProbe_Success(t *testing.T) {
	// Note: This test requires root/CAP_NET_RAW. Skip if running as non-root.
	result := ICMPProbe(context.Background(), "127.0.0.1", 2*time.Second)
	if !result.Success {
		t.Skipf("ICMP probe failed (likely no root privileges): %s", result.Error)
	}
	if result.Latency <= 0 {
		t.Error("latency should be positive")
	}
}

// --- AutoDetect Tests ---

func TestAutoDetect_HTTP(t *testing.T) {
	strategy := AutoDetect("http://example.com")
	if strategy != HTTP {
		t.Errorf("expected HTTP, got %v", strategy)
	}
}

func TestAutoDetect_HTTPS(t *testing.T) {
	strategy := AutoDetect("https://example.com")
	if strategy != HTTP {
		t.Errorf("expected HTTP, got %v", strategy)
	}
}

func TestAutoDetect_TCP(t *testing.T) {
	strategy := AutoDetect("192.168.1.1:8080")
	if strategy != TCP {
		t.Errorf("expected TCP, got %v", strategy)
	}
}

func TestAutoDetect_ICMP(t *testing.T) {
	strategy := AutoDetect("192.168.1.1")
	if strategy != ICMP {
		t.Errorf("expected ICMP, got %v", strategy)
	}
}

func TestAutoDetect_Hostname(t *testing.T) {
	strategy := AutoDetect("example.com")
	if strategy != TCP {
		t.Errorf("expected TCP for hostname, got %v", strategy)
	}
}

// --- Router Tests ---

func TestProbe_Run_TCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, _ := ln.Accept()
		if conn != nil {
			conn.Close()
		}
	}()

	p := NewProbe(ln.Addr().String(), 2*time.Second)
	if p.Strategy != TCP {
		t.Errorf("expected TCP strategy, got %v", p.Strategy)
	}

	result := p.Run(context.Background())
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
}

func TestProbe_Run_HTTP(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	p := NewProbe(ts.URL, 2*time.Second)
	if p.Strategy != HTTP {
		t.Errorf("expected HTTP strategy, got %v", p.Strategy)
	}

	result := p.Run(context.Background())
	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
}

func TestProbe_Run_ICMP(t *testing.T) {
	p := NewProbe("127.0.0.1", 2*time.Second)
	if p.Strategy != ICMP {
		t.Errorf("expected ICMP strategy, got %v", p.Strategy)
	}

	result := p.Run(context.Background())
	if !result.Success {
		t.Skipf("ICMP probe failed (likely no root privileges): %s", result.Error)
	}
}

func TestNewProbe_DefaultTimeout(t *testing.T) {
	p := NewProbe("192.168.1.1:80", 0)
	if p.Timeout != 5*time.Second {
		t.Errorf("expected 5s default timeout, got %v", p.Timeout)
	}
}

func TestNewProbeWithStrategy(t *testing.T) {
	p := NewProbeWithStrategy(HTTP, "http://example.com", 3*time.Second)
	if p.Strategy != HTTP {
		t.Errorf("expected HTTP strategy, got %v", p.Strategy)
	}
	if p.Timeout != 3*time.Second {
		t.Errorf("expected 3s timeout, got %v", p.Timeout)
	}
}

func TestNewHTTPProbe(t *testing.T) {
	headers := map[string]string{"Authorization": "Bearer token"}
	p := NewHTTPProbe("http://example.com/health", headers, 10*time.Second)
	if p.Strategy != HTTP {
		t.Errorf("expected HTTP strategy, got %v", p.Strategy)
	}
	if len(p.Headers) != 1 {
		t.Errorf("expected 1 header, got %d", len(p.Headers))
	}
}
