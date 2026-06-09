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
package probe

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"
)

// Probe defines the configuration for a probe operation.
type Probe struct {
	// Strategy is the probe method: TCP, HTTP, or ICMP.
	Strategy Strategy
	// Target is the address to probe.
	// For TCP: host:port (e.g., "192.168.1.1:8080")
	// For HTTP: full URL (e.g., "http://192.168.1.1:8080/healthz")
	// For ICMP: IP address (e.g., "192.168.1.1")
	Target string
	// Timeout is the maximum time to wait for the probe to complete.
	Timeout time.Duration
	// Headers are optional HTTP headers for HTTP probes.
	Headers map[string]string
}

// Run executes the probe and returns the result.
func (p *Probe) Run(ctx context.Context) Result {
	switch p.Strategy {
	case TCP:
		return TCPProbe(ctx, p.Target, p.Timeout)
	case HTTP:
		if len(p.Headers) > 0 {
			return HTTPProbeWithHeaders(ctx, p.Target, p.Headers, p.Timeout)
		}
		return HTTPProbe(ctx, p.Target, p.Timeout)
	case ICMP:
		return ICMPProbe(ctx, p.Target, p.Timeout)
	default:
		return Result{
			Success:   false,
			Latency:   0,
			Error:     fmt.Sprintf("unknown probe strategy: %s", p.Strategy),
			Timestamp: time.Now(),
		}
	}
}

// AutoDetect determines the probe strategy based on the target address format.
// - If target starts with "http://" or "https://", use HTTP
// - If target contains ":", use TCP (host:port format)
// - Otherwise, use ICMP (plain IP address)
func AutoDetect(target string) Strategy {
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		return HTTP
	}
	if strings.Contains(target, ":") {
		return TCP
	}
	// Check if it's a valid IP address
	if net.ParseIP(target) != nil {
		return ICMP
	}
	// Default to TCP on port 80 for hostnames
	return TCP
}

// NewProbe creates a new probe with auto-detected strategy.
// The timeout defaults to 5 seconds if not specified.
func NewProbe(target string, timeout time.Duration) *Probe {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	return &Probe{
		Strategy: AutoDetect(target),
		Target:   target,
		Timeout:  timeout,
	}
}

// NewProbeWithStrategy creates a new probe with an explicit strategy.
func NewProbeWithStrategy(strategy Strategy, target string, timeout time.Duration) *Probe {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	return &Probe{
		Strategy: strategy,
		Target:   target,
		Timeout:  timeout,
	}
}

// NewHTTPProbe creates an HTTP probe with optional headers.
func NewHTTPProbe(url string, headers map[string]string, timeout time.Duration) *Probe {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	return &Probe{
		Strategy: HTTP,
		Target:   url,
		Timeout:  timeout,
		Headers:  headers,
	}
}
