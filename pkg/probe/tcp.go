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
	"time"
)

// TCPProbe performs a TCP connect probe to the target address.
// It attempts to establish a TCP connection within the specified timeout.
// Returns success if the connection is established, failure otherwise.
func TCPProbe(ctx context.Context, addr string, timeout time.Duration) Result {
	start := time.Now()

	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	latency := time.Since(start)

	if err != nil {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     err.Error(),
			Timestamp: start,
		}
	}

	conn.Close()
	return Result{
		Success:   true,
		Latency:   latency,
		Timestamp: start,
	}
}

// TCPProbeWithPort performs a TCP connect probe to host:port.
// This is a convenience wrapper for when host and port are separate.
func TCPProbeWithPort(ctx context.Context, host string, port int, timeout time.Duration) Result {
	addr := fmt.Sprintf("%s:%d", host, port)
	return TCPProbe(ctx, addr, timeout)
}
