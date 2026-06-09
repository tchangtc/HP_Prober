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

	"golang.org/x/net/icmp"
	"golang.org/x/net/ipv4"
)

// ICMPProbe performs an ICMP echo request (ping) to the target IP address.
// This requires raw socket permissions, so the prober process must run
// as root or with CAP_NET_RAW capability.
//
// For non-privileged environments, consider using TCP or HTTP probes instead.
func ICMPProbe(ctx context.Context, ipAddr string, timeout time.Duration) Result {
	start := time.Now()

	// Parse the IP address
	ip := net.ParseIP(ipAddr)
	if ip == nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("invalid IP address: %s", ipAddr),
			Timestamp: start,
		}
	}

	// Create ICMP connection
	conn, err := icmp.ListenPacket("ip4:icmp", "0.0.0.0")
	if err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to create ICMP socket: %v", err),
			Timestamp: start,
		}
	}
	defer conn.Close()

	// Set deadline
	deadline := time.Now().Add(timeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to set deadline: %v", err),
			Timestamp: start,
		}
	}

	// Create ICMP echo request message
	msg := &icmp.Message{
		Type: ipv4.ICMPTypeEcho,
		Code: 0,
		Body: &icmp.Echo{
			ID:   12345,
			Seq:  1,
			Data: []byte("prober-icmp-probe"),
		},
	}

	// Marshal the message
	msgBytes, err := msg.Marshal(nil)
	if err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to marshal ICMP message: %v", err),
			Timestamp: start,
		}
	}

	// Send the request
	if _, err := conn.WriteTo(msgBytes, &net.IPAddr{IP: ip}); err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to send ICMP request: %v", err),
			Timestamp: start,
		}
	}

	// Read the reply
	reply := make([]byte, 1500)
	n, _, err := conn.ReadFrom(reply)
	latency := time.Since(start)

	if err != nil {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     fmt.Sprintf("failed to read ICMP reply: %v", err),
			Timestamp: start,
		}
	}

	// Parse the reply
	replyMsg, err := icmp.ParseMessage(ipv4.ICMPTypeEchoReply.Protocol(), reply[:n])
	if err != nil {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     fmt.Sprintf("failed to parse ICMP reply: %v", err),
			Timestamp: start,
		}
	}

	// Check if it's an echo reply
	if replyMsg.Type != ipv4.ICMPTypeEchoReply {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     fmt.Sprintf("unexpected ICMP message type: %v", replyMsg.Type),
			Timestamp: start,
		}
	}

	return Result{
		Success:   true,
		Latency:   latency,
		Timestamp: start,
	}
}
