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

import "time"

// Result represents the outcome of a single probe.
type Result struct {
	Success   bool
	Latency   time.Duration
	Error     string
	Timestamp time.Time
}

// Strategy defines the probe method.
type Strategy string

const (
	// TCP performs a TCP connect to the target address.
	TCP Strategy = "TCP"
	// HTTP performs an HTTP GET request to the target URL.
	HTTP Strategy = "HTTP"
	// ICMP performs an ICMP echo request to the target IP.
	ICMP Strategy = "ICMP"
)
