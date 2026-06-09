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
	"net/http"
	"time"
)

// HTTPProbe performs an HTTP GET probe to the target URL.
// It sends a GET request and checks if the response status code is 2xx.
// Returns success if the request succeeds and returns a 2xx status code.
func HTTPProbe(ctx context.Context, url string, timeout time.Duration) Result {
	start := time.Now()

	client := &http.Client{
		Timeout: timeout,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to create request: %v", err),
			Timestamp: start,
		}
	}

	resp, err := client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     err.Error(),
			Timestamp: start,
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return Result{
			Success:   true,
			Latency:   latency,
			Timestamp: start,
		}
	}

	return Result{
		Success:   false,
		Latency:   latency,
		Error:     fmt.Sprintf("unexpected status code: %d", resp.StatusCode),
		Timestamp: start,
	}
}

// HTTPProbeWithHeaders performs an HTTP GET probe with custom headers.
// This is useful for probing endpoints that require authentication or specific headers.
func HTTPProbeWithHeaders(ctx context.Context, url string, headers map[string]string, timeout time.Duration) Result {
	start := time.Now()

	client := &http.Client{
		Timeout: timeout,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Result{
			Success:   false,
			Latency:   time.Since(start),
			Error:     fmt.Sprintf("failed to create request: %v", err),
			Timestamp: start,
		}
	}

	for key, value := range headers {
		req.Header.Set(key, value)
	}

	resp, err := client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return Result{
			Success:   false,
			Latency:   latency,
			Error:     err.Error(),
			Timestamp: start,
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return Result{
			Success:   true,
			Latency:   latency,
			Timestamp: start,
		}
	}

	return Result{
		Success:   false,
		Latency:   latency,
		Error:     fmt.Sprintf("unexpected status code: %d", resp.StatusCode),
		Timestamp: start,
	}
}
