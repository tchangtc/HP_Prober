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
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=nm,categories=workspacer
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Priority",type=boolean,JSONPath=`.spec.priority`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NetWorkProber defines a network probing target for a cluster or workstation.
type NetWorkProber struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec   NetWorkProberSpec   `json:"spec,omitempty"`
	Status NetWorkProberStatus `json:"status,omitempty"`
}

type NetWorkProberType string

const (
	NetWorkProberTypeCluster     NetWorkProberType = "cluster"
	NetWorkProberTypeWorkstation NetWorkProberType = "workstation"
)

type NetWorkProberSpec struct {
	// +kubebuilder:validation:Enum=cluster;workstation
	// Type specifies the prober target type: "cluster" or "workstation".
	Type NetWorkProberType `json:"type"`
	// Priority marks this prober as high-priority when true.
	Priority bool `json:"priority,omitempty"`
	// TargetAddress is the address to probe for workstations (e.g., pod IP).
	TargetAddress string `json:"targetAddress,omitempty"`
	// Kubeconfig is the path to the kubeconfig file for cluster probes.
	Kubeconfig string `json:"kubeconfig,omitempty"`
	// Probe defines the probe configuration. If not specified, auto-detection is used.
	Probe *ProbeSpec `json:"probe,omitempty"`
}

// ProbeSpec defines the probe configuration.
type ProbeSpec struct {
	// +kubebuilder:validation:Enum=TCP;HTTP;ICMP
	// Strategy is the probe method: TCP, HTTP, or ICMP.
	// If not specified, auto-detection is used based on targetAddress format.
	Strategy string `json:"strategy,omitempty"`
	// Timeout is the maximum time to wait for the probe to complete.
	// Default: 5s
	Timeout *metav1.Duration `json:"timeout,omitempty"`
	// Headers are optional HTTP headers for HTTP probes.
	Headers map[string]string `json:"headers,omitempty"`
}

type NetWorkProberPhase string

const (
	NetWorkProberPhasePending   NetWorkProberPhase = "Pending"
	NetWorkProberPhaseRunning   NetWorkProberPhase = "Running"
	NetWorkProberPhaseDegraded  NetWorkProberPhase = "Degraded"
	NetWorkProberPhaseFailed    NetWorkProberPhase = "Failed"
)

type NetWorkProberStatus struct {
	Phase          NetWorkProberPhase `json:"phase,omitempty"`
	LastProbeTime  *metav1.Time        `json:"lastProbeTime,omitempty"`
	LastHealthy    *metav1.Time        `json:"lastHealthy,omitempty"`
	Message        string              `json:"message,omitempty"`
	Conditions     []metav1.Condition  `json:"conditions,omitempty"`
	// ProbeResult contains the latest probe result details.
	ProbeResult *ProbeStatus `json:"probeResult,omitempty"`
}

// ProbeStatus contains the result of a single probe execution.
type ProbeStatus struct {
	// Success indicates whether the probe succeeded.
	Success bool `json:"success"`
	// Latency is the time taken for the probe.
	Latency *metav1.Duration `json:"latency,omitempty"`
	// Error is the error message if the probe failed.
	Error string `json:"error,omitempty"`
	// Timestamp is when the probe was executed.
	Timestamp *metav1.Time `json:"timestamp,omitempty"`
}

// +kubebuilder:object:root=true

type NetWorkProberList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NetWorkProber `json:"items"`
}

// --- DeepCopy methods ---

func (in *NetWorkProber) DeepCopyInto(out *NetWorkProber) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

func (in *NetWorkProberSpec) DeepCopyInto(out *NetWorkProberSpec) {
	*out = *in
	if in.Probe != nil {
		in.Probe.DeepCopyInto(out.Probe)
	}
}

func (in *NetWorkProber) DeepCopy() *NetWorkProber {
	if in == nil {
		return nil
	}
	out := new(NetWorkProber)
	in.DeepCopyInto(out)
	return out
}

func (in *NetWorkProber) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

func (in *NetWorkProberList) DeepCopyInto(out *NetWorkProberList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]NetWorkProber, len(in.Items))
		for i := range in.Items {
			in.Items[i].DeepCopyInto(&out.Items[i])
		}
	}
}

func (in *NetWorkProberList) DeepCopy() *NetWorkProberList {
	if in == nil {
		return nil
	}
	out := new(NetWorkProberList)
	in.DeepCopyInto(out)
	return out
}

func (in *NetWorkProberList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

func (in *NetWorkProberStatus) DeepCopyInto(out *NetWorkProberStatus) {
	*out = *in
	if in.LastProbeTime != nil {
		in.LastProbeTime.DeepCopyInto(out.LastProbeTime)
	}
	if in.LastHealthy != nil {
		in.LastHealthy.DeepCopyInto(out.LastHealthy)
	}
	if in.Conditions != nil {
		out.Conditions = make([]metav1.Condition, len(in.Conditions))
		for i := range in.Conditions {
			in.Conditions[i].DeepCopyInto(&out.Conditions[i])
		}
	}
	if in.ProbeResult != nil {
		in.ProbeResult.DeepCopyInto(out.ProbeResult)
	}
}

func (in *ProbeSpec) DeepCopyInto(out *ProbeSpec) {
	*out = *in
	if in.Timeout != nil {
		out.Timeout = &metav1.Duration{Duration: in.Timeout.Duration}
	}
	if in.Headers != nil {
		out.Headers = make(map[string]string, len(in.Headers))
		for key, value := range in.Headers {
			out.Headers[key] = value
		}
	}
}

func (in *ProbeSpec) DeepCopy() *ProbeSpec {
	if in == nil {
		return nil
	}
	out := new(ProbeSpec)
	in.DeepCopyInto(out)
	return out
}

func (in *ProbeStatus) DeepCopyInto(out *ProbeStatus) {
	*out = *in
	if in.Latency != nil {
		out.Latency = &metav1.Duration{Duration: in.Latency.Duration}
	}
	if in.Timestamp != nil {
		in.Timestamp.DeepCopyInto(out.Timestamp)
	}
}

func (in *ProbeStatus) DeepCopy() *ProbeStatus {
	if in == nil {
		return nil
	}
	out := new(ProbeStatus)
	in.DeepCopyInto(out)
	return out
}
