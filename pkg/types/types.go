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
package types

import (
	"context"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
)

// ProberType classifies a network probing target.
type ProberType string

const (
	ClusterProberType     ProberType = "CLUSTER"
	WorkStationProberType ProberType = "WORKSTATION"
)

// Name prefixes that determine the ProberType from a CRD name.
const (
	ClusterTypePrefix             = "cluster-"
	WorkStationTypePrefix         = "ws-"
	PriorityWorkStationTypePrefix = "prio-ws-"
)

// PrefixMap maps CRD name prefixes to ProberType.
// NOTE: iteration order is non-deterministic (Go map). Currently all
// prefixes map to distinct types or the same type, so any order is safe.
// If a future prefix is a substring of another, use an ordered list.
var PrefixMap = map[string]ProberType{
	ClusterTypePrefix:             ClusterProberType,
	WorkStationTypePrefix:         WorkStationProberType,
	PriorityWorkStationTypePrefix: WorkStationProberType,
}

// DefaultMinSystemWait is the base interval between ScheduleDynamic scan cycles
// when the queue is empty. When backlog builds up, SleepForBacklog extends it.
const DefaultMinSystemWait = 1 * time.Second

// TaskTypePriority is the type label suffix for priority workstation tasks.
const TaskTypePriority = "WORKSTATION_PRIORITY"

// ProberHandler is the interface that all prober reconcilers must implement.
type ProberHandler interface {
	Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error)
}

// ProbeResult holds the outcome of a single diagnostic probe.
type ProbeResult struct {
	Key     string
	Success bool
}
