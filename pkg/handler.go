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
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/tcherry/prober/pkg/cluster"
	"github.com/tcherry/prober/pkg/types"
	"github.com/tcherry/prober/pkg/workstation"
)

// Scale presets for common deployment sizes.
type ScaleProfile string

const (
	ScaleSmall  ScaleProfile = "small"  //  百级 (100s)
	ScaleMedium ScaleProfile = "medium" //  千级 (1000s) — default
	ScaleLarge  ScaleProfile = "large"  //  万级 (10000s)
)

// Config holds all tunable parameters for the prober engine.
// Passed from CLI flags → InitHandler → NewGlobalProber.
type Config struct {
	ClusterWorkers        int
	ClusterQueueCapacity  int
	WorkstationWorkers    int
	PriorityQueueCapacity int
	CommonQueueCapacity   int
	MaxEnqueuePerCycle    int
}

// DefaultConfig returns the medium (千级) defaults.
func DefaultConfig() Config {
	return Config{
		ClusterWorkers:        4,
		ClusterQueueCapacity:  256,
		WorkstationWorkers:    8,
		PriorityQueueCapacity: 256,
		CommonQueueCapacity:   1024,
		MaxEnqueuePerCycle:    512,
	}
}

// ScaleConfig returns a Config tuned for the given profile.
func ScaleConfig(p ScaleProfile) Config {
	switch p {
	case ScaleSmall:
		return Config{
			ClusterWorkers:        2,
			ClusterQueueCapacity:  128,
			WorkstationWorkers:    4,
			PriorityQueueCapacity: 128,
			CommonQueueCapacity:   512,
			MaxEnqueuePerCycle:    256,
		}
	case ScaleLarge:
		return Config{
			ClusterWorkers:        16,
			ClusterQueueCapacity:  512,
			WorkstationWorkers:    32,
			PriorityQueueCapacity: 512,
			CommonQueueCapacity:   2048,
			MaxEnqueuePerCycle:    1024,
		}
	default: // medium
		return DefaultConfig()
	}
}

var (
	// GlobalProber is the singleton Prober instance started by main.go.
	GlobalProber *Prober

	// handlerMap routes CRD name prefixes to the appropriate sub-prober reconciler.
	handlerMap map[types.ProberType]types.ProberHandler
)

// InitHandler initializes the GlobalProber with the given config and registers
// all sub-prober reconcilers.
func InitHandler(c client.Client, s *runtime.Scheme, cfg Config) {
	if GlobalProber == nil {
		GlobalProber = NewGlobalProber(c, cfg)
	}

	handlerMap = make(map[types.ProberType]types.ProberHandler)

	handlerMap[types.ClusterProberType] = cluster.NewReconciler(
		c, s, GlobalProber.ClusterProber)

	handlerMap[types.WorkStationProberType] = workstation.NewReconciler(
		c, s, GlobalProber.WorkStationProber)
}

// NewGlobalProber creates a fully-wired Prober with all sub-probers.
func NewGlobalProber(c client.Client, cfg Config) *Prober {
	wsPool := workstation.NewPool(cfg.WorkstationWorkers, cfg.WorkstationWorkers/2)
	wsProber := workstation.NewProber(c, wsPool, cfg.PriorityQueueCapacity, cfg.CommonQueueCapacity)
	ps, cs := wsProber.Schedulers()
	ps.SetMaxEnqueuePerCycle(cfg.MaxEnqueuePerCycle)
	cs.SetMaxEnqueuePerCycle(cfg.MaxEnqueuePerCycle)

	clPool := cluster.NewPool(cfg.ClusterWorkers)
	clProber := cluster.NewProber(c, clPool, cfg.ClusterQueueCapacity)
	clProber.Scheduler().SetMaxEnqueuePerCycle(cfg.MaxEnqueuePerCycle)

	return &Prober{
		Client:             c,
		WorkStationProber: wsProber,
		ClusterProber:     clProber,
	}
}
