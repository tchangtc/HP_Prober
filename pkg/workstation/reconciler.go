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
package workstation

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/tcherry/prober/api/v1alpha1"
)

// Reconciler handles NetWorkProber CRDs with the "ws-" prefix.
// It routes to AddPriority or AddCommon based on whether the CRD name
// starts with the priority prefix "prio-ws-".
type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme

	Prober *Prober
}

// NewReconciler creates a new workstation Reconciler.
func NewReconciler(c client.Client, s *runtime.Scheme, m *Prober) *Reconciler {
	return &Reconciler{
		Client:  c,
		Scheme:  s,
		Prober: m,
	}
}

func (w *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logging := log.FromContext(ctx)
	namespacedName := req.Namespace + "/" + req.Name
	nm := &v1alpha1.NetWorkProber{}
	if err := w.Get(ctx, req.NamespacedName, nm); err != nil {
		if errors.IsNotFound(err) {
			w.Prober.Remove(namespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if strings.HasPrefix(req.Name, "prio-ws-") {
		w.Prober.AddPriority(namespacedName)
		logging.Info(fmt.Sprintf("add new priority workstation probe target %s", namespacedName))
	} else {
		w.Prober.AddCommon(namespacedName)
		logging.Info(fmt.Sprintf("add new common workstation probe target %s", namespacedName))
	}

	return ctrl.Result{}, nil
}
