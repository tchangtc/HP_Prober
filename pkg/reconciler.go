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
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/tcherry/prober/api/v1alpha1"
	"github.com/tcherry/prober/pkg/types"
)

// ProberReconciler watches NetWorkProber CRDs and dispatches
// to the appropriate sub-prober reconciler based on the CRD name prefix.
type ProberReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func (r *ProberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logging := log.FromContext(ctx)
	handler, err := getHandler(req.Name)
	if err != nil {
		logging.Error(err, "Failed to get handler")
		return ctrl.Result{}, err
	}
	return handler.Reconcile(ctx, req)
}

// SetupWithManager registers this reconciler to watch NetWorkProber CRDs.
func (r *ProberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.NetWorkProber{}).
		Complete(r)
}

func getHandler(name string) (types.ProberHandler, error) {
	mType, err := getType(name)
	if err != nil {
		return nil, fmt.Errorf("unsupported prober type: %s", name)
	}

	h := handlerMap[mType]
	if h == nil {
		return nil, fmt.Errorf("not implemented yet for type: %q", name)
	}
	return h, nil
}

func getType(name string) (types.ProberType, error) {
	for prefix, t := range types.PrefixMap {
		if strings.HasPrefix(name, prefix) {
			return t, nil
		}
	}
	return "", fmt.Errorf("unsupported type: %s", name)
}
