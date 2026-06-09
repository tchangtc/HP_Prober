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
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"

	"sigs.k8s.io/controller-runtime/pkg/healthz"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/tcherry/prober/pkg"
)

func main() {
	var (
		listenAddr  string
		leaderElect bool
		metricsAddr string
		scaleProfile string
	)
	flag.StringVar(&listenAddr, "listen-addr", ":8080", "Health probe listen address")
	flag.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election")
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8082", "Metrics bind address (\"0\" to disable)")
	flag.StringVar(&scaleProfile, "scale-profile", "medium", "Scale profile: small(百), medium(千), large(万)")
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	setupLog := ctrl.Log.WithName("setup")

	cfg := prober.ScaleConfig(prober.ScaleProfile(scaleProfile))
	setupLog.Info("prober scale config",
		"profile", scaleProfile,
		"clusterWorkers", cfg.ClusterWorkers,
		"workstationWorkers", cfg.WorkstationWorkers,
		"maxEnqueuePerCycle", cfg.MaxEnqueuePerCycle,
	)

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		HealthProbeBindAddress: listenAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "prober.workspacer.io",
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	prober.InitHandler(mgr.GetClient(), mgr.GetScheme(), cfg)

	if err := (&prober.ProberReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Prober")
		os.Exit(1)
	}

	// Register health / readiness checks on the manager's built-in server.
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", func(_ *http.Request) error {
		if !prober.GlobalProber.IsReady() {
			return fmt.Errorf("prober not ready")
		}
		return nil
	}); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	// Start the core prober (Cluster + Workstation diagnostic loops).
	stopCh := make(chan struct{})
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		if err = prober.GlobalProber.Run(stopCh); err != nil {
			setupLog.Error(err, "Error running prober")
			os.Exit(1)
		}
	}()

	setupLog.Info("starting controller manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "controller manager failed")
		os.Exit(1)
	}

	// Manager stopped (SIGTERM received). Drain the prober.
	setupLog.Info("received shutdown signal; draining ...")
	close(stopCh)
	<-runDone
	setupLog.Info("prober drained successfully")
}
