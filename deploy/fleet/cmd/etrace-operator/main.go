package main

import (
	"flag"
	"os"

	fleetv1alpha1 "github.com/rainyZhou2/eBPFTrace/deploy/fleet/api/v1alpha1"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/controller"
	"github.com/rainyZhou2/eBPFTrace/deploy/fleet/pkg/webhook"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	ctrlwebhook "sigs.k8s.io/controller-runtime/pkg/webhook"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(coordinationv1.AddToScheme(scheme))
	utilruntime.Must(fleetv1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		metricsAddr   string
		probeAddr     string
		leaderElect   bool
		enableWebhook bool
		webhookPort   int
		sdkImage      string
		queryURL      string
		releasePrefix string
	)
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "Address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Address the health probe endpoint binds to.")
	flag.BoolVar(&leaderElect, "leader-elect", true, "Enable leader election for controller manager.")
	flag.BoolVar(&enableWebhook, "enable-webhook", true, "Enable MutatingAdmissionWebhook server.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port for the admission webhook server.")
	flag.StringVar(&sdkImage, "sdk-image", "ghcr.io/rainyzhou2/etrace-sdk:0.2.0", "Default eTrace SDK init image.")
	flag.StringVar(&queryURL, "query-url", "", "Base URL of etrace-query for terminal diagnosis archiving.")
	flag.StringVar(&releasePrefix, "release-prefix", "etrace", "Workload name prefix managed by ETraceCluster.")
	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	setupLog := ctrl.Log.WithName("setup")

	mgrOpts := ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "etrace-operator.fleet.etrace.io",
	}
	if enableWebhook {
		mgrOpts.WebhookServer = ctrlwebhook.NewServer(ctrlwebhook.Options{Port: webhookPort})
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), mgrOpts)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	controlToken := os.Getenv("ETRACE_CONTROL_TOKEN")
	queryToken := os.Getenv("ETRACE_QUERY_TOKEN")

	if err := (&controller.CausalityPolicyReconciler{
		Client:       mgr.GetClient(),
		ControlToken: controlToken,
		QueryToken:   queryToken,
		QueryBaseURL: queryURL,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to register CausalityPolicy controller")
		os.Exit(1)
	}

	if err := (&controller.ETraceClusterReconciler{
		Client:        mgr.GetClient(),
		ControlToken:  controlToken,
		ReleasePrefix: releasePrefix,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to register ETraceCluster controller")
		os.Exit(1)
	}

	if enableWebhook {
		mutator := &webhook.PodMutator{
			Client:            mgr.GetClient(),
			DefaultSDKImage:   sdkImage,
			DefaultCudaVer:    "12.8",
			DefaultSocketRoot: "/var/run/etrace/jobs",
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
			WithDefaulter(mutator).
			Complete(); err != nil {
			setupLog.Error(err, "unable to register Pod mutating webhook")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting etrace-operator")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
