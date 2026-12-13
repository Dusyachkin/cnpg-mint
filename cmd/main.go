package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	cnpgmintiov1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/controller"
	"github.com/Dusyachkin/cnpg-mint/internal/metrics"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(cnpgmintiov1alpha1.AddToScheme(scheme))
	utilruntime.Must(cnpgv1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// parseWatchNamespaces parses and validates the comma-separated WATCH_NAMESPACE value.
// Empty values and empty comma-separated entries are rejected so the manager can never
// fall back to cluster-wide watching.
func parseWatchNamespaces(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("WATCH_NAMESPACE must be non-empty")
	}
	seen := make(map[string]struct{})
	var namespaces []string
	for part := range strings.SplitSeq(raw, ",") {
		ns := strings.TrimSpace(part)
		if ns == "" {
			return nil, fmt.Errorf("WATCH_NAMESPACE contains an empty namespace entry: %q", raw)
		}
		if _, exists := seen[ns]; exists {
			continue
		}
		seen[ns] = struct{}{}
		namespaces = append(namespaces, ns)
	}
	return namespaces, nil
}

// getWatchNamespaces returns the validated namespace(s) the manager should watch.
func getWatchNamespaces() ([]string, error) {
	const watchNamespaceEnvVar = "WATCH_NAMESPACE"
	raw, found := os.LookupEnv(watchNamespaceEnvVar)
	if !found {
		return nil, fmt.Errorf("%s must be set", watchNamespaceEnvVar)
	}
	return parseWatchNamespaces(raw)
}

// setupCacheNamespaces configures the cache to watch only the specified namespace(s)
// and strips ManagedFields from cached objects to reduce memory usage.
func setupCacheNamespaces(namespaces []string) cache.Options {
	defaultNamespaces := make(map[string]cache.Config, len(namespaces))
	for _, ns := range namespaces {
		if ns == "" {
			continue
		}
		defaultNamespaces[ns] = cache.Config{}
	}
	return cache.Options{
		DefaultNamespaces: defaultNamespaces,
		DefaultTransform:  cache.TransformStripManagedFields(),
	}
}

func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var maxConcurrent int
	var workerImage string
	var reaperInterval time.Duration
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server.")
	flag.IntVar(&maxConcurrent, "max-concurrent", 1,
		"Maximum number of RecoveryRuns executing concurrently in the quarantine namespace.")
	flag.StringVar(&workerImage, "worker-image", "ghcr.io/dusyachkin/cnpg-mint-worker:latest",
		"Container image used for verification Jobs.")
	flag.DurationVar(&reaperInterval, "reaper-interval", time.Minute,
		"Interval between Reaper timeout enforcement and orphan cleanup cycles.")
	opts := zap.Options{
		Development: false,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If no certificate path is specified, controller-runtime generates self-signed
	// certificates for the metrics server. For production TLS managed by cert-manager,
	// enable the [METRICS-WITH-CERTS] and [PROMETHEUS-WITH-CERTS] patches in config/.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	// Get the namespace(s) for namespace-scoped mode from WATCH_NAMESPACE environment variable.
	// The manager will only watch and manage resources in the specified namespace(s).
	watchNamespaces, err := getWatchNamespaces()
	if err != nil {
		setupLog.Error(err, "Failed to resolve WATCH_NAMESPACE")
		os.Exit(1)
	}

	// Configure manager options for namespace-scoped mode.
	mgrOptions := ctrl.Options{
		Scheme:                        scheme,
		Metrics:                       metricsServerOptions,
		HealthProbeBindAddress:        probeAddr,
		LeaderElection:                enableLeaderElection,
		LeaderElectionID:              "cf377f5f.cnpg-mint.io",
		LeaderElectionReleaseOnCancel: true,
		Cache:                         setupCacheNamespaces(watchNamespaces),
	}
	setupLog.Info("Watching namespace(s)", "namespaces", strings.Join(watchNamespaces, ","))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), mgrOptions)
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create Kubernetes clientset")
		os.Exit(1)
	}

	ctrlmetrics.Registry.MustRegister(
		metrics.NewDrillCollector(mgr.GetClient()),
		metrics.RunsTotal,
	)

	if err := (&controller.RecoveryPolicyReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "recoverypolicy")
		os.Exit(1)
	}
	if err := (&controller.RecoveryRunReconciler{
		Client:        mgr.GetClient(),
		APIReader:     mgr.GetAPIReader(),
		KubeClient:    kubeClient,
		Scheme:        mgr.GetScheme(),
		MaxConcurrent: maxConcurrent,
		WorkerImage:   workerImage,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "recoveryrun")
		os.Exit(1)
	}

	reaperNamespace := ""
	if len(watchNamespaces) == 1 {
		reaperNamespace = watchNamespaces[0]
	}
	if err := mgr.Add(&controller.Reaper{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Namespace: reaperNamespace,
		Interval:  reaperInterval,
	}); err != nil {
		setupLog.Error(err, "Failed to add Reaper runnable")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
