package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/internal/manager/upgrader"
	"github.com/sangfor/maas/pkg/api"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	var (
		listenAddr            = flag.String("listen-addr", envOrDefault("MAAS_MANAGER_LISTEN_ADDR", ":8081"), "HTTP listen address")
		clusterID             = flag.String("cluster-id", envOrDefault("MAAS_CLUSTER_ID", ""), "Cluster identifier")
		controllerURL         = flag.String("controller-url", envOrDefault("MAAS_CONTROLLER_URL", ""), "maas-controller base URL for status callbacks")
		authToken             = flag.String("auth-token", envOrDefault("MAAS_AUTH_TOKEN", ""), "Bearer token for authenticating inbound requests (prefer MAAS_AUTH_TOKEN env)")
		callbackToken         = flag.String("callback-token", envOrDefault("MAAS_CALLBACK_TOKEN", ""), "Bearer token for outbound controller callbacks (defaults to MAAS_AUTH_TOKEN)")
		allowInsecureNoAuth   = flag.Bool("allow-insecure-no-auth", false, "Explicitly allow running without an inbound Bearer token (development only)")
		kubeconfig            = flag.String("kubeconfig", envOrDefault("KUBECONFIG", ""), "Path to kubeconfig (uses in-cluster config when empty)")
		pluginNamespace       = flag.String("plugin-namespace", envOrDefault("MAAS_PLUGIN_NAMESPACE", manifests.DefaultPluginNamespace), "Namespace where device plugins run")
		volcanoImage          = flag.String("volcano-image", envOrDefault("MAAS_VOLCANO_IMAGE", manifests.DefaultVolcanoImage), "Image for volcano-vgpu-device-plugin")
		pluginUpgradeStrategy = flag.String("plugin-upgrade-strategy", envOrDefault("MAAS_PLUGIN_UPGRADE_STRATEGY", string(api.PluginUpgradeStrategyRolling)), "Plugin upgrade strategy: rolling or on-delete-idle")
		pluginMaxUnavailable  = flag.Int("plugin-max-unavailable", envOrDefaultInt("MAAS_PLUGIN_MAX_UNAVAILABLE", 1), "Maximum unavailable plugin pods during upgrade")
		runtimeClass          = flag.String("runtime-class", envOrDefault("MAAS_RUNTIME_CLASS", ""), "Optional RuntimeClassName for volcano-device-plugin (auto-inherited from passthrough DS when empty)")
		requeueInterval       = flag.Duration("requeue-interval", 3*time.Second, "Requeue delay while waiting for plugin transitions")
		switchTimeout         = flag.Duration("switch-timeout", 10*time.Minute, "Maximum duration allowed for a single node switch before timing out")
	)
	flag.Parse()

	if *authToken == "" {
		if !*allowInsecureNoAuth {
			log.Fatal("[maas-manager] refusing to start without MAAS_AUTH_TOKEN (pass --allow-insecure-no-auth for local dev only)")
		}
		log.Println("[maas-manager] WARNING: running without authentication (--allow-insecure-no-auth)")
	}
	outboundToken := *callbackToken
	if outboundToken == "" {
		outboundToken = *authToken
	}

	initialUpgradeSpec := api.PluginUpgradeSpec{
		ClusterID:      *clusterID,
		Image:          *volcanoImage,
		Strategy:       api.PluginUpgradeStrategy(*pluginUpgradeStrategy),
		MaxUnavailable: int32(*pluginMaxUnavailable),
	}
	if err := initialUpgradeSpec.Validate(); err != nil {
		log.Fatalf("[maas-manager] invalid plugin upgrade configuration: %v", err)
	}

	kubeClient, err := buildKubeClient(*kubeconfig)
	if err != nil {
		log.Fatalf("[maas-manager] failed to build kubernetes client: %v", err)
	}

	reporter := manager.NewHTTPStatusReporter(*controllerURL, outboundToken, nil)

	rec := reconciler.New(kubeClient, reconciler.Config{
		Namespace:        *pluginNamespace,
		VolcanoImage:     *volcanoImage,
		RuntimeClassName: *runtimeClass,
		RequeueInterval:  *requeueInterval,
		SwitchTimeout:    *switchTimeout,
	})
	worker := reconciler.NewWorker(rec, func(ctx context.Context, st api.SwitchStatus) {
		if err := reporter.Report(ctx, st); err != nil {
			log.Printf("[maas-manager] failed to report status for node %q: %v", st.NodeName, err)
		}
	})

	pluginUpgrader := upgrader.New(kubeClient, upgrader.Config{
		ClusterID:       *clusterID,
		Namespace:       *pluginNamespace,
		RequeueInterval: *requeueInterval,
	})
	upgradeCtrl := upgrader.NewController(kubeClient, pluginUpgrader, *pluginNamespace, initialUpgradeSpec, func(ctx context.Context, st api.PluginUpgradeStatus) {
		if err := reporter.ReportPluginUpgrade(ctx, st); err != nil {
			log.Printf("[maas-manager] failed to report plugin upgrade status (%s): %v", st.Phase, err)
		}
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go worker.Run(ctx)
	go upgradeCtrl.Run(ctx)

	srv := manager.NewServer(worker, manager.ServerConfig{
		ClusterID:      *clusterID,
		AuthToken:      *authToken,
		PluginUpgrader: upgradeCtrl,
	})
	httpServer := &http.Server{
		Addr:              *listenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()

	log.Printf("[maas-manager] listening on %s (cluster=%q, pluginNamespace=%q, volcanoImage=%q, upgradeStrategy=%q)",
		*listenAddr, *clusterID, *pluginNamespace, *volcanoImage, initialUpgradeSpec.EffectiveStrategy())
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("[maas-manager] server error: %v", err)
	}

	worker.Wait()
	upgradeCtrl.Wait()
}

func buildKubeClient(kubeconfig string) (kubernetes.Interface, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func envOrDefaultInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}
