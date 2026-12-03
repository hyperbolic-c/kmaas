package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/bootstrap"
	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/internal/manager/upgrader"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	defaultInstallPassthrough, err := envOrDefaultBool("MAAS_INSTALL_DEFAULT_PASSTHROUGH_PLUGIN", true)
	if err != nil {
		log.Fatalf("[maas-manager] invalid MAAS_INSTALL_DEFAULT_PASSTHROUGH_PLUGIN: %v", err)
	}
	defaultFailOnInitErr, err := envOrDefaultBool("MAAS_PASSTHROUGH_FAIL_ON_INIT_ERROR", false)
	if err != nil {
		log.Fatalf("[maas-manager] invalid MAAS_PASSTHROUGH_FAIL_ON_INIT_ERROR: %v", err)
	}
	defaultEnableDeviceStack, err := envOrDefaultBool("MAAS_ENABLE_DEVICE_STACK", true)
	if err != nil {
		log.Fatalf("[maas-manager] invalid MAAS_ENABLE_DEVICE_STACK: %v", err)
	}

	var (
		listenAddr                = flag.String("listen-addr", envOrDefault("MAAS_MANAGER_LISTEN_ADDR", ":8081"), "HTTP listen address")
		clusterID                 = flag.String("cluster-id", envOrDefault("MAAS_CLUSTER_ID", ""), "Cluster identifier")
		controllerURL             = flag.String("controller-url", envOrDefault("MAAS_CONTROLLER_URL", ""), "maas-controller base URL for status callbacks")
		authToken                 = flag.String("auth-token", envOrDefault("MAAS_AUTH_TOKEN", ""), "Bearer token for authenticating admin API requests (prefer MAAS_AUTH_TOKEN env)")
		agentAuthToken            = flag.String("agent-auth-token", envOrDefault("MAAS_AGENT_AUTH_TOKEN", ""), "Optional dedicated Bearer token for maas-agent hardware reports (never authorizes admin routes)")
		agentNamespace            = flag.String("agent-namespace", envOrDefault("MAAS_AGENT_NAMESPACE", manager.DefaultAgentNamespace), "Namespace where maas-agent DaemonSet runs for TokenReview node binding")
		agentServiceAccount       = flag.String("agent-service-account", envOrDefault("MAAS_AGENT_SERVICE_ACCOUNT", manager.DefaultAgentServiceAccount), "ServiceAccount name of maas-agent for TokenReview authentication")
		agentTokenAudience        = flag.String("agent-token-audience", envOrDefault("MAAS_AGENT_TOKEN_AUDIENCE", manager.DefaultAgentAudience), "Expected audience for projected maas-agent ServiceAccount tokens")
		callbackToken             = flag.String("callback-token", envOrDefault("MAAS_CALLBACK_TOKEN", ""), "Bearer token for outbound controller callbacks (defaults to MAAS_AUTH_TOKEN)")
		allowInsecureNoAuth       = flag.Bool("allow-insecure-no-auth", false, "Explicitly allow running without an inbound Bearer token (development only)")
		kubeconfig                = flag.String("kubeconfig", envOrDefault("KUBECONFIG", ""), "Path to kubeconfig (uses in-cluster config when empty)")
		pluginNamespace           = flag.String("plugin-namespace", envOrDefault("MAAS_PLUGIN_NAMESPACE", manifests.DefaultPluginNamespace), "Namespace where device plugins run")
		volcanoImage              = flag.String("volcano-image", envOrDefault("MAAS_VOLCANO_IMAGE", manifests.DefaultVolcanoImage), "Image for volcano-vgpu-device-plugin")
		pluginUpgradeStrategy     = flag.String("plugin-upgrade-strategy", envOrDefault("MAAS_PLUGIN_UPGRADE_STRATEGY", string(api.PluginUpgradeStrategyRolling)), "Plugin upgrade strategy: rolling or on-delete-idle")
		pluginMaxUnavailable      = flag.Int("plugin-max-unavailable", envOrDefaultInt("MAAS_PLUGIN_MAX_UNAVAILABLE", 1), "Maximum unavailable plugin pods during upgrade")
		runtimeClass              = flag.String("runtime-class", envOrDefault("MAAS_RUNTIME_CLASS", ""), "Optional RuntimeClassName for volcano-device-plugin (auto-inherited from passthrough DS when empty)")
		installDefaultPassthrough = flag.Bool("install-default-passthrough-plugin", defaultInstallPassthrough, "Automatically install default NVIDIA passthrough device plugin on initial cluster deployment when absent")
		passthroughImage          = flag.String("passthrough-image", envOrDefault("MAAS_PASSTHROUGH_IMAGE", manifests.DefaultPassthroughImage), "Image for default nvidia-device-plugin-daemonset")
		passthroughRuntimeClass   = flag.String("passthrough-runtime-class", envOrDefault("MAAS_PASSTHROUGH_RUNTIME_CLASS", ""), "Optional RuntimeClassName for default nvidia-device-plugin-daemonset (defaults to --runtime-class)")
		passthroughNodeSelector   = flag.String("passthrough-node-selector", envOrDefault("MAAS_PASSTHROUGH_NODE_SELECTOR", ""), "Optional comma-separated k=v nodeSelector for default nvidia-device-plugin-daemonset")
		passthroughFailOnInitErr  = flag.Bool("passthrough-fail-on-init-error", defaultFailOnInitErr, "Set FAIL_ON_INIT_ERROR on default nvidia-device-plugin-daemonset (false keeps CPU-only nodes healthy)")
		enableDeviceStack         = flag.Bool("enable-device-stack", defaultEnableDeviceStack, "Enable multi-architecture device stack reconciliation and DeviceStackState CRD management")
		deviceStackConfigNS       = flag.String("device-stack-config-namespace", envOrDefault("MAAS_DEVICE_STACK_CONFIG_NAMESPACE", devicestack.DefaultConfigMapNamespace), "Namespace for maas-device-stack-config ConfigMap")
		deviceStackConfigName     = flag.String("device-stack-config-name", envOrDefault("MAAS_DEVICE_STACK_CONFIG_NAME", devicestack.DefaultConfigMapName), "Name of the device stack profile ConfigMap")
		deviceStackStateNS        = flag.String("device-stack-state-namespace", envOrDefault("MAAS_DEVICE_STACK_STATE_NAMESPACE", v1alpha1.DefaultCRDNamespace), "Namespace for DeviceStackState CRD objects")
		requeueInterval           = flag.Duration("requeue-interval", 3*time.Second, "Requeue delay while waiting for plugin transitions")
		switchTimeout             = flag.Duration("switch-timeout", 10*time.Minute, "Maximum duration allowed for a single node switch before timing out")
	)
	flag.Parse()

	if err := validateCallbackConfig(*controllerURL, *clusterID); err != nil {
		log.Fatalf("[maas-manager] invalid callback configuration: %v", err)
	}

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

	parsedNodeSelector, err := parseNodeSelector(*passthroughNodeSelector)
	if err != nil {
		log.Fatalf("[maas-manager] invalid --passthrough-node-selector: %v", err)
	}
	effectivePassthroughRC := *passthroughRuntimeClass
	if effectivePassthroughRC == "" {
		effectivePassthroughRC = *runtimeClass
	}

	kubeClient, dynClient, err := buildKubeClients(*kubeconfig)
	if err != nil {
		log.Fatalf("[maas-manager] failed to build kubernetes client: %v", err)
	}

	reporter := manager.NewHTTPStatusReporter(*controllerURL, outboundToken, nil)

	// Shared mutex serializing canonical nvidia-device-plugin-daemonset create vs delete-daemonset (H4).
	passthroughMu := &sync.Mutex{}

	rec := reconciler.New(kubeClient, reconciler.Config{
		Namespace:        *pluginNamespace,
		VolcanoImage:     *volcanoImage,
		RuntimeClassName: *runtimeClass,
		RequeueInterval:  *requeueInterval,
		SwitchTimeout:    *switchTimeout,
		PassthroughMu:    passthroughMu,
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

	passthroughBootstrapper := bootstrap.New(kubeClient, bootstrap.Config{
		ClusterID:        *clusterID,
		Enabled:          *installDefaultPassthrough,
		Namespace:        *pluginNamespace,
		Image:            *passthroughImage,
		RuntimeClassName: effectivePassthroughRC,
		NodeSelector:     parsedNodeSelector,
		FailOnInitError:  *passthroughFailOnInitErr,
		RequeueInterval:  *requeueInterval,
		PassthroughMu:    passthroughMu,
	})
	bootstrapRunner := bootstrap.NewRunner(passthroughBootstrapper, func(ctx context.Context, st api.PassthroughBootstrapStatus) error {
		log.Printf("[maas-manager] passthrough bootstrap status: seq=%d phase=%s reason=%s managed=%v message=%q",
			st.Sequence, st.Phase, st.Reason, st.ManagedByMaas, st.Message)
		return reporter.ReportPassthroughBootstrap(ctx, st)
	})

	var deviceStackCtrl *devicestack.Controller
	if *enableDeviceStack {
		allowNvidia := *installDefaultPassthrough
		stateClient := devicestack.NewDynamicStateClient(dynClient, *deviceStackStateNS)
		dsRec := devicestack.NewReconciler(kubeClient, stateClient, devicestack.Config{
			ClusterID:                     *clusterID,
			ConfigNamespace:               *deviceStackConfigNS,
			ConfigMapName:                 *deviceStackConfigName,
			StateNamespace:                *deviceStackStateNS,
			PluginNamespace:               *pluginNamespace,
			NvidiaImage:                   *passthroughImage,
			NvidiaRuntimeClass:            effectivePassthroughRC,
			AllowNvidiaPassthroughInstall: &allowNvidia,
			PassthroughNodeSelector:       parsedNodeSelector,
			PassthroughFailOnInitError:    *passthroughFailOnInitErr,
			PassthroughMu:                 passthroughMu,
			RequeueInterval:               *requeueInterval,
		})
		deviceStackCtrl = devicestack.NewController(kubeClient, dsRec)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go worker.Run(ctx)
	go upgradeCtrl.Run(ctx)
	go bootstrapRunner.Run(ctx)
	if deviceStackCtrl != nil {
		go deviceStackCtrl.Run(ctx)
	}

	agentAuthenticator := manager.NewKubeAgentAuthenticator(kubeClient, *agentNamespace, *agentServiceAccount, *agentTokenAudience)

	srv := manager.NewServer(worker, manager.ServerConfig{
		ClusterID:            *clusterID,
		AuthToken:            *authToken,
		AgentAuthToken:       *agentAuthToken,
		AgentAuthenticator:   agentAuthenticator,
		PluginUpgrader:       upgradeCtrl,
		PassthroughBootstrap: bootstrapRunner,
		DeviceStack:          deviceStackCtrl,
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

	log.Printf("[maas-manager] listening on %s (cluster=%q, pluginNamespace=%q, volcanoImage=%q, upgradeStrategy=%q, installDefaultPassthrough=%v, passthroughImage=%q, enableDeviceStack=%v)",
		*listenAddr, *clusterID, *pluginNamespace, *volcanoImage, initialUpgradeSpec.EffectiveStrategy(), *installDefaultPassthrough, *passthroughImage, *enableDeviceStack)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("[maas-manager] server error: %v", err)
	}

	worker.Wait()
	upgradeCtrl.Wait()
	bootstrapRunner.Wait()
	if deviceStackCtrl != nil {
		deviceStackCtrl.Wait()
	}
}

func buildKubeClients(kubeconfig string) (kubernetes.Interface, dynamic.Interface, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, nil, err
	}
	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	dynClient, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	return kubeClient, dynClient, nil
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

func validateCallbackConfig(controllerURL, clusterID string) error {
	if strings.TrimSpace(controllerURL) != "" && strings.TrimSpace(clusterID) == "" {
		return errors.New("cluster-id (MAAS_CLUSTER_ID) is required when controller-url (MAAS_CONTROLLER_URL) is configured")
	}
	return nil
}

func envOrDefaultBool(key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid boolean value %q for %s: %w", raw, key, err)
	}
	return v, nil
}

func parseNodeSelector(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			return nil, errors.New("empty selector segment in comma-separated nodeSelector")
		}
		k, v, ok := strings.Cut(pair, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid selector pair %q: expected key=value", pair)
		}
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return nil, fmt.Errorf("invalid selector key %q: %s", k, strings.Join(errs, "; "))
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return nil, fmt.Errorf("invalid selector value %q for key %q: %s", v, k, strings.Join(errs, "; "))
		}
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("duplicate selector key %q", k)
		}
		out[k] = v
	}
	return out, nil
}
