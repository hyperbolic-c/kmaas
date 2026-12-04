package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin/adapter/httpbridge"
	dpagent "github.com/sangfor/maas/pkg/deviceplugin/agent"
)

func main() {
	var (
		clusterID      = flag.String("cluster-id", envOrDefault("MAAS_CLUSTER_ID", ""), "Cluster identifier")
		nodeName       = flag.String("node-name", envOrDefault("MAAS_NODE_NAME", envOrDefault("NODE_NAME", "")), "Kubernetes node name")
		podName        = flag.String("pod-name", envOrDefault("POD_NAME", ""), "Kubernetes Pod name for node-bound authentication")
		managerURL     = flag.String("manager-url", envOrDefault("MAAS_MANAGER_URL", "https://maas-manager.maas-system.svc:8081"), "maas-manager base URL")
		authToken      = flag.String("auth-token", envOrDefault("MAAS_AGENT_AUTH_TOKEN", ""), "Dedicated reporting Bearer token (fallback when --auth-token-file is empty)")
		authTokenFile  = flag.String("auth-token-file", envOrDefault("MAAS_AGENT_TOKEN_FILE", ""), "Path to projected ServiceAccount token file for node-bound authentication")
		reportInterval = flag.Duration("report-interval", envOrDefaultDuration("MAAS_AGENT_REPORT_INTERVAL", 60*time.Second), "Periodic hardware report interval")
		procRoot       = flag.String("proc-root", envOrDefault("MAAS_AGENT_PROC_ROOT", "/proc"), "Host procfs mount path")
		sysfsRoot      = flag.String("sysfs-root", envOrDefault("MAAS_AGENT_SYSFS_ROOT", "/sys"), "Host sysfs mount path")
		devRoot        = flag.String("dev-root", envOrDefault("MAAS_AGENT_DEV_ROOT", "/dev"), "Host devfs mount path")
		etcRoot        = flag.String("etc-root", envOrDefault("MAAS_AGENT_ETC_ROOT", "/etc"), "Host /etc mount path")
		osReleasePath  = flag.String("os-release-path", envOrDefault("MAAS_AGENT_OS_RELEASE_PATH", ""), "Optional direct path to host os-release file")
		archOverride   = flag.String("arch-override", envOrDefault("MAAS_AGENT_ARCH_OVERRIDE", ""), "Optional explicit CPU arch override (x86, arm, c86)")
		once           = flag.Bool("once", false, "Collect and report once, then exit")
	)
	flag.Parse()

	if strings.TrimSpace(*managerURL) == "" {
		log.Fatal("[maas-agent] manager-url (MAAS_MANAGER_URL) is required")
	}
	if *reportInterval <= 0 {
		log.Fatal("[maas-agent] --report-interval must be positive")
	}

	sink := httpbridge.NewAgentHTTPSink(httpbridge.AgentHTTPSinkConfig{
		ManagerURL:   *managerURL,
		AuthToken:    *authToken,
		TokenFile:    *authTokenFile,
		AgentPodName: *podName,
	})

	mod, err := dpagent.NewModule(dpagent.Options{
		ClusterID:      *clusterID,
		NodeName:       *nodeName,
		ProcRoot:       *procRoot,
		SysfsRoot:      *sysfsRoot,
		DevRoot:        *devRoot,
		EtcRoot:        *etcRoot,
		OSReleasePath:  *osReleasePath,
		ArchOverride:   api.CPUArch(*archOverride),
		ReportInterval: *reportInterval,
		Sink:           sink,
	})
	if err != nil {
		log.Fatalf("[maas-agent] failed to initialize agent module: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *once {
		if err := mod.ReportOnce(ctx); err != nil {
			log.Fatalf("[maas-agent] initial hardware report failed: %v", err)
		}
		return
	}

	if err := mod.Start(ctx); err != nil {
		log.Fatalf("[maas-agent] agent module error: %v", err)
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envOrDefaultDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return d
}
