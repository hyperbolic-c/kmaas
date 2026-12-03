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

	"github.com/sangfor/maas/internal/agent/collector"
	"github.com/sangfor/maas/internal/agent/reporter"
	"github.com/sangfor/maas/pkg/api"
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

	resolvedNode := strings.TrimSpace(*nodeName)
	if resolvedNode == "" {
		if h, err := os.Hostname(); err == nil {
			resolvedNode = h
		}
	}
	if resolvedNode == "" {
		log.Fatal("[maas-agent] node name is required (set --node-name or NODE_NAME)")
	}
	if strings.TrimSpace(*managerURL) == "" {
		log.Fatal("[maas-agent] manager-url (MAAS_MANAGER_URL) is required")
	}
	if *archOverride != "" && !api.CPUArch(*archOverride).IsValid() {
		log.Fatalf("[maas-agent] invalid --arch-override %q: must be x86, arm, or c86", *archOverride)
	}
	if *reportInterval <= 0 {
		log.Fatal("[maas-agent] --report-interval must be positive")
	}

	col := collector.New(collector.Config{
		ClusterID:     *clusterID,
		NodeName:      resolvedNode,
		ProcRoot:      *procRoot,
		SysfsRoot:     *sysfsRoot,
		DevRoot:       *devRoot,
		EtcRoot:       *etcRoot,
		OSReleasePath: *osReleasePath,
		ArchOverride:  api.CPUArch(*archOverride),
	})
	rep := reporter.NewHTTPReporter(*managerURL, *authToken, nil)
	rep.TokenFile = *authTokenFile
	rep.AgentPodName = *podName

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reportOnce := func() error {
		hw, err := col.Collect()
		if err != nil {
			return err
		}
		log.Printf("[maas-agent] reporting hardware for node=%q arch=%s profiles=%v devices=%d",
			hw.NodeName, hw.Arch, hw.ProfileKeys(), len(hw.Devices))
		return rep.Report(ctx, hw)
	}

	if err := reportOnce(); err != nil {
		if *once {
			log.Fatalf("[maas-agent] initial hardware report failed: %v", err)
		}
		log.Printf("[maas-agent] initial hardware report failed (will retry): %v", err)
	}
	if *once {
		return
	}

	ticker := time.NewTicker(*reportInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Println("[maas-agent] shutting down")
			return
		case <-ticker.C:
			if err := reportOnce(); err != nil {
				log.Printf("[maas-agent] periodic hardware report failed: %v", err)
			}
		}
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
