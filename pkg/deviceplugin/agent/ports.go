package agent

import (
	"context"

	"github.com/sangfor/maas/pkg/api"
)

// HardwareCollector inspects the local compute node and produces a NodeHardwareReport.
type HardwareCollector interface {
	Collect(ctx context.Context) (api.NodeHardwareReport, error)
}

// HardwareReportSink delivers a collected NodeHardwareReport to maas-manager or the host
// agent framework's existing reporting pipeline (e.g., gRPC heartbeat, HTTP, or MQ).
type HardwareReportSink interface {
	Report(ctx context.Context, report api.NodeHardwareReport) error
}

// HostEnv describes the host filesystem mount roots and resolved CPU architecture passed to DeviceProbes.
type HostEnv struct {
	ProcRoot  string
	SysfsRoot string
	DevRoot   string
	EtcRoot   string
	Arch      api.CPUArch
}

// DeviceProbe is a pluggable accelerator discovery or enrichment hook (e.g., custom domestic
// chip PCI/dev rules, npu-smi / nvidia-smi model & driver version enrichment) that can be
// registered via Options.ExtraProbes without modifying the core Linux collector.
type DeviceProbe interface {
	Name() string
	Probe(ctx context.Context, env HostEnv) ([]api.AcceleratorDevice, error)
}
