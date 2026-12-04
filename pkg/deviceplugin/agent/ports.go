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
