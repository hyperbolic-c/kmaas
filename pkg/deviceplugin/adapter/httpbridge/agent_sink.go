package httpbridge

import (
	"context"
	"net/http"
	"time"

	agentreporter "github.com/sangfor/maas/internal/agent/reporter"
	"github.com/sangfor/maas/pkg/api"
	dpagent "github.com/sangfor/maas/pkg/deviceplugin/agent"
)

var _ dpagent.HardwareReportSink = (*AgentHTTPSink)(nil)

// AgentHTTPSink adapts the existing HTTP hardware reporter to the pluggable
// dpagent.HardwareReportSink interface.
type AgentHTTPSink struct {
	inner *agentreporter.HTTPReporter
}

// AgentHTTPSinkConfig configures HTTP hardware reporting from maas-agent to maas-manager.
type AgentHTTPSinkConfig struct {
	ManagerURL   string
	AuthToken    string
	TokenFile    string
	AgentPodName string
	Client       *http.Client
	MaxRetries   int
	RetryBackoff time.Duration
}

// NewAgentHTTPSink constructs an AgentHTTPSink.
func NewAgentHTTPSink(cfg AgentHTTPSinkConfig) *AgentHTTPSink {
	rep := agentreporter.NewHTTPReporter(cfg.ManagerURL, cfg.AuthToken, cfg.Client)
	rep.TokenFile = cfg.TokenFile
	rep.AgentPodName = cfg.AgentPodName
	if cfg.MaxRetries > 0 {
		rep.MaxRetries = cfg.MaxRetries
	}
	if cfg.RetryBackoff > 0 {
		rep.RetryBackoff = cfg.RetryBackoff
	}
	return &AgentHTTPSink{inner: rep}
}

// Report posts report to maas-manager over HTTP with retry/backoff.
func (s *AgentHTTPSink) Report(ctx context.Context, report api.NodeHardwareReport) error {
	return s.inner.Report(ctx, report)
}
