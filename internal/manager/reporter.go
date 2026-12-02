package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

// StatusReporter delivers node GPU mode, plugin upgrade, and passthrough bootstrap status updates back to maas-controller.
type StatusReporter interface {
	Report(ctx context.Context, status api.SwitchStatus) error
	ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error
	ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error
}

// HTTPStatusReporter posts status updates to maas-controller's callback endpoints.
type HTTPStatusReporter struct {
	ControllerURL string
	AuthToken     string
	Client        *http.Client
	MaxRetries    int
	RetryBackoff  time.Duration
}

// NewHTTPStatusReporter constructs an HTTPStatusReporter.
func NewHTTPStatusReporter(controllerURL, authToken string, client *http.Client) *HTTPStatusReporter {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPStatusReporter{
		ControllerURL: strings.TrimRight(controllerURL, "/"),
		AuthToken:     authToken,
		Client:        client,
		MaxRetries:    3,
		RetryBackoff:  200 * time.Millisecond,
	}
}

// Report sends node switch status to maas-controller, retrying transient network and 5xx errors.
func (r *HTTPStatusReporter) Report(ctx context.Context, status api.SwitchStatus) error {
	return r.postJSON(ctx, "/api/v1/callbacks/node-gpu-mode", status)
}

// ReportPluginUpgrade sends cluster plugin upgrade status to maas-controller.
func (r *HTTPStatusReporter) ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error {
	return r.postJSON(ctx, "/api/v1/callbacks/plugin-upgrade", status)
}

// ReportPassthroughBootstrap sends default passthrough plugin bootstrap status to maas-controller.
func (r *HTTPStatusReporter) ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error {
	return r.postJSON(ctx, "/api/v1/callbacks/passthrough-plugin", status)
}

func (r *HTTPStatusReporter) postJSON(ctx context.Context, path string, payloadObj any) error {
	if r.ControllerURL == "" {
		return nil
	}

	payload, err := json.Marshal(payloadObj)
	if err != nil {
		return fmt.Errorf("marshal callback payload: %w", err)
	}

	endpoint := r.ControllerURL + path
	attempts := r.MaxRetries
	if attempts < 1 {
		attempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(r.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return fmt.Errorf("create callback request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if r.AuthToken != "" {
			req.Header.Set("Authorization", "Bearer "+r.AuthToken)
		}

		resp, err := r.Client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("controller callback returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		if resp.StatusCode < 500 {
			return lastErr
		}
	}

	return lastErr
}
