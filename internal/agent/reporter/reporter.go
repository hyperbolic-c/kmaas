package reporter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

const (
	// HeaderAgentPodName identifies the maas-agent Pod name so maas-manager can bind
	// TokenReview authentication cryptographically to the Pod's scheduled spec.nodeName.
	HeaderAgentPodName = "X-Maas-Agent-Pod"
)

// HTTPReporter posts NodeHardwareReport payloads from maas-agent to maas-manager.
type HTTPReporter struct {
	ManagerURL   string
	AuthToken    string
	TokenFile    string
	AgentPodName string
	Client       *http.Client
	MaxRetries   int
	RetryBackoff time.Duration
}

// NewHTTPReporter constructs an HTTPReporter with sane defaults.
func NewHTTPReporter(managerURL, authToken string, client *http.Client) *HTTPReporter {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPReporter{
		ManagerURL:   strings.TrimRight(strings.TrimSpace(managerURL), "/"),
		AuthToken:    authToken,
		Client:       client,
		MaxRetries:   3,
		RetryBackoff: 500 * time.Millisecond,
	}
}

func (r *HTTPReporter) currentToken() (string, error) {
	if strings.TrimSpace(r.TokenFile) != "" {
		raw, err := os.ReadFile(r.TokenFile)
		if err != nil {
			return "", fmt.Errorf("read auth token file %q: %w", r.TokenFile, err)
		}
		return strings.TrimSpace(string(raw)), nil
	}
	return strings.TrimSpace(r.AuthToken), nil
}

// Report sends the hardware report for report.NodeName to maas-manager, retrying transient 5xx/network errors.
func (r *HTTPReporter) Report(ctx context.Context, report api.NodeHardwareReport) error {
	if err := report.Validate(); err != nil {
		return fmt.Errorf("invalid hardware report: %w", err)
	}
	if r.ManagerURL == "" {
		return fmt.Errorf("managerURL is required")
	}

	payload, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("marshal hardware report: %w", err)
	}

	endpoint := fmt.Sprintf("%s/api/v1/nodes/%s/hardware-report", r.ManagerURL, url.PathEscape(report.NodeName))
	attempts := r.MaxRetries
	if attempts < 1 {
		attempts = 1
	}

	backoff := r.RetryBackoff
	if backoff <= 0 {
		backoff = 200 * time.Millisecond
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			backoff *= 2
		}

		token, err := r.currentToken()
		if err != nil {
			return err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return fmt.Errorf("build hardware report request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if pod := strings.TrimSpace(r.AgentPodName); pod != "" {
			req.Header.Set(HeaderAgentPodName, pod)
		}

		resp, err := r.Client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("manager returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		if resp.StatusCode < 500 {
			return lastErr
		}
	}

	return lastErr
}
