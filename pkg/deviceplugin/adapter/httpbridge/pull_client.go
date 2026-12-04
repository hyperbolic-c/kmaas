package httpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sangfor/maas/pkg/api"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
)

const maxHTTPBodyBytes = 2 << 20 // 2 MiB

var (
	_ dpmanager.DesiredStateSource = (*HTTPPullClient)(nil)
	_ dpmanager.ObservedStateSink  = (*HTTPPullClient)(nil)
	_ dpmanager.PluginStatusSink   = (*HTTPPullClient)(nil)
	_ dpmanager.StateHydrator      = (*HTTPPullClient)(nil)
)

// HTTPPullClient implements ManagerModule's pull-sync and status-reporting ports over HTTP(S)
// against a management-cluster maas-controller exposing ControllerHandler routes.
// This supports environments where compute clusters reach the management plane via HTTPS gateway
// rather than opening a direct cross-cluster PostgreSQL TCP connection.
type HTTPPullClient struct {
	BaseURL   string
	AuthToken string
	Client    *http.Client
}

// NewHTTPPullClient constructs an HTTPPullClient with redirects disabled.
func NewHTTPPullClient(baseURL, authToken string, client *http.Client) *HTTPPullClient {
	var c http.Client
	if client != nil {
		c = *client
	} else {
		c.Timeout = 15 * time.Second
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &HTTPPullClient{
		BaseURL:   strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		AuthToken: authToken,
		Client:    &c,
	}
}

// PullDesiredState fetches the latest ClusterDesiredState for clusterID from maas-controller.
func (c *HTTPPullClient) PullDesiredState(ctx context.Context, clusterID string, lastRevision string) (*api.ClusterDesiredState, bool, error) {
	if c.BaseURL == "" {
		return nil, false, nil
	}
	endpoint := fmt.Sprintf("%s/api/v1/clusters/%s/desired-state", c.BaseURL, url.PathEscape(clusterID))
	if lastRevision != "" {
		endpoint += "?lastRevision=" + url.QueryEscape(lastRevision)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, false, fmt.Errorf("build pull desired-state request: %w", err)
	}
	c.applyAuth(req)

	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, false, fmt.Errorf("pull desired state: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPBodyBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, false, fmt.Errorf("controller returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var desired api.ClusterDesiredState
	if err := json.Unmarshal(body, &desired); err != nil {
		return nil, false, fmt.Errorf("decode desired state: %w", err)
	}
	return &desired, true, nil
}

// LoadNodeSwitchStatuses hydrates existing switch statuses from maas-controller on manager startup.
func (c *HTTPPullClient) LoadNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	if c.BaseURL == "" {
		return nil, nil
	}
	endpoint := fmt.Sprintf("%s/api/v1/clusters/%s/gpu-mode", c.BaseURL, url.PathEscape(clusterID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build hydrate switch statuses request: %w", err)
	}
	c.applyAuth(req)

	resp, err := c.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hydrate switch statuses: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxHTTPBodyBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("controller returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var statuses []api.SwitchStatus
	if err := json.Unmarshal(body, &statuses); err != nil {
		return nil, fmt.Errorf("decode switch statuses: %w", err)
	}
	return statuses, nil
}

func (c *HTTPPullClient) ReportPassthroughBootstrap(ctx context.Context, status api.PassthroughBootstrapStatus) error {
	return c.postJSON(ctx, "/api/v1/callbacks/passthrough-plugin", status)
}

func (c *HTTPPullClient) ReportPluginUpgrade(ctx context.Context, status api.PluginUpgradeStatus) error {
	return c.postJSON(ctx, "/api/v1/callbacks/plugin-upgrade", status)
}

func (c *HTTPPullClient) ReportNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	return c.postJSON(ctx, "/api/v1/callbacks/node-gpu-mode", status)
}

func (c *HTTPPullClient) ReportNodeDeviceStack(ctx context.Context, status api.NodeDeviceStackStatus) error {
	return c.postJSON(ctx, "/api/v1/callbacks/device-stack", status)
}

func (c *HTTPPullClient) ReportPluginStatus(ctx context.Context, record api.PluginStatusRecord) error {
	return c.postJSON(ctx, "/api/v1/callbacks/plugin-status", record)
}

func (c *HTTPPullClient) postJSON(ctx context.Context, path string, payloadObj any) error {
	if c.BaseURL == "" {
		return nil
	}
	payload, err := json.Marshal(payloadObj)
	if err != nil {
		return fmt.Errorf("marshal callback payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build callback request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	c.applyAuth(req)

	resp, err := c.Client.Do(req)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("controller callback returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

func (c *HTTPPullClient) applyAuth(req *http.Request) {
	if c.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.AuthToken)
	}
}
