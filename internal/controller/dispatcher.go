package controller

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
)

const maxDispatchResponseBytes = 1 << 20 // 1 MiB

// Dispatcher communicates with a compute cluster's maas-manager over HTTP.
type Dispatcher interface {
	Dispatch(ctx context.Context, cluster api.ClusterRegistration, req api.SwitchRequest) (api.SwitchStatus, error)
	DispatchPluginUpgrade(ctx context.Context, cluster api.ClusterRegistration, spec api.PluginUpgradeSpec) (api.PluginUpgradeStatus, error)
	FetchPassthroughBootstrap(ctx context.Context, cluster api.ClusterRegistration) (api.PassthroughBootstrapStatus, error)
}

// HTTPDispatcher dispatches switch requests over HTTP/JSON without following redirects.
type HTTPDispatcher struct {
	Client *http.Client
}

// NewHTTPDispatcher creates an HTTPDispatcher with redirects disabled and a default timeout.
func NewHTTPDispatcher(client *http.Client) *HTTPDispatcher {
	var c http.Client
	if client != nil {
		c = *client
	} else {
		c.Timeout = 10 * time.Second
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &HTTPDispatcher{Client: &c}
}

func (d *HTTPDispatcher) Dispatch(ctx context.Context, cluster api.ClusterRegistration, req api.SwitchRequest) (api.SwitchStatus, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return api.SwitchStatus{}, fmt.Errorf("marshal switch request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/api/v1/nodes/%s/gpu-mode",
		strings.TrimRight(cluster.ManagerURL, "/"),
		url.PathEscape(req.NodeName),
	)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return api.SwitchStatus{}, fmt.Errorf("build dispatch request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if cluster.AuthToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+cluster.AuthToken)
	}

	resp, err := d.Client.Do(httpReq)
	if err != nil {
		return api.SwitchStatus{}, fmt.Errorf("dispatch to cluster %q manager: %w", cluster.ClusterID, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxDispatchResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return api.SwitchStatus{}, fmt.Errorf("manager returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var status api.SwitchStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return api.SwitchStatus{}, fmt.Errorf("decode manager response: %w", err)
	}
	return status, nil
}

func (d *HTTPDispatcher) DispatchPluginUpgrade(
	ctx context.Context,
	cluster api.ClusterRegistration,
	spec api.PluginUpgradeSpec,
) (api.PluginUpgradeStatus, error) {
	payload, err := json.Marshal(spec)
	if err != nil {
		return api.PluginUpgradeStatus{}, fmt.Errorf("marshal plugin upgrade spec: %w", err)
	}

	endpoint := fmt.Sprintf("%s/api/v1/plugin-upgrade", strings.TrimRight(cluster.ManagerURL, "/"))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return api.PluginUpgradeStatus{}, fmt.Errorf("build plugin upgrade request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if cluster.AuthToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+cluster.AuthToken)
	}

	resp, err := d.Client.Do(httpReq)
	if err != nil {
		return api.PluginUpgradeStatus{}, fmt.Errorf("dispatch plugin upgrade to cluster %q: %w", cluster.ClusterID, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxDispatchResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return api.PluginUpgradeStatus{}, fmt.Errorf("manager returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var status api.PluginUpgradeStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return api.PluginUpgradeStatus{}, fmt.Errorf("decode manager plugin upgrade response: %w", err)
	}
	return status, nil
}

func (d *HTTPDispatcher) FetchPassthroughBootstrap(
	ctx context.Context,
	cluster api.ClusterRegistration,
) (api.PassthroughBootstrapStatus, error) {
	endpoint := fmt.Sprintf("%s/api/v1/passthrough-plugin", strings.TrimRight(cluster.ManagerURL, "/"))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return api.PassthroughBootstrapStatus{}, fmt.Errorf("build passthrough bootstrap fetch request: %w", err)
	}
	if cluster.AuthToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+cluster.AuthToken)
	}

	resp, err := d.Client.Do(httpReq)
	if err != nil {
		return api.PassthroughBootstrapStatus{}, fmt.Errorf("fetch passthrough bootstrap from cluster %q: %w", cluster.ClusterID, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxDispatchResponseBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return api.PassthroughBootstrapStatus{}, fmt.Errorf("manager returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var status api.PassthroughBootstrapStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return api.PassthroughBootstrapStatus{}, fmt.Errorf("decode manager passthrough bootstrap response: %w", err)
	}
	return status, nil
}
