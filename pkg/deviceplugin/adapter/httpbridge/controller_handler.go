package httpbridge

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/sangfor/maas/pkg/api"
	dpcontroller "github.com/sangfor/maas/pkg/deviceplugin/controller"
)

// ControllerHandlerConfig configures HTTP route mounting for dpcontroller.Module.
type ControllerHandlerConfig struct {
	AuthToken string
	// ClusterAuthenticator optionally authenticates compute-cluster pull/callback requests per clusterId.
	// When nil, AuthToken is used as the shared Bearer token.
	ClusterAuthenticator func(clusterID, authHeader string) error
}

// ControllerHandler exposes dpcontroller.Module desired-state, pull-sync, and observed-state
// endpoints over HTTP so host servers or standalone maas-controller binaries can mount them cleanly.
type ControllerHandler struct {
	mod *dpcontroller.Module
	cfg ControllerHandlerConfig
}

// NewControllerHandler constructs a ControllerHandler wrapping mod.
func NewControllerHandler(mod *dpcontroller.Module, cfg ControllerHandlerConfig) *ControllerHandler {
	return &ControllerHandler{mod: mod, cfg: cfg}
}

// Handler returns a standalone http.Handler with all controller routes registered.
func (h *ControllerHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux
}

// RegisterRoutes mounts all management-cluster device-plugin routes onto mux.
func (h *ControllerHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /readyz", h.handleReadyz)

	// Desired state pull endpoint for compute-cluster maas-manager pull-sync over HTTPS.
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/desired-state", h.handlePullDesiredState)

	// Admin desired-state & observed-state APIs.
	mux.HandleFunc("PUT /api/v1/clusters/{clusterId}/passthrough-plugin", h.withAdminAuth(h.handleSetPassthroughBootstrap))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/passthrough-plugin", h.withAdminAuth(h.handleGetPassthroughBootstrap))
	mux.HandleFunc("PUT /api/v1/clusters/{clusterId}/device-stack-config", h.withAdminAuth(h.handleSetDeviceStackConfig))
	mux.HandleFunc("POST /api/v1/clusters/{clusterId}/plugin-upgrade", h.withAdminAuth(h.handleSetPluginUpgrade))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/plugin-upgrade", h.withAdminAuth(h.handleGetPluginUpgrade))
	mux.HandleFunc("POST /api/v1/clusters/{clusterId}/nodes/{nodeName}/gpu-mode", h.withAdminAuth(h.handleSubmitNodeGPUMode))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/nodes/{nodeName}/gpu-mode", h.withAdminAuth(h.handleGetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/gpu-mode", h.withClusterOrAdminAuth(h.handleListClusterGPUModes))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/nodes/{nodeName}/device-stack", h.withAdminAuth(h.handleGetNodeDeviceStack))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/device-stacks", h.withAdminAuth(h.handleListClusterDeviceStacks))
	mux.HandleFunc("PUT /api/v1/clusters/{clusterId}/plugins/{pluginName}/config", h.withAdminAuth(h.handleSetPluginConfig))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/plugins/{pluginName}/status", h.withAdminAuth(h.handleGetPluginStatus))

	// Status report / callback endpoints from compute-cluster maas-manager.
	mux.HandleFunc("POST /api/v1/callbacks/node-gpu-mode", h.handleSwitchCallback)
	mux.HandleFunc("POST /api/v1/callbacks/plugin-upgrade", h.handleUpgradeCallback)
	mux.HandleFunc("POST /api/v1/callbacks/passthrough-plugin", h.handleBootstrapCallback)
	mux.HandleFunc("POST /api/v1/callbacks/device-stack", h.handleDeviceStackCallback)
	mux.HandleFunc("POST /api/v1/callbacks/plugin-status", h.handlePluginStatusCallback)
}

func (h *ControllerHandler) withAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.cfg.AuthToken != "" {
			want := "Bearer " + h.cfg.AuthToken
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(want)) != 1 {
				writeJSONError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		next(w, r)
	}
}

func (h *ControllerHandler) withClusterOrAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := r.PathValue("clusterId")
		if err := h.authenticateCluster(clusterID, r.Header.Get("Authorization")); err == nil {
			next(w, r)
			return
		}
		if h.cfg.AuthToken != "" {
			want := "Bearer " + h.cfg.AuthToken
			if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(want)) == 1 {
				next(w, r)
				return
			}
		}
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
	}
}

func (h *ControllerHandler) authenticateCluster(clusterID, authHeader string) error {
	if h.cfg.ClusterAuthenticator != nil {
		return h.cfg.ClusterAuthenticator(clusterID, authHeader)
	}
	if h.cfg.AuthToken == "" {
		return nil
	}
	want := "Bearer " + h.cfg.AuthToken
	if subtle.ConstantTimeCompare([]byte(authHeader), []byte(want)) != 1 {
		return errors.New("unauthorized")
	}
	return nil
}

func (h *ControllerHandler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.mod.Health())
}

func (h *ControllerHandler) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if !h.mod.Ready() {
		writeJSONError(w, http.StatusServiceUnavailable, "not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *ControllerHandler) handlePullDesiredState(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	if err := h.authenticateCluster(clusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	desired, err := h.mod.GetClusterDesiredState(r.Context(), clusterID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if desired == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	lastRev := strings.TrimSpace(r.URL.Query().Get("lastRevision"))
	if lastRev != "" && desired.Revision == lastRev {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeJSON(w, http.StatusOK, desired)
}

func (h *ControllerHandler) handleSetPassthroughBootstrap(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	var spec api.PassthroughBootstrapSpec
	if err := decodeJSONStrict(w, r, &spec); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	rev, err := h.mod.SetPassthroughBootstrap(r.Context(), clusterID, spec)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"clusterId": clusterID, "revision": rev})
}

func (h *ControllerHandler) handleGetPassthroughBootstrap(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	st, err := h.mod.GetPassthroughBootstrapStatus(r.Context(), clusterID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if st == nil {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no passthrough plugin bootstrap status recorded for cluster %q", clusterID))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ControllerHandler) handleSetDeviceStackConfig(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	var cfg api.DeviceStackConfig
	if err := decodeJSONStrict(w, r, &cfg); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	rev, err := h.mod.SetDeviceStackConfig(r.Context(), clusterID, cfg)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"clusterId": clusterID, "revision": rev})
}

func (h *ControllerHandler) handleSetPluginUpgrade(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	var spec api.PluginUpgradeSpec
	if err := decodeJSONStrict(w, r, &spec); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(spec.ClusterID) != "" && spec.ClusterID != clusterID {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("path clusterId %q does not match body clusterId %q", clusterID, spec.ClusterID))
		return
	}
	st, err := h.mod.SetPluginUpgrade(r.Context(), clusterID, spec)
	if err != nil {
		if errors.Is(err, dpcontroller.ErrClusterNotFound) {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		if st.Phase == api.PluginPhaseFailed {
			writeJSON(w, http.StatusBadGateway, st)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, st)
}

func (h *ControllerHandler) handleGetPluginUpgrade(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	st, err := h.mod.GetPluginUpgradeStatus(r.Context(), clusterID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if st == nil {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no plugin upgrade status recorded for cluster %q", clusterID))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ControllerHandler) handleSubmitNodeGPUMode(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	nodeName := r.PathValue("nodeName")
	var req api.SwitchRequest
	if err := decodeJSONStrict(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(req.NodeName) != "" && req.NodeName != nodeName {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("path nodeName %q does not match body nodeName %q", nodeName, req.NodeName))
		return
	}
	if strings.TrimSpace(req.ClusterID) != "" && req.ClusterID != clusterID {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("path clusterId %q does not match body clusterId %q", clusterID, req.ClusterID))
		return
	}
	req.NodeName = nodeName

	st, err := h.mod.SubmitNodeGPUModeSwitch(r.Context(), clusterID, req)
	if err != nil {
		if errors.Is(err, dpcontroller.ErrClusterNotFound) {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		if st.Phase == api.PhaseFailed {
			writeJSON(w, http.StatusBadGateway, st)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, st)
}

func (h *ControllerHandler) handleGetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	nodeName := r.PathValue("nodeName")
	st, err := h.mod.GetNodeSwitchStatus(r.Context(), clusterID, nodeName)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if st == nil {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no status recorded for %s/%s", clusterID, nodeName))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ControllerHandler) handleListClusterGPUModes(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	list, err := h.mod.ListNodeSwitchStatuses(r.Context(), clusterID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if list == nil {
		list = []api.SwitchStatus{}
	}
	writeJSON(w, http.StatusOK, list)
}

func (h *ControllerHandler) handleGetNodeDeviceStack(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	nodeName := r.PathValue("nodeName")
	st, err := h.mod.GetNodeDeviceStack(r.Context(), clusterID, nodeName)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if st == nil {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no device stack status recorded for %s/%s", clusterID, nodeName))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ControllerHandler) handleListClusterDeviceStacks(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	list, err := h.mod.ListNodeDeviceStacks(r.Context(), clusterID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if list == nil {
		list = []api.NodeDeviceStackStatus{}
	}
	writeJSON(w, http.StatusOK, list)
}

func (h *ControllerHandler) handleSwitchCallback(w http.ResponseWriter, r *http.Request) {
	var status api.SwitchStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := h.authenticateCluster(status.ClusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := h.mod.RecordNodeSwitchStatus(r.Context(), status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (h *ControllerHandler) handleUpgradeCallback(w http.ResponseWriter, r *http.Request) {
	var status api.PluginUpgradeStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := h.authenticateCluster(status.ClusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := h.mod.RecordPluginUpgradeStatus(r.Context(), status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (h *ControllerHandler) handleBootstrapCallback(w http.ResponseWriter, r *http.Request) {
	var status api.PassthroughBootstrapStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := h.authenticateCluster(status.ClusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := h.mod.RecordPassthroughBootstrapStatus(r.Context(), status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (h *ControllerHandler) handleDeviceStackCallback(w http.ResponseWriter, r *http.Request) {
	var status api.NodeDeviceStackStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := h.authenticateCluster(status.ClusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := h.mod.RecordNodeDeviceStackStatus(r.Context(), status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (h *ControllerHandler) handleSetPluginConfig(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	pluginName := r.PathValue("pluginName")
	r.Body = http.MaxBytesReader(w, r.Body, maxHTTPBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("read body: %v", err))
		return
	}
	rev, err := h.mod.SetPluginConfig(r.Context(), clusterID, pluginName, json.RawMessage(raw))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"clusterId": clusterID, "pluginName": pluginName, "revision": rev})
}

func (h *ControllerHandler) handleGetPluginStatus(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	pluginName := r.PathValue("pluginName")
	entityKey := strings.TrimSpace(r.URL.Query().Get("entityKey"))
	raw, err := h.mod.GetPluginStatus(r.Context(), clusterID, pluginName, entityKey)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if len(raw) == 0 {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no status recorded for plugin %q", pluginName))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (h *ControllerHandler) handlePluginStatusCallback(w http.ResponseWriter, r *http.Request) {
	var record api.PluginStatusRecord
	if err := decodeJSONStrict(w, r, &record); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(record.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := h.authenticateCluster(record.ClusterID, r.Header.Get("Authorization")); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := h.mod.RecordPluginStatus(r.Context(), record); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}
