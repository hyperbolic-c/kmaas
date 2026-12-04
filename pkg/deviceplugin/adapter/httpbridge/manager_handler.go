package httpbridge

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	internalmgr "github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/pkg/api"
	dpmanager "github.com/sangfor/maas/pkg/deviceplugin/manager"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
)

// AgentAuthenticator verifies inbound HTTP hardware reports from maas-agent.
type AgentAuthenticator interface {
	AuthenticateAgent(ctx context.Context, bearerToken, podName, targetNode string) error
}

// NewKubeAgentAuthenticator creates a node-bound Kubernetes TokenReview authenticator
// for mounting ManagerHandler in standalone or host HTTP servers.
func NewKubeAgentAuthenticator(client kubernetes.Interface, agentNamespace, agentServiceAccount, audience string) AgentAuthenticator {
	return internalmgr.NewKubeAgentAuthenticator(client, agentNamespace, agentServiceAccount, audience)
}

// ManagerHandlerConfig configures HTTP route mounting for dpmanager.Module.
type ManagerHandlerConfig struct {
	ClusterID          string
	AuthToken          string
	AgentAuthToken     string
	AgentAuthenticator AgentAuthenticator
}

// ManagerHandler exposes dpmanager.Module capabilities over HTTP routes compatible with
// standalone deployments and host HTTP servers via RegisterRoutes(mux).
type ManagerHandler struct {
	mod *dpmanager.Module
	cfg ManagerHandlerConfig
}

// NewManagerHandler constructs a ManagerHandler wrapping mod.
func NewManagerHandler(mod *dpmanager.Module, cfg ManagerHandlerConfig) *ManagerHandler {
	return &ManagerHandler{mod: mod, cfg: cfg}
}

// Handler returns a standalone http.Handler with all manager routes registered.
func (h *ManagerHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	return mux
}

// RegisterRoutes registers all device-plugin manager endpoints on an existing http.ServeMux.
func (h *ManagerHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /readyz", h.handleReadyz)
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/gpu-mode", h.withAuth(h.handleSetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/{nodeName}/gpu-mode", h.withAuth(h.handleGetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/gpu-mode", h.withAuth(h.handleListNodeGPUModes))
	mux.HandleFunc("POST /api/v1/plugin-upgrade", h.withAuth(h.handleApplyPluginUpgrade))
	mux.HandleFunc("GET /api/v1/plugin-upgrade", h.withAuth(h.handleGetPluginUpgrade))
	mux.HandleFunc("GET /api/v1/passthrough-plugin", h.withAuth(h.handleGetPassthroughPlugin))
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/hardware-report", h.withAgentAuth(h.handleHardwareReport))
	mux.HandleFunc("GET /api/v1/nodes/{nodeName}/device-stack", h.withAuth(h.handleGetNodeDeviceStack))
	mux.HandleFunc("GET /api/v1/device-stacks", h.withAuth(h.handleListDeviceStacks))
}

func (h *ManagerHandler) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.cfg.AuthToken != "" {
			want := "Bearer " + h.cfg.AuthToken
			got := r.Header.Get("Authorization")
			if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
				writeJSONError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		next(w, r)
	}
}

func (h *ManagerHandler) withAgentAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authHdr := r.Header.Get("Authorization")
		token := ""
		if strings.HasPrefix(authHdr, "Bearer ") {
			token = strings.TrimPrefix(authHdr, "Bearer ")
		}

		if h.cfg.AgentAuthenticator == nil && h.cfg.AgentAuthToken == "" && h.cfg.AuthToken == "" {
			next(w, r)
			return
		}

		if h.cfg.AgentAuthToken != "" && token != "" {
			if subtle.ConstantTimeCompare([]byte(token), []byte(h.cfg.AgentAuthToken)) == 1 {
				next(w, r)
				return
			}
		}

		if h.cfg.AgentAuthenticator != nil && token != "" {
			nodeName := r.PathValue("nodeName")
			podName := r.Header.Get(internalmgr.HeaderAgentPodName)
			err := h.cfg.AgentAuthenticator.AuthenticateAgent(r.Context(), token, podName, nodeName)
			if err == nil {
				next(w, r)
				return
			}
			if errors.Is(err, internalmgr.ErrAgentNodeForbidden) {
				writeJSONError(w, http.StatusForbidden, err.Error())
				return
			}
		}

		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
	}
}

func (h *ManagerHandler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.mod.Health())
}

func (h *ManagerHandler) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if !h.mod.Ready() {
		writeJSONError(w, http.StatusServiceUnavailable, "device plugin manager module not ready yet")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *ManagerHandler) handleSetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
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
	req.NodeName = nodeName
	if req.ClusterID == "" {
		req.ClusterID = h.cfg.ClusterID
	}
	if err := req.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	status, err := h.mod.SubmitNodeSwitch(req)
	if err != nil {
		if errors.Is(err, dpmanager.ErrFeatureDisabled) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		if errors.Is(err, reconciler.ErrSwitchInProgress) {
			writeJSON(w, http.StatusConflict, status)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, status)
}

func (h *ManagerHandler) handleGetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	status, ok := h.mod.GetNodeSwitchStatus(nodeName)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no GPU mode status recorded for node %q", nodeName))
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (h *ManagerHandler) handleListNodeGPUModes(w http.ResponseWriter, _ *http.Request) {
	list := h.mod.ListNodeSwitchStatuses()
	if list == nil {
		list = []api.SwitchStatus{}
	}
	writeJSON(w, http.StatusOK, list)
}

func (h *ManagerHandler) handleApplyPluginUpgrade(w http.ResponseWriter, r *http.Request) {
	var spec api.PluginUpgradeSpec
	if err := decodeJSONStrict(w, r, &spec); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if spec.ClusterID == "" {
		spec.ClusterID = h.cfg.ClusterID
	}
	if err := h.mod.ApplyPluginUpgrade(spec); err != nil {
		if errors.Is(err, dpmanager.ErrFeatureDisabled) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, api.PluginUpgradeStatus{
		ClusterID:    spec.ClusterID,
		DesiredImage: spec.Image,
		Strategy:     spec.EffectiveStrategy(),
		Phase:        api.PluginPhaseUpgrading,
		Message:      "plugin upgrade spec accepted for reconciliation",
		UpdatedAt:    time.Now().UTC(),
	})
}

func (h *ManagerHandler) handleGetPluginUpgrade(w http.ResponseWriter, _ *http.Request) {
	st, ok := h.mod.GetPluginUpgradeStatus()
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no plugin upgrade status recorded yet")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ManagerHandler) handleGetPassthroughPlugin(w http.ResponseWriter, _ *http.Request) {
	st, ok := h.mod.GetPassthroughBootstrapStatus()
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no passthrough plugin bootstrap status recorded yet")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ManagerHandler) handleHardwareReport(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	var report api.NodeHardwareReport
	if err := decodeJSONStrict(w, r, &report); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(report.NodeName) != "" && report.NodeName != nodeName {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("path nodeName %q does not match body nodeName %q", nodeName, report.NodeName))
		return
	}
	if strings.TrimSpace(report.ClusterID) != "" && h.cfg.ClusterID != "" && report.ClusterID != h.cfg.ClusterID {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("report clusterId %q does not match manager clusterId %q", report.ClusterID, h.cfg.ClusterID))
		return
	}
	report.NodeName = nodeName
	if report.ClusterID == "" {
		report.ClusterID = h.cfg.ClusterID
	}
	if err := h.mod.IngestHardwareReport(r.Context(), report); err != nil {
		if errors.Is(err, dpmanager.ErrFeatureDisabled) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":      "accepted",
		"nodeName":    report.NodeName,
		"arch":        report.Arch,
		"profileKeys": report.ProfileKeys(),
	})
}

func (h *ManagerHandler) handleGetNodeDeviceStack(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	st, err := h.mod.GetDeviceStackState(r.Context(), nodeName)
	if err != nil {
		if errors.Is(err, dpmanager.ErrFeatureDisabled) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		if apierrors.IsNotFound(err) {
			writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no DeviceStackState recorded for node %q", nodeName))
			return
		}
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to read DeviceStackState for node %q: %v", nodeName, err))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (h *ManagerHandler) handleListDeviceStacks(w http.ResponseWriter, r *http.Request) {
	list, err := h.mod.ListDeviceStackStates(r.Context())
	if err != nil {
		if errors.Is(err, dpmanager.ErrFeatureDisabled) {
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to list DeviceStackStates: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func decodeJSONStrict(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxHTTPBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("unexpected trailing data after JSON object")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
