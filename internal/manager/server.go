package manager

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sangfor/maas/internal/manager/bootstrap"
	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/reconciler"
	"github.com/sangfor/maas/internal/manager/upgrader"
	"github.com/sangfor/maas/pkg/api"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

const maxRequestBodyBytes = 1 << 20 // 1 MiB

// ServerConfig configures the maas-manager HTTP API server.
type ServerConfig struct {
	ClusterID            string
	AuthToken            string
	AgentAuthToken       string
	AgentAuthenticator   AgentAuthenticator
	PluginUpgrader       *upgrader.Controller
	PassthroughBootstrap *bootstrap.Runner
	DeviceStack          *devicestack.Controller
}

// Server exposes the maas-manager HTTP endpoints for receiving switch/upgrade/hardware configs and serving status.
type Server struct {
	worker      *reconciler.Worker
	upgrader    *upgrader.Controller
	bootstrap   *bootstrap.Runner
	deviceStack *devicestack.Controller
	cfg         ServerConfig
}

// NewServer creates a maas-manager Server.
func NewServer(worker *reconciler.Worker, cfg ServerConfig) *Server {
	return &Server{
		worker:      worker,
		upgrader:    cfg.PluginUpgrader,
		bootstrap:   cfg.PassthroughBootstrap,
		deviceStack: cfg.DeviceStack,
		cfg:         cfg,
	}
}

// Handler returns the configured http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/gpu-mode", s.withAuth(s.handleSetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/{nodeName}/gpu-mode", s.withAuth(s.handleGetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/gpu-mode", s.withAuth(s.handleListNodeGPUModes))
	mux.HandleFunc("POST /api/v1/plugin-upgrade", s.withAuth(s.handleApplyPluginUpgrade))
	mux.HandleFunc("GET /api/v1/plugin-upgrade", s.withAuth(s.handleGetPluginUpgrade))
	mux.HandleFunc("GET /api/v1/passthrough-plugin", s.withAuth(s.handleGetPassthroughPlugin))
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/hardware-report", s.withAgentAuth(s.handleHardwareReport))
	mux.HandleFunc("GET /api/v1/nodes/{nodeName}/device-stack", s.withAuth(s.handleGetNodeDeviceStack))
	mux.HandleFunc("GET /api/v1/device-stacks", s.withAuth(s.handleListDeviceStacks))
	return mux
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthToken != "" {
			want := "Bearer " + s.cfg.AuthToken
			got := r.Header.Get("Authorization")
			if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
				writeJSONError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		next(w, r)
	}
}

// withAgentAuth authenticates maas-agent hardware reports separately from admin AuthToken (C1):
//   - Prefers node-bound K8s TokenReview when AgentAuthenticator is configured and a Bearer token is supplied
//     (binding identity to the Pod's spec.nodeName so Node A cannot spoof Node B).
//   - Also accepts dedicated AgentAuthToken (distinct from admin AuthToken) when configured.
//   - Admin AuthToken is NEVER accepted on agent routes when dedicated agent auth is configured,
//     and agent tokens NEVER authorize admin routes (gpu-mode, plugin-upgrade, etc.).
func (s *Server) withAgentAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authHdr := r.Header.Get("Authorization")
		token := ""
		if strings.HasPrefix(authHdr, "Bearer ") {
			token = strings.TrimPrefix(authHdr, "Bearer ")
		}

		// Dev-only mode: no admin token, no agent token, and no K8s authenticator configured.
		if s.cfg.AgentAuthenticator == nil && s.cfg.AgentAuthToken == "" && s.cfg.AuthToken == "" {
			next(w, r)
			return
		}

		// 1. Dedicated agent reporting token (never accepted on admin endpoints).
		if s.cfg.AgentAuthToken != "" && token != "" {
			if subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AgentAuthToken)) == 1 {
				next(w, r)
				return
			}
		}

		// 2. Node-bound Kubernetes TokenReview authentication (projected maas-agent SA token).
		if s.cfg.AgentAuthenticator != nil && token != "" {
			nodeName := r.PathValue("nodeName")
			podName := r.Header.Get(HeaderAgentPodName)
			err := s.cfg.AgentAuthenticator.AuthenticateAgent(r.Context(), token, podName, nodeName)
			if err == nil {
				next(w, r)
				return
			}
			if errors.Is(err, ErrAgentNodeForbidden) {
				writeJSONError(w, http.StatusForbidden, err.Error())
				return
			}
		}

		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.deviceStack != nil && !s.deviceStack.Ready() {
		writeJSONError(w, http.StatusServiceUnavailable, "device stack controller cache not synced yet")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleSetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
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
		req.ClusterID = s.cfg.ClusterID
	}

	if err := req.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	status, err := s.worker.Enqueue(req)
	if err != nil {
		if errors.Is(err, reconciler.ErrSwitchInProgress) {
			writeJSON(w, http.StatusConflict, status)
			return
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, status)
}

func (s *Server) handleGetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
	nodeName := r.PathValue("nodeName")
	status, ok := s.worker.GetStatus(nodeName)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no GPU mode status recorded for node %q", nodeName))
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleListNodeGPUModes(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.worker.ListStatuses())
}

func (s *Server) handleApplyPluginUpgrade(w http.ResponseWriter, r *http.Request) {
	if s.upgrader == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "plugin upgrader is not enabled")
		return
	}
	var spec api.PluginUpgradeSpec
	if err := decodeJSONStrict(w, r, &spec); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if spec.ClusterID == "" {
		spec.ClusterID = s.cfg.ClusterID
	}
	if err := s.upgrader.ApplySpec(spec); err != nil {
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

func (s *Server) handleGetPluginUpgrade(w http.ResponseWriter, _ *http.Request) {
	if s.upgrader == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "plugin upgrader is not enabled")
		return
	}
	st, ok := s.upgrader.GetStatus()
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no plugin upgrade status recorded yet")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleGetPassthroughPlugin(w http.ResponseWriter, _ *http.Request) {
	if s.bootstrap == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "passthrough plugin bootstrap is not enabled")
		return
	}
	st, ok := s.bootstrap.GetStatus()
	if !ok {
		writeJSONError(w, http.StatusNotFound, "no passthrough plugin bootstrap status recorded yet")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleHardwareReport(w http.ResponseWriter, r *http.Request) {
	if s.deviceStack == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "device stack reconciler is not enabled")
		return
	}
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
	if strings.TrimSpace(report.ClusterID) != "" && s.cfg.ClusterID != "" && report.ClusterID != s.cfg.ClusterID {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("report clusterId %q does not match manager clusterId %q", report.ClusterID, s.cfg.ClusterID))
		return
	}
	report.NodeName = nodeName
	if report.ClusterID == "" {
		report.ClusterID = s.cfg.ClusterID
	}
	if err := s.deviceStack.RecordHardwareReport(report); err != nil {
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

func (s *Server) handleGetNodeDeviceStack(w http.ResponseWriter, r *http.Request) {
	if s.deviceStack == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "device stack reconciler is not enabled")
		return
	}
	nodeName := r.PathValue("nodeName")
	st, err := s.deviceStack.GetState(r.Context(), nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no DeviceStackState recorded for node %q", nodeName))
			return
		}
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to read DeviceStackState for node %q: %v", nodeName, err))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleListDeviceStacks(w http.ResponseWriter, r *http.Request) {
	if s.deviceStack == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "device stack reconciler is not enabled")
		return
	}
	list, err := s.deviceStack.ListStates(r.Context())
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("failed to list DeviceStackStates: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func decodeJSONStrict(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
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
