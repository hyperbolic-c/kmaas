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
)

const maxRequestBodyBytes = 1 << 20 // 1 MiB

// ServerConfig configures the maas-manager HTTP API server.
type ServerConfig struct {
	ClusterID            string
	AuthToken            string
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
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/gpu-mode", s.withAuth(s.handleSetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/{nodeName}/gpu-mode", s.withAuth(s.handleGetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/nodes/gpu-mode", s.withAuth(s.handleListNodeGPUModes))
	mux.HandleFunc("POST /api/v1/plugin-upgrade", s.withAuth(s.handleApplyPluginUpgrade))
	mux.HandleFunc("GET /api/v1/plugin-upgrade", s.withAuth(s.handleGetPluginUpgrade))
	mux.HandleFunc("GET /api/v1/passthrough-plugin", s.withAuth(s.handleGetPassthroughPlugin))
	mux.HandleFunc("POST /api/v1/nodes/{nodeName}/hardware-report", s.withAuth(s.handleHardwareReport))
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

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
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
	st, ok := s.deviceStack.GetState(r.Context(), nodeName)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no DeviceStackState recorded for node %q", nodeName))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleListDeviceStacks(w http.ResponseWriter, r *http.Request) {
	if s.deviceStack == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "device stack reconciler is not enabled")
		return
	}
	writeJSON(w, http.StatusOK, s.deviceStack.ListStates(r.Context()))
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
