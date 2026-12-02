package controller

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/sangfor/maas/pkg/api"
)

const maxRequestBodyBytes = 1 << 20 // 1 MiB

// ServerConfig configures the maas-controller HTTP API server.
type ServerConfig struct {
	AuthToken string
}

// Server exposes the maas-controller REST API.
type Server struct {
	service *Service
	cfg     ServerConfig
}

// NewServer constructs a controller HTTP Server.
func NewServer(service *Service, cfg ServerConfig) *Server {
	return &Server{
		service: service,
		cfg:     cfg,
	}
}

// Handler returns the configured http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("POST /api/v1/clusters", s.withAdminAuth(s.handleRegisterCluster))
	mux.HandleFunc("GET /api/v1/clusters", s.withAdminAuth(s.handleListClusters))
	mux.HandleFunc("POST /api/v1/clusters/{clusterId}/nodes/{nodeName}/gpu-mode", s.withAdminAuth(s.handleSwitchNodeGPUMode))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/nodes/{nodeName}/gpu-mode", s.withAdminAuth(s.handleGetNodeGPUMode))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/gpu-mode", s.withAdminAuth(s.handleListClusterGPUModes))
	mux.HandleFunc("POST /api/v1/clusters/{clusterId}/plugin-upgrade", s.withAdminAuth(s.handleUpgradeClusterPlugin))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/plugin-upgrade", s.withAdminAuth(s.handleGetClusterPluginUpgrade))
	mux.HandleFunc("GET /api/v1/clusters/{clusterId}/passthrough-plugin", s.withAdminAuth(s.handleGetClusterPassthroughPlugin))
	// Callback endpoints authenticate per-cluster using the registered cluster's AuthToken.
	mux.HandleFunc("POST /api/v1/callbacks/node-gpu-mode", s.handleCallback)
	mux.HandleFunc("POST /api/v1/callbacks/plugin-upgrade", s.handlePluginUpgradeCallback)
	mux.HandleFunc("POST /api/v1/callbacks/passthrough-plugin", s.handlePassthroughBootstrapCallback)
	return mux
}

func (s *Server) withAdminAuth(next http.HandlerFunc) http.HandlerFunc {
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

func (s *Server) handleRegisterCluster(w http.ResponseWriter, r *http.Request) {
	var reg api.ClusterRegistration
	if err := decodeJSONStrict(w, r, &reg); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if err := s.service.RegisterCluster(reg); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	reg.AuthToken = ""
	writeJSON(w, http.StatusCreated, reg)
}

func (s *Server) handleListClusters(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.service.ListClusters())
}

func (s *Server) handleSwitchNodeGPUMode(w http.ResponseWriter, r *http.Request) {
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

	status, err := s.service.SwitchNodeGPUMode(r.Context(), clusterID, req)
	if err != nil {
		if errors.Is(err, ErrClusterNotFound) {
			writeJSONError(w, http.StatusNotFound, err.Error())
			return
		}
		if status.Phase == api.PhaseFailed {
			writeJSON(w, http.StatusBadGateway, status)
			return
		}
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, status)
}

func (s *Server) handleGetNodeGPUMode(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	nodeName := r.PathValue("nodeName")
	status, ok := s.service.GetNodeStatus(clusterID, nodeName)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no status recorded for %s/%s", clusterID, nodeName))
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleListClusterGPUModes(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	writeJSON(w, http.StatusOK, s.service.ListNodeStatuses(clusterID))
}

func (s *Server) handleCallback(w http.ResponseWriter, r *http.Request) {
	var status api.SwitchStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := s.service.AuthenticateCallback(status.ClusterID, r.Header.Get("Authorization"), s.cfg.AuthToken); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := s.service.HandleCallback(status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (s *Server) handleUpgradeClusterPlugin(w http.ResponseWriter, r *http.Request) {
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

	st, err := s.service.UpgradeClusterPlugin(r.Context(), clusterID, spec)
	if err != nil {
		if errors.Is(err, ErrClusterNotFound) {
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

func (s *Server) handleGetClusterPluginUpgrade(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	st, ok := s.service.GetClusterPluginUpgradeStatus(clusterID)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no plugin upgrade status recorded for cluster %q", clusterID))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handlePluginUpgradeCallback(w http.ResponseWriter, r *http.Request) {
	var status api.PluginUpgradeStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := s.service.AuthenticateCallback(status.ClusterID, r.Header.Get("Authorization"), s.cfg.AuthToken); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := s.service.HandlePluginUpgradeCallback(status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

func (s *Server) handleGetClusterPassthroughPlugin(w http.ResponseWriter, r *http.Request) {
	clusterID := r.PathValue("clusterId")
	st, ok := s.service.GetClusterPassthroughBootstrapStatus(r.Context(), clusterID)
	if !ok {
		writeJSONError(w, http.StatusNotFound, fmt.Sprintf("no passthrough plugin bootstrap status recorded for cluster %q", clusterID))
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handlePassthroughBootstrapCallback(w http.ResponseWriter, r *http.Request) {
	var status api.PassthroughBootstrapStatus
	if err := decodeJSONStrict(w, r, &status); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))
		return
	}
	if strings.TrimSpace(status.ClusterID) == "" {
		writeJSONError(w, http.StatusBadRequest, "clusterId is required in callback")
		return
	}
	if err := s.service.AuthenticateCallback(status.ClusterID, r.Header.Get("Authorization"), s.cfg.AuthToken); err != nil {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if err := s.service.HandlePassthroughBootstrapCallback(status); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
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
