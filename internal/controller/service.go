package controller

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

// ErrClusterNotFound is returned when targeting an unregistered compute cluster.
var ErrClusterNotFound = errors.New("cluster not found")

// ErrCallbackUnauthorized is returned when a callback fails per-cluster authentication.
var ErrCallbackUnauthorized = errors.New("callback unauthorized")

// Service orchestrates cluster registration, config dispatch, and callback status aggregation.
type Service struct {
	store      Store
	dispatcher Dispatcher
}

// NewService constructs a controller Service.
func NewService(store Store, dispatcher Dispatcher) *Service {
	return &Service{
		store:      store,
		dispatcher: dispatcher,
	}
}

// RegisterCluster validates and stores a compute cluster's maas-manager endpoint.
func (s *Service) RegisterCluster(reg api.ClusterRegistration) error {
	if err := reg.Validate(); err != nil {
		return err
	}
	s.store.SaveCluster(reg)
	return nil
}

// ListClusters returns all registered clusters with their AuthToken redacted.
func (s *Service) ListClusters() []api.ClusterRegistration {
	clusters := s.store.ListClusters()
	for i := range clusters {
		clusters[i].AuthToken = ""
	}
	return clusters
}

// SwitchNodeGPUMode validates a switch request, dispatches it to the cluster's maas-manager,
// and records the resulting status.
func (s *Service) SwitchNodeGPUMode(ctx context.Context, clusterID string, req api.SwitchRequest) (api.SwitchStatus, error) {
	req.ClusterID = clusterID
	if err := req.Validate(); err != nil {
		return api.SwitchStatus{}, err
	}

	cluster, ok := s.store.GetCluster(clusterID)
	if !ok {
		return api.SwitchStatus{}, fmt.Errorf("%w: %s", ErrClusterNotFound, clusterID)
	}

	if strings.TrimSpace(req.TaskID) == "" {
		req.TaskID = newTaskUUID()
	}

	status, err := s.dispatcher.Dispatch(ctx, cluster, req)
	if err != nil {
		failed := api.SwitchStatus{
			TaskID:     req.TaskID,
			ClusterID:  clusterID,
			NodeName:   req.NodeName,
			TargetMode: req.TargetMode,
			Phase:      api.PhaseFailed,
			Reason:     api.ReasonDispatchFailed,
			Message:    err.Error(),
			UpdatedAt:  time.Now().UTC(),
		}
		s.store.SaveStatus(failed)
		return failed, err
	}

	if status.ClusterID == "" {
		status.ClusterID = clusterID
	}
	if status.NodeName == "" {
		status.NodeName = req.NodeName
	}
	if status.TaskID == "" {
		status.TaskID = req.TaskID
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}

	s.store.SaveDispatchedStatus(status)
	return status, nil
}

// AuthenticateCallback validates that clusterID is registered and that the provided
// Authorization header matches that cluster's registered AuthToken (or fallbackToken
// only when the cluster has no per-cluster AuthToken).
func (s *Service) AuthenticateCallback(clusterID, authHeader, fallbackToken string) error {
	cluster, ok := s.store.GetCluster(clusterID)
	if !ok {
		return ErrCallbackUnauthorized
	}

	expectedToken := cluster.AuthToken
	if expectedToken == "" {
		expectedToken = fallbackToken
	}
	if expectedToken == "" {
		return nil
	}

	want := "Bearer " + expectedToken
	if subtle.ConstantTimeCompare([]byte(authHeader), []byte(want)) != 1 {
		return ErrCallbackUnauthorized
	}
	return nil
}

// HandleCallback validates and records a status update reported by a maas-manager.
func (s *Service) HandleCallback(status api.SwitchStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in callback")
	}
	if strings.TrimSpace(status.NodeName) == "" {
		return errors.New("nodeName is required in callback")
	}
	if !status.Phase.IsValid() {
		return fmt.Errorf("invalid phase %q in callback", status.Phase)
	}
	if _, ok := s.store.GetCluster(status.ClusterID); !ok {
		return fmt.Errorf("%w: %s", ErrClusterNotFound, status.ClusterID)
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}
	s.store.SaveStatus(status)
	return nil
}

// GetNodeStatus returns the latest known switch status for a cluster/node.
func (s *Service) GetNodeStatus(clusterID, nodeName string) (api.SwitchStatus, bool) {
	return s.store.GetStatus(clusterID, nodeName)
}

// ListNodeStatuses returns all recorded node switch statuses for clusterID.
func (s *Service) ListNodeStatuses(clusterID string) []api.SwitchStatus {
	return s.store.ListStatuses(clusterID)
}

func newTaskUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	)
}

// UpgradeClusterPlugin validates a cluster-level plugin upgrade spec and dispatches it to maas-manager.
func (s *Service) UpgradeClusterPlugin(
	ctx context.Context,
	clusterID string,
	spec api.PluginUpgradeSpec,
) (api.PluginUpgradeStatus, error) {
	spec.ClusterID = clusterID
	if err := spec.Validate(); err != nil {
		return api.PluginUpgradeStatus{}, err
	}

	cluster, ok := s.store.GetCluster(clusterID)
	if !ok {
		return api.PluginUpgradeStatus{}, fmt.Errorf("%w: %s", ErrClusterNotFound, clusterID)
	}

	st, err := s.dispatcher.DispatchPluginUpgrade(ctx, cluster, spec)
	if err != nil {
		failed := api.PluginUpgradeStatus{
			ClusterID:    clusterID,
			DesiredImage: spec.Image,
			Strategy:     spec.EffectiveStrategy(),
			Phase:        api.PluginPhaseFailed,
			Message:      err.Error(),
			UpdatedAt:    time.Now().UTC(),
		}
		s.store.SavePluginUpgradeStatus(failed)
		return failed, err
	}

	if st.ClusterID == "" {
		st.ClusterID = clusterID
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	s.store.SavePluginUpgradeStatus(st)
	return st, nil
}

// HandlePluginUpgradeCallback validates and stores a cluster plugin upgrade status callback.
func (s *Service) HandlePluginUpgradeCallback(status api.PluginUpgradeStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in plugin upgrade callback")
	}
	if !status.Phase.IsValid() {
		return fmt.Errorf("invalid plugin upgrade phase %q", status.Phase)
	}
	if _, ok := s.store.GetCluster(status.ClusterID); !ok {
		return fmt.Errorf("%w: %s", ErrClusterNotFound, status.ClusterID)
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = time.Now().UTC()
	}
	s.store.SavePluginUpgradeStatus(status)
	return nil
}

// GetClusterPluginUpgradeStatus returns the latest plugin upgrade status for clusterID.
func (s *Service) GetClusterPluginUpgradeStatus(clusterID string) (api.PluginUpgradeStatus, bool) {
	return s.store.GetPluginUpgradeStatus(clusterID)
}
