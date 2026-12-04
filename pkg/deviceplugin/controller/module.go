package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
)

// PluginConfigValidator validates a custom plugin's desired JSON spec before persisting it.
type PluginConfigValidator func(raw json.RawMessage) error

// Options configures the pluggable management-cluster controller module.
type Options struct {
	DesiredStore           DesiredStateStore
	ObservedStore          ObservedStateStore
	PushNotifier           PushNotifier                     // Optional: nil in pure PG pull-sync deployments
	AllowedPluginNamespace string                           // Optional: defaults to "kube-system"
	PluginValidators       map[string]PluginConfigValidator // Optional per-plugin desired-config validators
	Logger                 deviceplugin.Logger
	Clock                  func() time.Time
}

// Module encapsulates management-cluster device-plugin control plane operations
// (validation, desired-state persistence, observed-state querying and out-of-order-safe recording)
// without coupling to any specific HTTP router or PostgreSQL ORM.
type Module struct {
	desired   DesiredStateStore
	observed  ObservedStateStore
	notifier  PushNotifier
	allowedNS string
	logger    deviceplugin.Logger
	clock     func() time.Time
	ready     atomic.Bool

	valMu      sync.RWMutex
	validators map[string]PluginConfigValidator
}

// NewModule validates opts and constructs a pluggable controller Module.
func NewModule(opts Options) (*Module, error) {
	if opts.DesiredStore == nil {
		return nil, errors.New("controller DesiredStore is required")
	}
	if opts.ObservedStore == nil {
		return nil, errors.New("controller ObservedStore is required")
	}
	allowedNS := strings.TrimSpace(opts.AllowedPluginNamespace)
	if allowedNS == "" {
		allowedNS = api.DefaultPluginNamespace
	}
	clock := opts.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	vals := make(map[string]PluginConfigValidator, len(opts.PluginValidators))
	for k, v := range opts.PluginValidators {
		if strings.TrimSpace(k) != "" && v != nil {
			vals[strings.TrimSpace(k)] = v
		}
	}
	m := &Module{
		desired:    opts.DesiredStore,
		observed:   opts.ObservedStore,
		notifier:   opts.PushNotifier,
		allowedNS:  allowedNS,
		logger:     deviceplugin.EnsureLogger(opts.Logger, "[device-plugin-controller]"),
		clock:      clock,
		validators: vals,
	}
	m.ready.Store(true)
	return m, nil
}

// RegisterPluginValidator registers a validation function for custom extension plugin configs.
func (m *Module) RegisterPluginValidator(pluginName string, fn PluginConfigValidator) {
	name := strings.TrimSpace(pluginName)
	if name == "" || fn == nil {
		return
	}
	m.valMu.Lock()
	m.validators[name] = fn
	m.valMu.Unlock()
}

// Name returns the stable module identifier.
func (m *Module) Name() string {
	return "device-plugin-controller"
}

// Start satisfies deviceplugin.Module. Controller operations are request-driven; Start marks
// the module ready and blocks until ctx is cancelled.
func (m *Module) Start(ctx context.Context) error {
	m.ready.Store(true)
	<-ctx.Done()
	return nil
}

// Ready reports whether the controller module is ready to handle calls.
func (m *Module) Ready() bool {
	return m.ready.Load()
}

// Health returns the controller module's health snapshot.
func (m *Module) Health() deviceplugin.HealthStatus {
	return deviceplugin.HealthStatus{
		Module:    m.Name(),
		Healthy:   m.Ready(),
		Ready:     m.Ready(),
		Message:   "ok",
		UpdatedAt: m.clock(),
	}
}

// SetPassthroughBootstrap validates and persists desired default NVIDIA passthrough bootstrap config.
func (m *Module) SetPassthroughBootstrap(ctx context.Context, clusterID string, spec api.PassthroughBootstrapSpec) (string, error) {
	if strings.TrimSpace(clusterID) == "" {
		return "", errors.New("clusterId is required")
	}
	if err := spec.Validate(); err != nil {
		return "", err
	}
	cp := spec
	return m.desired.UpsertClusterConfig(ctx, clusterID, ClusterConfigPatch{
		PassthroughBootstrap: &cp,
	})
}

// SetDeviceStackConfig validates and persists cluster-level heterogeneous device stack profiles.
func (m *Module) SetDeviceStackConfig(ctx context.Context, clusterID string, cfg api.DeviceStackConfig) (string, error) {
	if strings.TrimSpace(clusterID) == "" {
		return "", errors.New("clusterId is required")
	}
	if err := cfg.Validate(m.allowedNS); err != nil {
		return "", err
	}
	cp := cfg
	return m.desired.UpsertClusterConfig(ctx, clusterID, ClusterConfigPatch{
		DeviceStack: &cp,
	})
}

// SetPluginUpgrade validates and persists the desired Volcano vGPU plugin upgrade spec.
// In pull-sync mode, compute-cluster maas-manager picks it up on the next sync tick.
// When PushNotifier is configured, it also dispatches immediately for low-latency/legacy HTTP mode.
func (m *Module) SetPluginUpgrade(ctx context.Context, clusterID string, spec api.PluginUpgradeSpec) (api.PluginUpgradeStatus, error) {
	if strings.TrimSpace(clusterID) == "" {
		return api.PluginUpgradeStatus{}, errors.New("clusterId is required")
	}
	spec.ClusterID = clusterID
	if err := spec.Validate(); err != nil {
		return api.PluginUpgradeStatus{}, err
	}

	cp := spec
	if _, err := m.desired.UpsertClusterConfig(ctx, clusterID, ClusterConfigPatch{
		PluginUpgrade: &cp,
	}); err != nil {
		return api.PluginUpgradeStatus{}, err
	}

	if m.notifier != nil {
		st, err := m.notifier.NotifyPluginUpgrade(ctx, clusterID, spec)
		if err != nil {
			failed := api.PluginUpgradeStatus{
				ClusterID:    clusterID,
				DesiredImage: spec.Image,
				Strategy:     spec.EffectiveStrategy(),
				Phase:        api.PluginPhaseFailed,
				Message:      err.Error(),
				UpdatedAt:    m.clock(),
			}
			_ = m.RecordPluginUpgradeStatus(ctx, failed)
			return failed, err
		}
		if st != nil {
			if st.ClusterID == "" {
				st.ClusterID = clusterID
			}
			if st.UpdatedAt.IsZero() {
				st.UpdatedAt = m.clock()
			}
			_ = m.RecordPluginUpgradeStatus(ctx, *st)
			return *st, nil
		}
	}

	pending := api.PluginUpgradeStatus{
		ClusterID:    clusterID,
		DesiredImage: spec.Image,
		Strategy:     spec.EffectiveStrategy(),
		Phase:        api.PluginPhaseUpgrading,
		Message:      "plugin upgrade desired config persisted; awaiting compute-cluster sync",
		UpdatedAt:    m.clock(),
	}
	_ = m.RecordPluginUpgradeStatus(ctx, pending)
	return pending, nil
}

// SubmitNodeGPUModeSwitch validates a node GPU mode switch request, assigns a unique TaskID
// if omitted, persists the desired task for compute-cluster pull-sync, and records initial Pending status.
func (m *Module) SubmitNodeGPUModeSwitch(ctx context.Context, clusterID string, req api.SwitchRequest) (api.SwitchStatus, error) {
	if strings.TrimSpace(clusterID) == "" {
		return api.SwitchStatus{}, errors.New("clusterId is required")
	}
	req.ClusterID = clusterID
	if err := req.Validate(); err != nil {
		return api.SwitchStatus{}, err
	}
	if strings.TrimSpace(req.TaskID) == "" {
		req.TaskID = newTaskUUID()
	}

	if _, err := m.desired.UpsertNodeSwitchTask(ctx, clusterID, req); err != nil {
		return api.SwitchStatus{}, err
	}

	if m.notifier != nil {
		st, err := m.notifier.NotifyNodeSwitch(ctx, clusterID, req)
		if err != nil {
			failed := api.SwitchStatus{
				TaskID:     req.TaskID,
				ClusterID:  clusterID,
				NodeName:   req.NodeName,
				TargetMode: req.TargetMode,
				Phase:      api.PhaseFailed,
				Reason:     api.ReasonDispatchFailed,
				Message:    err.Error(),
				UpdatedAt:  m.clock(),
			}
			_ = m.observed.SaveNodeSwitchStatus(ctx, failed)
			return failed, err
		}
		if st != nil {
			if st.ClusterID == "" {
				st.ClusterID = clusterID
			}
			if st.NodeName == "" {
				st.NodeName = req.NodeName
			}
			if st.TaskID == "" {
				st.TaskID = req.TaskID
			}
			if st.UpdatedAt.IsZero() {
				st.UpdatedAt = m.clock()
			}
			_ = m.observed.SaveDispatchedNodeSwitchStatus(ctx, *st)
			return *st, nil
		}
	}

	pending := api.SwitchStatus{
		TaskID:     req.TaskID,
		ClusterID:  clusterID,
		NodeName:   req.NodeName,
		TargetMode: req.TargetMode,
		Phase:      api.PhasePending,
		Message:    "switch task persisted; awaiting compute-cluster sync",
		UpdatedAt:  m.clock(),
	}
	_ = m.observed.SaveDispatchedNodeSwitchStatus(ctx, pending)
	return pending, nil
}

// DeleteNodeGPUModeTask removes a node's desired switch task from the store.
func (m *Module) DeleteNodeGPUModeTask(ctx context.Context, clusterID, nodeName string) error {
	if strings.TrimSpace(clusterID) == "" || strings.TrimSpace(nodeName) == "" {
		return errors.New("clusterId and nodeName are required")
	}
	return m.desired.DeleteNodeSwitchTask(ctx, clusterID, nodeName)
}

// GetClusterDesiredState retrieves the complete desired state snapshot for clusterID.
func (m *Module) GetClusterDesiredState(ctx context.Context, clusterID string) (*api.ClusterDesiredState, error) {
	if strings.TrimSpace(clusterID) == "" {
		return nil, errors.New("clusterId is required")
	}
	return m.desired.GetClusterDesiredState(ctx, clusterID)
}

// RecordNodeSwitchStatus validates and stores a node GPU mode switch status report.
func (m *Module) RecordNodeSwitchStatus(ctx context.Context, status api.SwitchStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in switch status")
	}
	if strings.TrimSpace(status.NodeName) == "" {
		return errors.New("nodeName is required in switch status")
	}
	if !status.Phase.IsValid() {
		return fmt.Errorf("invalid phase %q in switch status", status.Phase)
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = m.clock()
	}
	return m.observed.SaveNodeSwitchStatus(ctx, status)
}

// RecordPluginUpgradeStatus validates and stores a cluster plugin upgrade status report.
func (m *Module) RecordPluginUpgradeStatus(ctx context.Context, status api.PluginUpgradeStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in plugin upgrade status")
	}
	if !status.Phase.IsValid() {
		return fmt.Errorf("invalid plugin upgrade phase %q", status.Phase)
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = m.clock()
	}
	cp := status
	return m.observed.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:     status.ClusterID,
		PluginUpgrade: &cp,
		UpdatedAt:     status.UpdatedAt,
	})
}

// RecordPassthroughBootstrapStatus validates and stores a cluster passthrough bootstrap status report.
func (m *Module) RecordPassthroughBootstrapStatus(ctx context.Context, status api.PassthroughBootstrapStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in passthrough bootstrap status")
	}
	if !status.Phase.IsValid() {
		return fmt.Errorf("invalid passthrough bootstrap phase %q", status.Phase)
	}
	cp := status
	return m.observed.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID:            status.ClusterID,
		PassthroughBootstrap: &cp,
		UpdatedAt:            status.UpdatedAt,
	})
}

// RecordNodeDeviceStackStatus validates and stores a node heterogeneous device stack status report.
func (m *Module) RecordNodeDeviceStackStatus(ctx context.Context, status api.NodeDeviceStackStatus) error {
	if strings.TrimSpace(status.ClusterID) == "" {
		return errors.New("clusterId is required in device stack status")
	}
	if strings.TrimSpace(status.NodeName) == "" {
		return errors.New("nodeName is required in device stack status")
	}
	if status.UpdatedAt.IsZero() {
		status.UpdatedAt = m.clock()
	}
	return m.observed.SaveNodeDeviceStack(ctx, status)
}

// GetClusterObserved retrieves the aggregated cluster-level observed state.
func (m *Module) GetClusterObserved(ctx context.Context, clusterID string) (*api.ClusterObservedStatus, error) {
	return m.observed.GetClusterObserved(ctx, clusterID)
}

// GetNodeSwitchStatus retrieves the latest switch status for a single node.
func (m *Module) GetNodeSwitchStatus(ctx context.Context, clusterID, nodeName string) (*api.SwitchStatus, error) {
	return m.observed.GetNodeSwitchStatus(ctx, clusterID, nodeName)
}

// ListNodeSwitchStatuses returns all recorded switch statuses for clusterID.
func (m *Module) ListNodeSwitchStatuses(ctx context.Context, clusterID string) ([]api.SwitchStatus, error) {
	return m.observed.ListNodeSwitchStatuses(ctx, clusterID)
}

// GetPluginUpgradeStatus returns the latest plugin upgrade status for clusterID.
func (m *Module) GetPluginUpgradeStatus(ctx context.Context, clusterID string) (*api.PluginUpgradeStatus, error) {
	obs, err := m.observed.GetClusterObserved(ctx, clusterID)
	if err != nil || obs == nil || obs.PluginUpgrade == nil {
		return nil, err
	}
	cp := *obs.PluginUpgrade
	return &cp, nil
}

// GetPassthroughBootstrapStatus returns the latest passthrough bootstrap status for clusterID,
// falling back to PushNotifier.FetchPassthroughBootstrap on cache miss if configured.
func (m *Module) GetPassthroughBootstrapStatus(ctx context.Context, clusterID string) (*api.PassthroughBootstrapStatus, error) {
	obs, err := m.observed.GetClusterObserved(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	if obs != nil && obs.PassthroughBootstrap != nil {
		cp := *obs.PassthroughBootstrap
		return &cp, nil
	}
	if m.notifier == nil {
		return nil, nil
	}
	st, err := m.notifier.FetchPassthroughBootstrap(ctx, clusterID)
	if err != nil || st == nil || !st.Phase.IsValid() {
		return nil, err
	}
	if st.ClusterID == "" {
		st.ClusterID = clusterID
	}
	_ = m.RecordPassthroughBootstrapStatus(ctx, *st)
	obs, err = m.observed.GetClusterObserved(ctx, clusterID)
	if err != nil || obs == nil || obs.PassthroughBootstrap == nil {
		return nil, err
	}
	cp := *obs.PassthroughBootstrap
	return &cp, nil
}

// GetNodeDeviceStack returns the observed device stack status for a single node.
func (m *Module) GetNodeDeviceStack(ctx context.Context, clusterID, nodeName string) (*api.NodeDeviceStackStatus, error) {
	return m.observed.GetNodeDeviceStack(ctx, clusterID, nodeName)
}

// ListNodeDeviceStacks returns all observed node device stack statuses for clusterID.
func (m *Module) ListNodeDeviceStacks(ctx context.Context, clusterID string) ([]api.NodeDeviceStackStatus, error) {
	return m.observed.ListNodeDeviceStacks(ctx, clusterID)
}

// SetPluginConfig validates (via registered PluginConfigValidator if any) and persists a
// custom extension plugin's desired configuration into ClusterDesiredState.Extensions[pluginName].
// spec may be a json.RawMessage, []byte of JSON, or any JSON-marshalable Go struct.
func (m *Module) SetPluginConfig(ctx context.Context, clusterID, pluginName string, spec any) (string, error) {
	if strings.TrimSpace(clusterID) == "" {
		return "", errors.New("clusterId is required")
	}
	name := strings.TrimSpace(pluginName)
	if name == "" {
		return "", errors.New("pluginName is required")
	}

	var raw json.RawMessage
	switch v := spec.(type) {
	case json.RawMessage:
		raw = append(json.RawMessage(nil), v...)
	case []byte:
		raw = append(json.RawMessage(nil), v...)
	default:
		b, err := json.Marshal(spec)
		if err != nil {
			return "", fmt.Errorf("marshal plugin %q config: %w", name, err)
		}
		raw = b
	}
	if len(raw) == 0 || !json.Valid(raw) {
		return "", fmt.Errorf("plugin %q config must be valid JSON", name)
	}

	m.valMu.RLock()
	validator := m.validators[name]
	m.valMu.RUnlock()
	if validator != nil {
		if err := validator(raw); err != nil {
			return "", fmt.Errorf("validate plugin %q config: %w", name, err)
		}
	}

	return m.desired.UpsertClusterConfig(ctx, clusterID, ClusterConfigPatch{
		Extensions: map[string]json.RawMessage{name: raw},
	})
}

// RecordPluginStatus validates and records a generic observed status emitted by a custom Manager Plugin.
func (m *Module) RecordPluginStatus(ctx context.Context, record api.PluginStatusRecord) error {
	if strings.TrimSpace(record.ClusterID) == "" {
		return errors.New("clusterId is required in plugin status")
	}
	if strings.TrimSpace(record.PluginName) == "" {
		return errors.New("pluginName is required in plugin status")
	}
	if len(record.Payload) > 0 && !json.Valid(record.Payload) {
		return fmt.Errorf("plugin %q status payload is not valid JSON", record.PluginName)
	}
	if record.UpdatedAt.IsZero() {
		record.UpdatedAt = m.clock()
	}
	return m.observed.SaveClusterObserved(ctx, api.ClusterObservedStatus{
		ClusterID: record.ClusterID,
		Extensions: map[string]json.RawMessage{
			record.StorageKey(): append(json.RawMessage(nil), record.Payload...),
		},
		UpdatedAt: record.UpdatedAt,
	})
}

// GetPluginStatus retrieves the latest observed JSON payload recorded for (pluginName, entityKey).
func (m *Module) GetPluginStatus(ctx context.Context, clusterID, pluginName, entityKey string) (json.RawMessage, error) {
	obs, err := m.observed.GetClusterObserved(ctx, clusterID)
	if err != nil || obs == nil || len(obs.Extensions) == 0 {
		return nil, err
	}
	key := (api.PluginStatusRecord{PluginName: pluginName, EntityKey: entityKey}).StorageKey()
	raw, ok := obs.Extensions[key]
	if !ok {
		return nil, nil
	}
	return append(json.RawMessage(nil), raw...), nil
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
