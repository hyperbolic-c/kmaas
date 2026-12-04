package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// PassthroughBootstrapSpec defines the desired cluster-level auto-bootstrap settings
// for the default NVIDIA passthrough device plugin.
type PassthroughBootstrapSpec struct {
	Enabled          bool              `json:"enabled"`
	Image            string            `json:"image,omitempty"`
	RuntimeClassName string            `json:"runtimeClassName,omitempty"`
	NodeSelector     map[string]string `json:"nodeSelector,omitempty"`
	FailOnInitError  *bool             `json:"failOnInitError,omitempty"`
}

// Validate checks that nodeSelector entries are valid Kubernetes labels.
func (s PassthroughBootstrapSpec) Validate() error {
	for k, v := range s.NodeSelector {
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return fmt.Errorf("invalid passthrough nodeSelector key %q: %s", k, strings.Join(errs, "; "))
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return fmt.Errorf("invalid passthrough nodeSelector value %q for key %q: %s", v, k, strings.Join(errs, "; "))
		}
	}
	return nil
}

// ClusterDesiredState is the declarative configuration snapshot for a single compute cluster.
// In the pull-sync framework model, maas-controller writes this state to PostgreSQL and
// compute-cluster maas-manager pulls it periodically to converge Kubernetes workloads.
type ClusterDesiredState struct {
	ClusterID            string                     `json:"clusterId"`
	Revision             string                     `json:"revision,omitempty"`
	UpdatedAt            time.Time                  `json:"updatedAt,omitempty"`
	PassthroughBootstrap *PassthroughBootstrapSpec  `json:"passthroughBootstrap,omitempty"`
	PluginUpgrade        *PluginUpgradeSpec         `json:"pluginUpgrade,omitempty"`
	DeviceStack          *DeviceStackConfig         `json:"deviceStack,omitempty"`
	NodeGPUModeTasks     []SwitchRequest            `json:"nodeGpuModeTasks,omitempty"`
	// Extensions carries per-plugin desired configurations keyed by plugin name so new
	// device-plugin reconciliation mechanisms can be added without modifying core structs or PG schemas.
	Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
}

// Validate checks all populated sections of ClusterDesiredState.
func (s ClusterDesiredState) Validate(allowedPluginNamespace ...string) error {
	if strings.TrimSpace(s.ClusterID) == "" {
		return errors.New("clusterId is required")
	}
	if s.PassthroughBootstrap != nil {
		if err := s.PassthroughBootstrap.Validate(); err != nil {
			return fmt.Errorf("passthroughBootstrap: %w", err)
		}
	}
	if s.PluginUpgrade != nil {
		if err := s.PluginUpgrade.Validate(); err != nil {
			return fmt.Errorf("pluginUpgrade: %w", err)
		}
	}
	if s.DeviceStack != nil {
		if err := s.DeviceStack.Validate(allowedPluginNamespace...); err != nil {
			return fmt.Errorf("deviceStack: %w", err)
		}
	}
	seenNodes := make(map[string]struct{}, len(s.NodeGPUModeTasks))
	for i, task := range s.NodeGPUModeTasks {
		if err := task.Validate(); err != nil {
			return fmt.Errorf("nodeGpuModeTasks[%d]: %w", i, err)
		}
		if _, dup := seenNodes[task.NodeName]; dup {
			return fmt.Errorf("duplicate nodeGpuModeTasks entry for node %q", task.NodeName)
		}
		seenNodes[task.NodeName] = struct{}{}
	}
	for name, raw := range s.Extensions {
		if strings.TrimSpace(name) == "" {
			return errors.New("extensions key must not be empty")
		}
		if len(raw) > 0 && !json.Valid(raw) {
			return fmt.Errorf("extensions[%q] contains invalid JSON", name)
		}
	}
	return nil
}

// ComputeRevision returns a deterministic content-based digest covering all desired specs.
func (s ClusterDesiredState) ComputeRevision() string {
	tasks := append([]SwitchRequest(nil), s.NodeGPUModeTasks...)
	sort.Slice(tasks, func(i, j int) bool {
		return tasks[i].NodeName < tasks[j].NodeName
	})
	canonical := struct {
		ClusterID            string                     `json:"clusterId"`
		PassthroughBootstrap *PassthroughBootstrapSpec  `json:"passthroughBootstrap,omitempty"`
		PluginUpgrade        *PluginUpgradeSpec         `json:"pluginUpgrade,omitempty"`
		DeviceStack          *DeviceStackConfig         `json:"deviceStack,omitempty"`
		NodeGPUModeTasks     []SwitchRequest            `json:"nodeGpuModeTasks,omitempty"`
		Extensions           map[string]json.RawMessage `json:"extensions,omitempty"`
	}{
		ClusterID:            s.ClusterID,
		PassthroughBootstrap: s.PassthroughBootstrap,
		PluginUpgrade:        s.PluginUpgrade,
		DeviceStack:          s.DeviceStack,
		NodeGPUModeTasks:     tasks,
		Extensions:           s.Extensions,
	}
	raw, _ := json.Marshal(canonical)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:12])
}

// ClusterObservedStatus aggregates cluster-level observed device-plugin states reported by maas-manager.
type ClusterObservedStatus struct {
	ClusterID            string                      `json:"clusterId"`
	ObservedRevision     string                      `json:"observedRevision,omitempty"`
	PassthroughBootstrap *PassthroughBootstrapStatus `json:"passthroughBootstrap,omitempty"`
	PluginUpgrade        *PluginUpgradeStatus        `json:"pluginUpgrade,omitempty"`
	// Extensions stores arbitrary observed status snapshots emitted by registered custom Plugins,
	// keyed by pluginName (cluster-scoped) or "pluginName/entityKey" (entity-scoped).
	Extensions map[string]json.RawMessage `json:"extensions,omitempty"`
	UpdatedAt  time.Time                  `json:"updatedAt"`
}

// PluginStatusRecord is the generic status envelope emitted by any registered Manager Plugin.
type PluginStatusRecord struct {
	ClusterID  string          `json:"clusterId"`
	PluginName string          `json:"pluginName"`
	EntityKey  string          `json:"entityKey,omitempty"`
	Payload    json.RawMessage `json:"payload"`
	UpdatedAt  time.Time       `json:"updatedAt"`
}

// StorageKey returns the canonical map key for indexing a PluginStatusRecord inside Extensions.
func (r PluginStatusRecord) StorageKey() string {
	if strings.TrimSpace(r.EntityKey) == "" {
		return strings.TrimSpace(r.PluginName)
	}
	return strings.TrimSpace(r.PluginName) + "/" + strings.TrimSpace(r.EntityKey)
}

// DeviceStackComponentStatus is the transport/storage-neutral representation of a component's state on a node.
type DeviceStackComponentStatus struct {
	Name               string     `json:"name"`
	Profile            string     `json:"profile"`
	Kind               string     `json:"kind"`
	Namespace          string     `json:"namespace"`
	ResourceName       string     `json:"resourceName"`
	Image              string     `json:"image,omitempty"`
	Phase              string     `json:"phase"`
	ManagedByMaas      bool       `json:"managedByMaas"`
	ReadyOnNode        bool       `json:"readyOnNode"`
	PodName            string     `json:"podName,omitempty"`
	Reason             string     `json:"reason,omitempty"`
	Message            string     `json:"message,omitempty"`
	LastTransitionTime *time.Time `json:"lastTransitionTime,omitempty"`
}

// NodeDeviceStackStatus is the storage/transport-neutral representation of a node's
// reconciled heterogeneous device stack state (mirroring DeviceStackState CRD into PG).
type NodeDeviceStackStatus struct {
	ClusterID          string                       `json:"clusterId,omitempty"`
	NodeName           string                       `json:"nodeName"`
	Phase              string                       `json:"phase,omitempty"`
	ConfigHash         string                       `json:"configHash,omitempty"`
	ObservedGeneration int64                        `json:"observedGeneration,omitempty"`
	Hardware           *NodeHardwareReport          `json:"hardware,omitempty"`
	MatchedProfiles    []string                     `json:"matchedProfiles,omitempty"`
	ProfilesSummary    string                       `json:"profilesSummary,omitempty"`
	ComponentsSummary  string                       `json:"componentsSummary,omitempty"`
	Components         []DeviceStackComponentStatus `json:"components,omitempty"`
	Message            string                       `json:"message,omitempty"`
	UpdatedAt          time.Time                    `json:"updatedAt"`
}
