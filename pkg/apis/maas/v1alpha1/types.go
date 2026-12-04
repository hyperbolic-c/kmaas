package v1alpha1

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/sangfor/maas/pkg/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	GroupName            = "maas.sangfor.com"
	Version              = "v1alpha1"
	DeviceStackStateKind = "DeviceStackState"
	DeviceStackStatePlur = "devicestackstates"
	DefaultCRDNamespace  = "maas-system"
)

// DeviceStackStateGVR is the GroupVersionResource for DeviceStackState CRD objects.
var DeviceStackStateGVR = schema.GroupVersionResource{
	Group:    GroupName,
	Version:  Version,
	Resource: DeviceStackStatePlur,
}

// DeviceStackStateGVK is the GroupVersionKind for DeviceStackState CRD objects.
var DeviceStackStateGVK = schema.GroupVersionKind{
	Group:   GroupName,
	Version: Version,
	Kind:    DeviceStackStateKind,
}

// DeviceStackPhase summarizes the overall reconciliation state of a node's device stack.
type DeviceStackPhase string

const (
	DeviceStackPhasePending     DeviceStackPhase = "Pending"
	DeviceStackPhaseReconciling DeviceStackPhase = "Reconciling"
	DeviceStackPhaseReady       DeviceStackPhase = "Ready"
	DeviceStackPhaseDegraded    DeviceStackPhase = "Degraded"
	DeviceStackPhaseUnsupported DeviceStackPhase = "Unsupported"
	DeviceStackPhaseFailed      DeviceStackPhase = "Failed"
)

// ComponentPhase represents the installation/readiness state of a single device stack component.
type ComponentPhase string

const (
	ComponentPhasePending    ComponentPhase = "Pending"
	ComponentPhaseInstalling ComponentPhase = "Installing"
	ComponentPhaseReady      ComponentPhase = "Ready"
	ComponentPhaseSkipped    ComponentPhase = "Skipped"
	ComponentPhaseFailed     ComponentPhase = "Failed"
)

// DeviceStackState is the CRD representing a node's discovered accelerator hardware,
// matched device stack profiles, and component reconciliation status.
type DeviceStackState struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DeviceStackStateSpec   `json:"spec,omitempty"`
	Status DeviceStackStateStatus `json:"status,omitempty"`
}

// DeviceStackStateSpec declares the desired device stack profiles for a node.
type DeviceStackStateSpec struct {
	NodeName        string   `json:"nodeName"`
	ClusterID       string   `json:"clusterId,omitempty"`
	DesiredProfiles []string `json:"desiredProfiles,omitempty"`
	ConfigHash      string   `json:"configHash,omitempty"`
}

// DeviceStackStateStatus records observed hardware and component installation state on the node.
type DeviceStackStateStatus struct {
	Phase              DeviceStackPhase        `json:"phase,omitempty"`
	ObservedGeneration int64                   `json:"observedGeneration,omitempty"`
	Hardware           *api.NodeHardwareReport `json:"hardware,omitempty"`
	MatchedProfiles    []string                `json:"matchedProfiles,omitempty"`
	ProfilesSummary    string                  `json:"profilesSummary,omitempty"`
	ComponentsSummary  string                  `json:"componentsSummary,omitempty"`
	Components         []ComponentState        `json:"components,omitempty"`
	Conditions         []metav1.Condition      `json:"conditions,omitempty"`
	LastReconcileTime  *metav1.Time            `json:"lastReconcileTime,omitempty"`
	Message            string                  `json:"message,omitempty"`
}

// ComponentState captures the observed installation status of one managed component on a node.
type ComponentState struct {
	Name               string         `json:"name"`
	Profile            string         `json:"profile"`
	Kind               string         `json:"kind"`
	Namespace          string         `json:"namespace"`
	ResourceName       string         `json:"resourceName"`
	Image              string         `json:"image,omitempty"`
	Phase              ComponentPhase `json:"phase"`
	ManagedByMaas      bool           `json:"managedByMaas"`
	ReadyOnNode        bool           `json:"readyOnNode"`
	PodName            string         `json:"podName,omitempty"`
	Reason             string         `json:"reason,omitempty"`
	Message            string         `json:"message,omitempty"`
	LastTransitionTime *metav1.Time   `json:"lastTransitionTime,omitempty"`
}

// ToUnstructured converts a typed DeviceStackState into an Unstructured object for dynamic.Interface
// while preserving int64 integer types (avoiding float64 precision loss).
func ToUnstructured(obj *DeviceStackState) (*unstructured.Unstructured, error) {
	if obj == nil {
		return nil, fmt.Errorf("DeviceStackState is nil")
	}
	copyObj := *obj
	if copyObj.APIVersion == "" {
		copyObj.APIVersion = GroupName + "/" + Version
	}
	if copyObj.Kind == "" {
		copyObj.Kind = DeviceStackStateKind
	}
	raw, err := json.Marshal(&copyObj)
	if err != nil {
		return nil, fmt.Errorf("marshal DeviceStackState: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("decode DeviceStackState map: %w", err)
	}
	normalized, err := normalizeUnstructuredNumbers(m)
	if err != nil {
		return nil, fmt.Errorf("normalize DeviceStackState numbers: %w", err)
	}
	return &unstructured.Unstructured{Object: normalized.(map[string]any)}, nil
}

func normalizeUnstructuredNumbers(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			nv, err := normalizeUnstructuredNumbers(val)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			nv, err := normalizeUnstructuredNumbers(val)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	case json.Number:
		if i64, err := strconv.ParseInt(x.String(), 10, 64); err == nil {
			return i64, nil
		}
		f64, err := x.Float64()
		if err != nil {
			return nil, err
		}
		return f64, nil
	default:
		return v, nil
	}
}

// FromUnstructured converts an Unstructured CRD object into a typed DeviceStackState.
func FromUnstructured(u *unstructured.Unstructured) (*DeviceStackState, error) {
	if u == nil {
		return nil, fmt.Errorf("unstructured DeviceStackState is nil")
	}
	raw, err := json.Marshal(u.Object)
	if err != nil {
		return nil, fmt.Errorf("marshal unstructured DeviceStackState: %w", err)
	}
	var out DeviceStackState
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("unmarshal DeviceStackState: %w", err)
	}
	return &out, nil
}

// ToNodeDeviceStackStatus converts a DeviceStackState CRD into a storage-neutral NodeDeviceStackStatus
// suitable for reporting to PostgreSQL or host framework status sinks.
func (s *DeviceStackState) ToNodeDeviceStackStatus() api.NodeDeviceStackStatus {
	if s == nil {
		return api.NodeDeviceStackStatus{}
	}
	out := api.NodeDeviceStackStatus{
		ClusterID:          s.Spec.ClusterID,
		NodeName:           s.Spec.NodeName,
		Phase:              string(s.Status.Phase),
		ConfigHash:         s.Spec.ConfigHash,
		ObservedGeneration: s.Status.ObservedGeneration,
		ProfilesSummary:    s.Status.ProfilesSummary,
		ComponentsSummary:  s.Status.ComponentsSummary,
		Message:            s.Status.Message,
	}
	if out.NodeName == "" {
		out.NodeName = s.Name
	}
	if s.Status.Hardware != nil {
		hwCopy := *s.Status.Hardware
		out.Hardware = &hwCopy
	}
	if len(s.Status.MatchedProfiles) > 0 {
		out.MatchedProfiles = append([]string(nil), s.Status.MatchedProfiles...)
	}
	if len(s.Status.Components) > 0 {
		out.Components = make([]api.DeviceStackComponentStatus, len(s.Status.Components))
		for i, c := range s.Status.Components {
			var trans *time.Time
			if c.LastTransitionTime != nil {
				t := c.LastTransitionTime.Time.UTC()
				trans = &t
			}
			out.Components[i] = api.DeviceStackComponentStatus{
				Name:               c.Name,
				Profile:            c.Profile,
				Kind:               c.Kind,
				Namespace:          c.Namespace,
				ResourceName:       c.ResourceName,
				Image:              c.Image,
				Phase:              string(c.Phase),
				ManagedByMaas:      c.ManagedByMaas,
				ReadyOnNode:        c.ReadyOnNode,
				PodName:            c.PodName,
				Reason:             c.Reason,
				Message:            c.Message,
				LastTransitionTime: trans,
			}
		}
	}
	if s.Status.LastReconcileTime != nil {
		out.UpdatedAt = s.Status.LastReconcileTime.Time.UTC()
	} else {
		out.UpdatedAt = time.Now().UTC()
	}
	return out
}
