package v1alpha1

import (
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDeviceStackStateUnstructuredRoundTrip(t *testing.T) {
	now := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	orig := &DeviceStackState{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "c86-node-1",
			Namespace: DefaultCRDNamespace,
		},
		Spec: DeviceStackStateSpec{
			NodeName:        "c86-node-1",
			ClusterID:       "cluster-1",
			DesiredProfiles: []string{"c86-hygon"},
			ConfigHash:      "abcd1234",
		},
		Status: DeviceStackStateStatus{
			Phase:             DeviceStackPhaseReady,
			ProfilesSummary:   "c86-hygon",
			ComponentsSummary: "1/1",
			MatchedProfiles:   []string{"c86-hygon"},
			Hardware: &api.NodeHardwareReport{
				NodeName: "c86-node-1",
				Arch:     api.CPUArchC86,
				Devices:  []api.AcceleratorDevice{{Vendor: api.VendorHygon, Count: 4}},
			},
			Components: []ComponentState{
				{
					Name:               "hygon-dcu-device-plugin",
					Profile:            "c86-hygon",
					Kind:               "DaemonSet",
					Namespace:          "kube-system",
					ResourceName:       "hygon-dcu-device-plugin",
					Image:              "registry.local/hygon/dcu-device-plugin:v1.0.0",
					Phase:              ComponentPhaseReady,
					ManagedByMaas:      true,
					ReadyOnNode:        true,
					PodName:            "hygon-dcu-device-plugin-abc",
					LastTransitionTime: &now,
				},
			},
			LastReconcileTime: &now,
		},
	}

	u, err := ToUnstructured(orig)
	if err != nil {
		t.Fatalf("ToUnstructured failed: %v", err)
	}
	if u.GetKind() != DeviceStackStateKind || u.GetAPIVersion() != GroupName+"/"+Version {
		t.Fatalf("unexpected GVK: %s %s", u.GetAPIVersion(), u.GetKind())
	}

	got, err := FromUnstructured(u)
	if err != nil {
		t.Fatalf("FromUnstructured failed: %v", err)
	}
	if got.Name != orig.Name || got.Spec.ConfigHash != "abcd1234" || got.Status.Phase != DeviceStackPhaseReady {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
	if len(got.Status.Components) != 1 || !got.Status.Components[0].ReadyOnNode {
		t.Fatalf("unexpected components: %+v", got.Status.Components)
	}

	if _, err := ToUnstructured(nil); err == nil {
		t.Fatalf("expected error on nil DeviceStackState")
	}
	if _, err := FromUnstructured(nil); err == nil {
		t.Fatalf("expected error on nil Unstructured")
	}
}
