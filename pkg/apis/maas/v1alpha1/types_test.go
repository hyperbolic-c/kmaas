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

	// Verify ToUnstructured preserves int64 types (L1).
	orig.Status.ObservedGeneration = (1 << 53) + 5
	uInt, err := ToUnstructured(orig)
	if err != nil {
		t.Fatalf("ToUnstructured big int failed: %v", err)
	}
	statusMap := uInt.Object["status"].(map[string]any)
	obsGen, ok := statusMap["observedGeneration"].(int64)
	if !ok || obsGen != (1<<53)+5 {
		t.Fatalf("expected int64 observedGeneration %d, got %T (%v)", int64((1<<53)+5), statusMap["observedGeneration"], statusMap["observedGeneration"])
	}

	got, err := FromUnstructured(uInt)
	if err != nil {
		t.Fatalf("FromUnstructured failed: %v", err)
	}
	if got.Status.ObservedGeneration != (1<<53)+5 {
		t.Fatalf("int64 precision lost across round-trip: got %d", got.Status.ObservedGeneration)
	}
	if got.Status.LastReconcileTime == nil || !got.Status.LastReconcileTime.Time.Equal(now.Time) {
		t.Fatalf("timestamp mismatch: got %v want %v", got.Status.LastReconcileTime, now)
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
