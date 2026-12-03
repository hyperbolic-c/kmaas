package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/agent/collector"
	agentreporter "github.com/sangfor/maas/internal/agent/reporter"
	"github.com/sangfor/maas/internal/manager"
	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func seedSyntheticHost(t *testing.T, cpuInfo string, pciVendor, pciDevice, pciClass string) (string, string, string) {
	t.Helper()
	root := t.TempDir()
	procRoot := filepath.Join(root, "proc")
	sysfsRoot := filepath.Join(root, "sys")
	devRoot := filepath.Join(root, "dev")

	_ = os.MkdirAll(procRoot, 0o755)
	_ = os.MkdirAll(devRoot, 0o755)
	if err := os.WriteFile(filepath.Join(procRoot, "cpuinfo"), []byte(cpuInfo), 0o644); err != nil {
		t.Fatalf("write cpuinfo: %v", err)
	}
	if pciVendor != "" {
		devDir := filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0")
		_ = os.MkdirAll(devDir, 0o755)
		_ = os.WriteFile(filepath.Join(devDir, "vendor"), []byte(pciVendor+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(devDir, "device"), []byte(pciDevice+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(devDir, "class"), []byte(pciClass+"\n"), 0o644)
	}
	return procRoot, sysfsRoot, devRoot
}

func TestEndToEndAgentToManagerDeviceStackAndHotReload(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	const (
		clusterID = "hetero-cluster-1"
		mgrToken  = "hetero-manager-token"
	)

	nodes := []struct {
		name        string
		rawArch     string
		cpuInfo     string
		pciVendor   string
		pciDevice   string
		pciClass    string
		wantProfile string
		wantDS      string
		podLabelKey string
		podLabelVal string
	}{
		{"x86-nv-1", "amd64", "vendor_id\t: GenuineIntel\n", "0x10de", "0x20b2", "0x030200", "x86-nvidia", manifests.PassthroughDaemonSetName, manifests.PassthroughPodLabelKey, manifests.PassthroughPodLabelValue},
		{"arm-asc-1", "arm64", "CPU implementer\t: 0x48\n", "0x19e5", "0xd802", "0x120000", "arm-ascend", "ascend-device-plugin-daemonset", "app.kubernetes.io/name", "ascend-device-plugin-daemonset"},
		{"arm-ilu-1", "arm64", "CPU implementer\t: 0x41\n", "0x1e3e", "0x0001", "0x030200", "arm-iluvatar", "iluvatar-device-plugin-arm", "app.kubernetes.io/name", "iluvatar-device-plugin-arm"},
		{"c86-hyg-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1d94", "0x53b7", "0x038000", "c86-hygon", "hygon-dcu-device-plugin", "app.kubernetes.io/name", "hygon-dcu-device-plugin"},
		{"c86-klx-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1d22", "0x3684", "0x120000", "c86-kunlunxin", "kunlunxin-device-plugin", "app.kubernetes.io/name", "kunlunxin-device-plugin"},
		{"c86-ilu-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1e3e", "0x0002", "0x030200", "c86-iluvatar", "iluvatar-device-plugin-c86", "app.kubernetes.io/name", "iluvatar-device-plugin-c86"},
		{"c86-mtx-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x9999", "0x4000", "0x030200", "c86-metax", "metax-device-plugin", "app.kubernetes.io/name", "metax-device-plugin"},
	}

	var k8sObjs []runtime.Object
	for _, n := range nodes {
		k8sObjs = append(k8sObjs, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: n.name}})
	}
	kubeClient := fake.NewSimpleClientset(k8sObjs...)
	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.DeviceStackStateGVR: "DeviceStackStateList",
	})

	stateClient := devicestack.NewDynamicStateClient(dynClient, v1alpha1.DefaultCRDNamespace)
	dsRec := devicestack.NewReconciler(kubeClient, stateClient, devicestack.Config{
		ClusterID:       clusterID,
		RequeueInterval: 25 * time.Millisecond,
	})
	dsCtrl := devicestack.NewController(kubeClient, dsRec)
	go dsCtrl.Run(ctx)
	defer func() {
		cancel()
		dsCtrl.Wait()
	}()

	mgrServer := httptest.NewServer(manager.NewServer(nil, manager.ServerConfig{
		ClusterID:   clusterID,
		AuthToken:   mgrToken,
		DeviceStack: dsCtrl,
	}).Handler())
	defer mgrServer.Close()

	rep := agentreporter.NewHTTPReporter(mgrServer.URL, mgrToken, mgrServer.Client())

	// 1. Simulate maas-agent collecting & reporting hardware on all 7 heterogeneous nodes.
	for _, n := range nodes {
		procRoot, sysfsRoot, devRoot := seedSyntheticHost(t, n.cpuInfo, n.pciVendor, n.pciDevice, n.pciClass)
		col := collector.New(collector.Config{
			ClusterID: clusterID,
			NodeName:  n.name,
			ProcRoot:  procRoot,
			SysfsRoot: sysfsRoot,
			DevRoot:   devRoot,
			RawArch:   n.rawArch,
		})
		hw, err := col.Collect()
		if err != nil {
			t.Fatalf("%s collect error: %v", n.name, err)
		}
		if err := rep.Report(ctx, hw); err != nil {
			t.Fatalf("%s report error: %v", n.name, err)
		}
	}

	waitStatePhase := func(nodeName string, want v1alpha1.DeviceStackPhase) *v1alpha1.DeviceStackState {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var last *v1alpha1.DeviceStackState
		for time.Now().Before(deadline) {
			st, err := stateClient.Get(ctx, nodeName)
			if err == nil {
				last = st
				if st.Status.Phase == want {
					return st
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for node %q DeviceStackState phase %s; last=%+v", nodeName, want, last)
		return last
	}

	// 2. Verify manager created every component DaemonSet, labeled nodes, and wrote Reconciling -> Ready to CRD.
	for _, n := range nodes {
		waitStatePhase(n.name, v1alpha1.DeviceStackPhaseReconciling)

		ds, err := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, n.wantDS, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("%s expected DaemonSet %q created: %v", n.name, n.wantDS, err)
		}

		_, err = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      n.wantDS + "-" + n.name,
				Namespace: manifests.DefaultPluginNamespace,
				Labels:    map[string]string{n.podLabelKey: n.podLabelVal},
			},
			Spec: corev1.PodSpec{
				NodeName:   n.name,
				Containers: []corev1.Container{{Name: "plugin", Image: ds.Spec.Template.Spec.Containers[0].Image}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("%s create ready pod: %v", n.name, err)
		}

		st := waitStatePhase(n.name, v1alpha1.DeviceStackPhaseReady)
		if st.Status.ProfilesSummary != n.wantProfile || st.Status.ComponentsSummary != "1/1" {
			t.Fatalf("%s unexpected Ready CRD: %+v", n.name, st.Status)
		}
	}

	// 3. Query HTTP list endpoint on maas-manager -> must return all 7 DeviceStackState objects.
	listReq, _ := http.NewRequest(http.MethodGet, mgrServer.URL+"/api/v1/device-stacks", nil)
	listReq.Header.Set("Authorization", "Bearer "+mgrToken)
	resp, err := mgrServer.Client().Do(listReq)
	if err != nil {
		t.Fatalf("GET /api/v1/device-stacks failed: %v", err)
	}
	var listed []v1alpha1.DeviceStackState
	_ = json.NewDecoder(resp.Body).Decode(&listed)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(listed) != 7 {
		t.Fatalf("expected 200 with 7 states, got code=%d len=%d", resp.StatusCode, len(listed))
	}

	// 4. Hot-reload test: update hygon image in maas-device-stack-config ConfigMap -> DS & CRD auto-reconcile!
	cm, err := kubeClient.CoreV1().ConfigMaps(devicestack.DefaultConfigMapNamespace).Get(ctx, devicestack.DefaultConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get device-stack configmap: %v", err)
	}
	oldHygonImg := "registry.hygon.cn/dcu/k8s-dcu-device-plugin:v1.2.0"
	newHygonImg := "registry.hygon.cn/dcu/k8s-dcu-device-plugin:v1.3.0"
	if !strings.Contains(cm.Data[devicestack.ConfigDataKey], oldHygonImg) {
		t.Fatalf("expected default hygon image in configmap")
	}
	cm.Data[devicestack.ConfigDataKey] = strings.ReplaceAll(cm.Data[devicestack.ConfigDataKey], oldHygonImg, newHygonImg)
	if _, err := kubeClient.CoreV1().ConfigMaps(devicestack.DefaultConfigMapNamespace).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update device-stack configmap: %v", err)
	}

	// Wait until Informer triggers re-reconcile, updates hygon DS image, and transitions CRD to Reconciling.
	stReconciling := waitStatePhase("c86-hyg-1", v1alpha1.DeviceStackPhaseReconciling)
	if len(stReconciling.Status.Components) != 1 || stReconciling.Status.Components[0].Image != newHygonImg {
		t.Fatalf("expected Reconciling CRD with new image %s, got %+v", newHygonImg, stReconciling.Status.Components)
	}
	dsAfter, _ := kubeClient.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin", metav1.GetOptions{})
	if dsAfter.Spec.Template.Spec.Containers[0].Image != newHygonImg {
		t.Fatalf("expected hot-reloaded hygon image %s, got %s", newHygonImg, dsAfter.Spec.Template.Spec.Containers[0].Image)
	}

	// Simulate pod rolled over to new image -> CRD returns to Ready with new image.
	pod, _ := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin-c86-hyg-1", metav1.GetOptions{})
	pod.Spec.Containers[0].Image = newHygonImg
	_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Update(ctx, pod, metav1.UpdateOptions{})

	stAfter := waitStatePhase("c86-hyg-1", v1alpha1.DeviceStackPhaseReady)
	if len(stAfter.Status.Components) != 1 || stAfter.Status.Components[0].Image != newHygonImg {
		t.Fatalf("expected CRD updated with new image %s, got %+v", newHygonImg, stAfter.Status.Components)
	}
}
