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
	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/devicestack"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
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
		clusterID  = "hetero-cluster-1"
		mgrToken   = "hetero-manager-admin-token"
		agentToken = "hetero-agent-report-token"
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
		isNvidia    bool
	}{
		{"c86-klx-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1d22", "0x3684", "0x078000", "c86-kunlunxin", "kunlunxin-device-plugin", false},
		{"x86-nv-1", "amd64", "vendor_id\t: GenuineIntel\n", "0x10de", "0x20b2", "0x030200", "x86-nvidia", manifests.PassthroughDaemonSetName, true},
		{"arm-asc-1", "arm64", "CPU implementer\t: 0x48\n", "0x19e5", "0xd802", "0x120000", "arm-ascend", "ascend-device-plugin-daemonset", false},
		{"arm-ilu-1", "arm64", "CPU implementer\t: 0x41\n", "0x1e3e", "0x0001", "0x030200", "arm-iluvatar", "iluvatar-device-plugin-arm", false},
		{"c86-hyg-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1d94", "0x53b7", "0x038000", "c86-hygon", "hygon-dcu-device-plugin", false},
		{"c86-ilu-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x1e3e", "0x0002", "0x030200", "c86-iluvatar", "iluvatar-device-plugin-c86", false},
		{"c86-mtx-1", "amd64", "vendor_id\t: HygonGenuine\n", "0x9999", "0x4000", "0x030200", "c86-metax", "metax-device-plugin", false},
	}

	var k8sObjs []runtime.Object
	for _, n := range nodes {
		k8sObjs = append(k8sObjs, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: n.name, UID: types.UID("node-uid-" + n.name)},
			Status:     corev1.NodeStatus{Allocatable: corev1.ResourceList{}},
		})
	}
	kubeClient := fake.NewSimpleClientset(k8sObjs...)
	kubeClient.PrependReactor("create", "daemonsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		ds := ca.GetObject().(*appsv1.DaemonSet).DeepCopy()
		if ds.UID == "" {
			ds.UID = types.UID("ds-uid-" + ds.Name)
		}
		if err := kubeClient.Tracker().Add(ds); err != nil {
			return true, nil, err
		}
		return true, ds, nil
	})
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
		ClusterID:      clusterID,
		AuthToken:      mgrToken,
		AgentAuthToken: agentToken,
		DeviceStack:    dsCtrl,
	}).Handler())
	defer mgrServer.Close()

	rep := agentreporter.NewHTTPReporter(mgrServer.URL, agentToken, mgrServer.Client())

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

		isCtrl := true
		podLabels := make(map[string]string, len(ds.Spec.Template.Labels))
		for k, v := range ds.Spec.Template.Labels {
			podLabels[k] = v
		}
		podAnns := make(map[string]string, len(ds.Spec.Template.Annotations))
		for k, v := range ds.Spec.Template.Annotations {
			podAnns[k] = v
		}
		_, err = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        n.wantDS + "-" + n.name,
				Namespace:   manifests.DefaultPluginNamespace,
				Labels:      podLabels,
				Annotations: podAnns,
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "apps/v1", Kind: "DaemonSet", Name: ds.Name, UID: ds.UID, Controller: &isCtrl},
				},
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
		if n.isNvidia {
			nodeObj, _ := kubeClient.CoreV1().Nodes().Get(ctx, n.name, metav1.GetOptions{})
			nodeObj.Status.Allocatable[checker.ResourceNvidiaGPU] = resource.MustParse("2")
			_, _ = kubeClient.CoreV1().Nodes().UpdateStatus(ctx, nodeObj, metav1.UpdateOptions{})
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

	// Simulate pod rolled over to new image + new config hash annotation -> CRD returns to Ready with new image.
	pod, _ := kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Get(ctx, "hygon-dcu-device-plugin-c86-hyg-1", metav1.GetOptions{})
	pod.Spec.Containers[0].Image = newHygonImg
	pod.Annotations[devicestack.AnnotationComponentConfigHash] = dsAfter.Spec.Template.Annotations[devicestack.AnnotationComponentConfigHash]
	_, _ = kubeClient.CoreV1().Pods(manifests.DefaultPluginNamespace).Update(ctx, pod, metav1.UpdateOptions{})

	stAfter := waitStatePhase("c86-hyg-1", v1alpha1.DeviceStackPhaseReady)
	if len(stAfter.Status.Components) != 1 || stAfter.Status.Components[0].Image != newHygonImg {
		t.Fatalf("expected CRD updated with new image %s, got %+v", newHygonImg, stAfter.Status.Components)
	}
}
