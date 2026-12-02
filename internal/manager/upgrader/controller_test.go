package upgrader

import (
	"context"
	"testing"
	"time"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestControllerAutoDetectsUpgradeOnStartupAndDriftViaInformer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	oldImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.12.0"
	newImage := "docker.io/projecthami/volcano-vgpu-device-plugin:v1.13.0"

	ds := manifests.BuildVolcanoDaemonSet(manifests.DefaultPluginNamespace, oldImage)
	hash := manifests.DeviceConfigHash(manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace))
	pod := makeVolcanoPod("volcano-1", "gpu-node-1", oldImage, hash, true)

	client := fake.NewSimpleClientset(ds, manifests.BuildVolcanoDeviceConfigMap(manifests.DefaultPluginNamespace), pod)
	u := New(client, Config{ClusterID: "c1", RequeueInterval: 20 * time.Millisecond})

	upgradingCh := make(chan api.PluginUpgradeStatus, 4)
	upToDateCh := make(chan api.PluginUpgradeStatus, 4)

	ctrl := NewController(client, u, manifests.DefaultPluginNamespace, api.PluginUpgradeSpec{
		ClusterID: "c1",
		Image:     newImage,
		Strategy:  api.PluginUpgradeStrategyRolling,
	}, func(_ context.Context, st api.PluginUpgradeStatus) {
		switch st.Phase {
		case api.PluginPhaseUpgrading:
			select {
			case upgradingCh <- st:
			default:
			}
		case api.PluginPhaseUpToDate:
			select {
			case upToDateCh <- st:
			default:
			}
		}
	})

	go ctrl.Run(ctx)
	defer func() {
		cancel()
		ctrl.Wait()
	}()

	// Startup auto-reconcile must detect oldImage on existing DS and upgrade it to newImage!
	select {
	case st := <-upgradingCh:
		if st.DesiredImage != newImage {
			t.Fatalf("unexpected desired image: %+v", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for startup auto-upgrade")
	}

	gotDS, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
	if gotDS.Spec.Template.Spec.Containers[0].Image != newImage {
		t.Fatalf("expected DS updated to %s on startup, got %s", newImage, gotDS.Spec.Template.Spec.Containers[0].Image)
	}

	// Simulate pod replaced with new image -> controller reaches UpToDate.
	_ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Delete(ctx, pod.Name, metav1.DeleteOptions{})
	_, _ = client.CoreV1().Pods(manifests.DefaultPluginNamespace).Create(ctx, makeVolcanoPod("volcano-1-new", "gpu-node-1", newImage, hash, true), metav1.CreateOptions{})

	select {
	case st := <-upToDateCh:
		if st.Phase != api.PluginPhaseUpToDate {
			t.Fatalf("expected UpToDate, got %+v", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for UpToDate")
	}

	// Simulate manual drift (someone reverts DS image back to oldImage) -> Informer must self-heal!
	drifted, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
	drifted.Spec.Template.Spec.Containers[0].Image = oldImage
	_, _ = client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Update(ctx, drifted, metav1.UpdateOptions{})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := client.AppsV1().DaemonSets(manifests.DefaultPluginNamespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if cur.Spec.Template.Spec.Containers[0].Image == newImage {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("informer did not self-heal drifted DaemonSet image back to %s", newImage)
}
