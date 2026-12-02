package upgrader

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

// Config configures the plugin upgrader reconciler.
type Config struct {
	ClusterID       string
	Namespace       string
	RequeueInterval time.Duration
	Occupancy       checker.OccupancyChecker
	Clock           func() time.Time
}

// Result communicates the live rollout status and whether another reconcile pass is needed.
type Result struct {
	Status       api.PluginUpgradeStatus
	RequeueAfter time.Duration
}

// Upgrader reconciles an already-installed volcano-device-plugin stack to the desired
// image and configuration without disrupting running vLLM/inference workloads.
type Upgrader struct {
	client    kubernetes.Interface
	cfg       Config
	occupancy checker.OccupancyChecker
	now       func() time.Time
}

// New constructs an Upgrader with defaults.
func New(client kubernetes.Interface, cfg Config) *Upgrader {
	if strings.TrimSpace(cfg.Namespace) == "" {
		cfg.Namespace = manifests.DefaultPluginNamespace
	}
	if cfg.RequeueInterval <= 0 {
		cfg.RequeueInterval = 3 * time.Second
	}
	occ := cfg.Occupancy
	if occ == nil {
		occ = checker.NewKubeOccupancyChecker(client, cfg.Namespace)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Upgrader{
		client:    client,
		cfg:       cfg,
		occupancy: occ,
		now:       clock,
	}
}

// Reconcile performs one idempotent upgrade pass for volcano-device-plugin.
func (u *Upgrader) Reconcile(ctx context.Context, spec api.PluginUpgradeSpec) (Result, error) {
	if err := spec.Validate(); err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, nil
	}

	dsClient := u.client.AppsV1().DaemonSets(u.cfg.Namespace)
	existingDS, err := dsClient.Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Result{
				Status: u.status(spec, api.PluginPhaseNotInstalled, 0, 0, 0, nil,
					"volcano-device-plugin is not installed in this cluster; skipping upgrade"),
			}, nil
		}
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, fmt.Errorf("get %s daemonset: %w", manifests.VolcanoDaemonSetName, err)
	}

	// Step 1: Sync device-config ConfigMap (preserving volcano-vgpu-node-config untouched) and compute its hash.
	configHash, err := u.syncDeviceConfigMap(ctx)
	if err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, err
	}

	// Step 2: Sync ClusterRole rules if the ClusterRole exists.
	if err := u.syncClusterRole(ctx); err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, err
	}

	// Step 3: Sync DaemonSet managed fields (image, atomic postStart, config-hash, UpdateStrategy)
	// while strictly preserving NodeSelector, Affinity, and RuntimeClassName.
	ds, err := u.syncDaemonSet(ctx, existingDS, spec, configHash)
	if err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, err
	}

	// Step 4: Inspect rollout progress (or drive OnDelete upgrades for idle nodes).
	if spec.EffectiveStrategy() == api.PluginUpgradeStrategyOnDeleteIdle {
		return u.reconcileOnDeleteIdle(ctx, ds, spec, configHash)
	}
	return u.reconcileRolling(ctx, ds, spec, configHash)
}

func (u *Upgrader) syncDeviceConfigMap(ctx context.Context) (string, error) {
	cmClient := u.client.CoreV1().ConfigMaps(u.cfg.Namespace)
	desired := manifests.BuildVolcanoDeviceConfigMap(u.cfg.Namespace)
	var activeCM *corev1.ConfigMap

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := cmClient.Get(ctx, manifests.VolcanoDeviceConfigMapName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				created, createErr := cmClient.Create(ctx, desired, metav1.CreateOptions{})
				if createErr != nil {
					return createErr
				}
				activeCM = created
				return nil
			}
			return err
		}
		updated := existing.DeepCopy()
		if manifests.SyncVolcanoDeviceConfigMap(updated, desired) {
			out, updErr := cmClient.Update(ctx, updated, metav1.UpdateOptions{})
			if updErr != nil {
				return updErr
			}
			activeCM = out
			return nil
		}
		activeCM = existing
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("sync %s configmap: %w", manifests.VolcanoDeviceConfigMapName, err)
	}
	return manifests.DeviceConfigHash(activeCM), nil
}

func (u *Upgrader) syncClusterRole(ctx context.Context) error {
	crClient := u.client.RbacV1().ClusterRoles()
	desired := manifests.BuildVolcanoClusterRole()

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := crClient.Get(ctx, manifests.VolcanoClusterRoleName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		updated := existing.DeepCopy()
		if manifests.SyncVolcanoClusterRole(updated, desired) {
			_, err = crClient.Update(ctx, updated, metav1.UpdateOptions{})
			return err
		}
		return nil
	})
}

func (u *Upgrader) syncDaemonSet(
	ctx context.Context,
	initial *appsv1.DaemonSet,
	spec api.PluginUpgradeSpec,
	configHash string,
) (*appsv1.DaemonSet, error) {
	dsClient := u.client.AppsV1().DaemonSets(u.cfg.Namespace)
	current := initial

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ds, err := dsClient.Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		updated := ds.DeepCopy()
		if manifests.SyncVolcanoDaemonSet(
			updated,
			u.cfg.Namespace,
			spec.Image,
			configHash,
			spec.EffectiveStrategy(),
			spec.EffectiveMaxUnavailable(),
		) {
			out, err := dsClient.Update(ctx, updated, metav1.UpdateOptions{})
			if err != nil {
				return err
			}
			current = out
			return nil
		}
		current = ds
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("sync %s daemonset: %w", manifests.VolcanoDaemonSetName, err)
	}
	return current, nil
}

func (u *Upgrader) reconcileRolling(
	ctx context.Context,
	ds *appsv1.DaemonSet,
	spec api.PluginUpgradeSpec,
	configHash string,
) (Result, error) {
	pods, err := u.listVolcanoPods(ctx)
	if err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, err
	}

	var updatedCount, readyCount int32
	for i := range pods {
		p := &pods[i]
		if podMatchesDesired(p, spec.Image, configHash) {
			updatedCount++
			if isPodReady(p) {
				readyCount++
			}
		}
	}

	desiredCount := int32(len(pods))
	if ds.Status.DesiredNumberScheduled > desiredCount {
		desiredCount = ds.Status.DesiredNumberScheduled
	}

	dsStatusBehind := ds.Status.DesiredNumberScheduled > 0 &&
		(ds.Status.ObservedGeneration < ds.Generation ||
			ds.Status.UpdatedNumberScheduled < ds.Status.DesiredNumberScheduled ||
			ds.Status.NumberReady < ds.Status.DesiredNumberScheduled)

	if dsStatusBehind || updatedCount < desiredCount || readyCount < desiredCount {
		return Result{
			Status: u.status(spec, api.PluginPhaseUpgrading, desiredCount, updatedCount, readyCount, nil,
				fmt.Sprintf("rolling upgrade in progress (%d/%d updated, %d/%d ready)",
					updatedCount, desiredCount, readyCount, desiredCount)),
			RequeueAfter: u.cfg.RequeueInterval,
		}, nil
	}

	return Result{
		Status: u.status(spec, api.PluginPhaseUpToDate, desiredCount, updatedCount, readyCount, nil,
			fmt.Sprintf("volcano-device-plugin is up to date on %d node(s)", readyCount)),
	}, nil
}

func (u *Upgrader) reconcileOnDeleteIdle(
	ctx context.Context,
	ds *appsv1.DaemonSet,
	spec api.PluginUpgradeSpec,
	configHash string,
) (Result, error) {
	pods, err := u.listVolcanoPods(ctx)
	if err != nil {
		return Result{
			Status: u.status(spec, api.PluginPhaseFailed, 0, 0, 0, nil, err.Error()),
		}, err
	}

	sort.Slice(pods, func(i, j int) bool {
		return pods[i].Spec.NodeName < pods[j].Spec.NodeName
	})

	var updatedCount, readyCount, inFlight int32
	var outdated []*corev1.Pod

	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil {
			inFlight++
			continue
		}
		if podMatchesDesired(p, spec.Image, configHash) {
			updatedCount++
			if isPodReady(p) {
				readyCount++
			} else {
				inFlight++
			}
			continue
		}
		outdated = append(outdated, p)
	}

	desiredCount := int32(len(pods))
	if ds.Status.DesiredNumberScheduled > desiredCount {
		desiredCount = ds.Status.DesiredNumberScheduled
	}

	var deferredBusy []string
	var deletedThisPass int32
	maxUnavail := spec.EffectiveMaxUnavailable()

	for _, p := range outdated {
		occupying, err := u.occupancy.FindOccupyingPods(ctx, p.Spec.NodeName)
		if err != nil {
			return Result{
				Status: u.status(spec, api.PluginPhaseFailed, desiredCount, updatedCount, readyCount, deferredBusy, err.Error()),
			}, fmt.Errorf("check occupancy on node %q during plugin upgrade: %w", p.Spec.NodeName, err)
		}
		if len(occupying) > 0 {
			deferredBusy = append(deferredBusy, p.Spec.NodeName)
			continue
		}

		if inFlight < maxUnavail {
			if err := u.client.CoreV1().Pods(u.cfg.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return Result{
					Status: u.status(spec, api.PluginPhaseFailed, desiredCount, updatedCount, readyCount, deferredBusy, err.Error()),
				}, fmt.Errorf("delete outdated plugin pod %q on idle node %q: %w", p.Name, p.Spec.NodeName, err)
			}
			inFlight++
			deletedThisPass++
		}
	}

	sort.Strings(deferredBusy)

	if inFlight > 0 || deletedThisPass > 0 || int(updatedCount)+len(deferredBusy) < int(desiredCount) {
		return Result{
			Status: u.status(spec, api.PluginPhaseUpgrading, desiredCount, updatedCount, readyCount, deferredBusy,
				fmt.Sprintf("on-delete-idle upgrade in progress (%d/%d ready, %d deferred busy node(s))",
					readyCount, desiredCount, len(deferredBusy))),
			RequeueAfter: u.cfg.RequeueInterval,
		}, nil
	}

	if len(deferredBusy) > 0 {
		return Result{
			Status: u.status(spec, api.PluginPhaseWaitingForIdleNodes, desiredCount, updatedCount, readyCount, deferredBusy,
				fmt.Sprintf("waiting for active GPU workloads to finish on %d node(s): %s",
					len(deferredBusy), strings.Join(deferredBusy, ", "))),
			RequeueAfter: u.cfg.RequeueInterval,
		}, nil
	}

	return Result{
		Status: u.status(spec, api.PluginPhaseUpToDate, desiredCount, updatedCount, readyCount, nil,
			fmt.Sprintf("volcano-device-plugin is up to date on %d node(s)", readyCount)),
	}, nil
}

func (u *Upgrader) listVolcanoPods(ctx context.Context) ([]corev1.Pod, error) {
	podList, err := u.client.CoreV1().Pods(u.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{
			manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue,
		}).String(),
	})
	if err != nil {
		return nil, fmt.Errorf("list %s pods: %w", manifests.VolcanoDaemonSetName, err)
	}
	active := make([]corev1.Pod, 0, len(podList.Items))
	for i := range podList.Items {
		p := podList.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		active = append(active, p)
	}
	return active, nil
}

func podMatchesDesired(pod *corev1.Pod, wantImage, wantConfigHash string) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	if wantConfigHash != "" && pod.Annotations[manifests.AnnotationDeviceConfigHash] != wantConfigHash {
		return false
	}
	matchedPlugin := false
	for _, ctr := range pod.Spec.Containers {
		if ctr.Name == "volcano-device-plugin" || ctr.Name == "monitor" {
			if ctr.Image != wantImage {
				return false
			}
			if ctr.Name == "volcano-device-plugin" {
				matchedPlugin = true
			}
		}
	}
	return matchedPlugin
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (u *Upgrader) status(
	spec api.PluginUpgradeSpec,
	phase api.PluginUpgradePhase,
	desired, updated, ready int32,
	deferredBusy []string,
	message string,
) api.PluginUpgradeStatus {
	clusterID := spec.ClusterID
	if clusterID == "" {
		clusterID = u.cfg.ClusterID
	}
	return api.PluginUpgradeStatus{
		ClusterID:         clusterID,
		DesiredImage:      spec.Image,
		Strategy:          spec.EffectiveStrategy(),
		Phase:             phase,
		DesiredNodes:      desired,
		UpdatedNodes:      updated,
		ReadyNodes:        ready,
		DeferredBusyNodes: deferredBusy,
		Message:           message,
		UpdatedAt:         u.now(),
	}
}
