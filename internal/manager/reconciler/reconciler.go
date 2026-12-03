package reconciler

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

const (
	annotationCordonedBySwitch      = "maas.sangfor.com/cordoned-by-switch"
	annotationSwitchInProgress      = "maas.sangfor.com/switch-in-progress"
	annotationSwitchStartedAt       = "maas.sangfor.com/switch-started-at"
	annotationInheritedRuntimeClass = "maas.sangfor.com/inherited-runtime-class"

	defaultSwitchTimeout = 10 * time.Minute
)

// Config configures the Kubernetes reconciliation behavior of maas-manager.
type Config struct {
	Namespace                string
	VolcanoImage             string
	RuntimeClassName         string
	PassthroughDaemonSetName string
	PassthroughPodLabelKey   string
	PassthroughPodLabelValue string
	RequeueInterval          time.Duration
	SwitchTimeout            time.Duration
	PassthroughMu            *sync.Mutex
	GPUDetector              checker.GPUDetector
	Occupancy                checker.OccupancyChecker
	Clock                    func() time.Time
}

// Result is returned by Reconcile to communicate current status and whether to requeue.
type Result struct {
	Status       api.SwitchStatus
	RequeueAfter time.Duration
}

// Reconciler drives a single node from GPU passthrough to Volcano vGPU mode via client-go.
type Reconciler struct {
	client      kubernetes.Interface
	cfg         Config
	gpuDetector checker.GPUDetector
	occupancy   checker.OccupancyChecker
	now         func() time.Time
}

// New constructs a Reconciler with sane defaults for any omitted Config fields.
func New(client kubernetes.Interface, cfg Config) *Reconciler {
	if strings.TrimSpace(cfg.Namespace) == "" {
		cfg.Namespace = manifests.DefaultPluginNamespace
	}
	if strings.TrimSpace(cfg.VolcanoImage) == "" {
		cfg.VolcanoImage = manifests.DefaultVolcanoImage
	}
	if strings.TrimSpace(cfg.PassthroughDaemonSetName) == "" {
		cfg.PassthroughDaemonSetName = manifests.PassthroughDaemonSetName
	}
	if strings.TrimSpace(cfg.PassthroughPodLabelKey) == "" {
		cfg.PassthroughPodLabelKey = manifests.PassthroughPodLabelKey
	}
	if strings.TrimSpace(cfg.PassthroughPodLabelValue) == "" {
		cfg.PassthroughPodLabelValue = manifests.PassthroughPodLabelValue
	}
	if cfg.RequeueInterval <= 0 {
		cfg.RequeueInterval = 2 * time.Second
	}
	if cfg.SwitchTimeout <= 0 {
		cfg.SwitchTimeout = defaultSwitchTimeout
	}
	if cfg.PassthroughMu == nil {
		cfg.PassthroughMu = &sync.Mutex{}
	}
	detector := cfg.GPUDetector
	if detector == nil {
		detector = checker.NewDefaultGPUDetector()
	}
	occ := cfg.Occupancy
	if occ == nil {
		occ = checker.NewKubeOccupancyChecker(client, cfg.Namespace)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Reconciler{
		client:      client,
		cfg:         cfg,
		gpuDetector: detector,
		occupancy:   occ,
		now:         clock,
	}
}

// Reconcile executes one idempotent reconciliation pass for req.NodeName.
func (r *Reconciler) Reconcile(ctx context.Context, req api.SwitchRequest) (Result, error) {
	if err := req.Validate(); err != nil {
		return Result{
			Status: r.status(req, "", api.PhaseTerminated, api.ReasonUnsupportedTransition, err.Error(), nil),
		}, nil
	}

	node, err := r.client.CoreV1().Nodes().Get(ctx, req.NodeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Result{
				Status: r.status(req, "", api.PhaseTerminated, api.ReasonNodeNotFound,
					fmt.Sprintf("node %q not found", req.NodeName), nil),
			}, nil
		}
		return Result{
			Status: r.status(req, "", api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, fmt.Errorf("get node %q: %w", req.NodeName, err)
	}

	inProgress := node.Annotations[annotationSwitchInProgress] == "true"
	curMode := currentNodeMode(node)

	// Step 1: Check NVIDIA GPU presence only before a switch commits.
	// Once inProgress is true, eviction of nvidia-device-plugin can temporarily drop
	// node.Status.Capacity["nvidia.com/gpu"] to 0 on nodes lacking NFD/GFD labels.
	if !inProgress {
		isNvidia, detectDetail := r.gpuDetector.IsNvidiaNode(ctx, node)
		if !isNvidia {
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonNonNvidiaGPU,
					fmt.Sprintf("switch terminated: %s", detectDetail), nil),
			}, nil
		}
	}

	// Step 1b: Enforce switch timeout when already in progress so nodes never hang forever.
	if inProgress && r.isTimedOut(node) {
		_ = r.clearInProgressAnnotations(ctx, req.NodeName)
		return Result{
			Status: r.status(req, curMode, api.PhaseFailed, api.ReasonSwitchTimeout,
				fmt.Sprintf("switch on node %q exceeded timeout (%s); node cordon is retained for operator inspection",
					req.NodeName, r.cfg.SwitchTimeout), nil),
		}, nil
	}

	// Step 2: Idempotent fast-path if node is already explicitly labeled and running healthy vGPU mode.
	if !inProgress && node.Labels[api.NodeGPUModeLabel] == string(api.GPUModeVGPU) {
		hasOldPod, err := r.hasPluginPodOnNode(ctx, req.NodeName, r.cfg.PassthroughPodLabelKey, r.cfg.PassthroughPodLabelValue)
		if err != nil {
			return Result{
				Status: r.status(req, api.GPUModeVGPU, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		ready, err := r.isVolcanoReadyOnNode(ctx, node)
		if err != nil {
			return Result{
				Status: r.status(req, api.GPUModeVGPU, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if !hasOldPod && ready {
			return Result{
				Status: r.status(req, api.GPUModeVGPU, api.PhaseSucceeded, api.ReasonAlreadyInTargetMode,
					fmt.Sprintf("node %q is already in vgpu mode", req.NodeName), nil),
			}, nil
		}
	}

	// Step 2b: Guard against external NVIDIA device plugin ownership (e.g., GPU Operator in another namespace)
	// before cordoning or mutating node labels, so we never run two device plugins on the same GPU.
	if !inProgress {
		extPod, err := r.findExternalNvidiaPluginPodOnNode(ctx, req.NodeName)
		if err != nil {
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if extPod != "" {
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonExternalPluginManaged,
					fmt.Sprintf("switch terminated: node %q is managed by external NVIDIA device plugin pod %s; remove or exclude it before switching to vgpu",
						req.NodeName, extPod), nil),
			}, nil
		}
	}

	// Step 3: Guard cluster-wide delete-daemonset strategy before mutating anything.
	if !inProgress && req.EffectiveUninstallStrategy() == api.UninstallStrategyDeleteDaemonSet {
		otherNodes, err := r.findOtherPassthroughNvidiaNodes(ctx, req.NodeName)
		if err != nil {
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if len(otherNodes) > 0 {
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonUnsupportedTransition,
					fmt.Sprintf("delete-daemonset refused: other passthrough NVIDIA nodes still exist (%s); use node-scoped strategy",
						strings.Join(otherNodes, ", ")), nil),
			}, nil
		}
	}

	// Step 4: If switch has not yet committed, cordon FIRST to close the TOCTOU window,
	// then check GPU occupancy, rolling back our temporary cordon if GPU is in use.
	if !inProgress {
		cordonedByUs := false
		if req.ShouldCordonDuringSwitch() {
			var err error
			node, cordonedByUs, err = r.cordonNodeForSwitch(ctx, req.NodeName)
			if err != nil {
				return Result{
					Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
				}, err
			}
		}

		occupyingPods, err := r.occupancy.FindOccupyingPods(ctx, req.NodeName)
		if err != nil {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, fmt.Errorf("check GPU occupancy on node %q: %w", req.NodeName, err)
		}
		if len(occupyingPods) > 0 {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonGPUInUse,
					fmt.Sprintf("switch terminated: GPU on node %q is occupied by %d pod(s)", req.NodeName, len(occupyingPods)),
					occupyingPods),
			}, nil
		}

		node, err = r.commitSwitchStartOnNode(ctx, req.NodeName)
		if err != nil {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
	}

	// Step 5: Uninstall legacy passthrough device plugin from this node (and persist any inherited runtimeClassName).
	inheritedRuntimeClass, err := r.uninstallPassthroughPlugin(ctx, req.NodeName, req.EffectiveUninstallStrategy())
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	hasOldPod, err := r.hasPluginPodOnNode(ctx, req.NodeName, r.cfg.PassthroughPodLabelKey, r.cfg.PassthroughPodLabelValue)
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}
	if hasOldPod {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseUninstallingOldPlugin, "",
				fmt.Sprintf("waiting for %s pod on node %q to terminate", r.cfg.PassthroughDaemonSetName, req.NodeName), nil),
			RequeueAfter: r.cfg.RequeueInterval,
		}, nil
	}

	// Also verify no external NVIDIA passthrough device plugin pod remains active on the node.
	if extPod, err := r.findExternalNvidiaPluginPodOnNode(ctx, req.NodeName); err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	} else if extPod != "" {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseUninstallingOldPlugin, "",
				fmt.Sprintf("waiting for external NVIDIA device plugin pod %s on node %q to terminate", extPod, req.NodeName), nil),
			RequeueAfter: r.cfg.RequeueInterval,
		}, nil
	}

	// Step 6: Install/reconcile Volcano vGPU device plugin stack and label node as vgpu.
	effectiveRuntimeClass := r.cfg.RuntimeClassName
	if effectiveRuntimeClass == "" {
		effectiveRuntimeClass = inheritedRuntimeClass
	}
	if effectiveRuntimeClass == "" && node.Annotations != nil {
		effectiveRuntimeClass = node.Annotations[annotationInheritedRuntimeClass]
	}
	if err := r.reconcileVolcanoStack(ctx, req.NodeName, req.EffectiveVGPUConfig(), effectiveRuntimeClass); err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	node, err = r.ensureNodeModeLabel(ctx, req.NodeName, api.GPUModeVGPU)
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	// Step 7: Verify volcano-device-plugin pod is Ready (and not terminating) and node reports volcano.sh/vgpu-number.
	ready, err := r.isVolcanoReadyOnNode(ctx, node)
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeVGPU, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}
	if !ready {
		return Result{
			Status: r.status(req, api.GPUModeVGPU, api.PhaseVerifying, "",
				fmt.Sprintf("waiting for %s pod Ready and %s allocatable on node %q",
					manifests.VolcanoDaemonSetName, checker.ResourceVolcanoVGPUNum, req.NodeName), nil),
			RequeueAfter: r.cfg.RequeueInterval,
		}, nil
	}

	// Step 8: Complete switch and release any temporary cordon created by us.
	if _, err := r.finishSwitchOnNode(ctx, req.NodeName); err != nil {
		return Result{
			Status: r.status(req, api.GPUModeVGPU, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	return Result{
		Status: r.status(req, api.GPUModeVGPU, api.PhaseSucceeded, api.ReasonSwitchSucceeded,
			fmt.Sprintf("node %q switched to vgpu mode successfully", req.NodeName), nil),
	}, nil
}

func (r *Reconciler) isTimedOut(node *corev1.Node) bool {
	if node == nil || node.Annotations == nil {
		return false
	}
	raw := node.Annotations[annotationSwitchStartedAt]
	if raw == "" {
		return false
	}
	startedAt, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return false
	}
	return r.now().Sub(startedAt) >= r.cfg.SwitchTimeout
}

func (r *Reconciler) findOtherPassthroughNvidiaNodes(ctx context.Context, targetNode string) ([]string, error) {
	nodeList, err := r.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes for delete-daemonset guard: %w", err)
	}
	var others []string
	for i := range nodeList.Items {
		n := &nodeList.Items[i]
		if n.Name == targetNode {
			continue
		}
		if n.Labels[api.NodeGPUModeLabel] == string(api.GPUModeVGPU) {
			continue
		}
		if isNvidia, _ := r.gpuDetector.IsNvidiaNode(ctx, n); isNvidia {
			others = append(others, n.Name)
		}
	}
	return others, nil
}

func (r *Reconciler) cordonNodeForSwitch(ctx context.Context, nodeName string) (*corev1.Node, bool, error) {
	var resultNode *corev1.Node
	cordonedByUs := false

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Spec.Unschedulable {
			resultNode = n
			return nil
		}
		updated := n.DeepCopy()
		if updated.Annotations == nil {
			updated.Annotations = map[string]string{}
		}
		updated.Spec.Unschedulable = true
		updated.Annotations[annotationCordonedBySwitch] = "true"
		out, err := r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		cordonedByUs = true
		return nil
	})
	if err != nil {
		return nil, false, fmt.Errorf("cordon node %q: %w", nodeName, err)
	}
	return resultNode, cordonedByUs, nil
}

func (r *Reconciler) rollbackCordonOnNode(ctx context.Context, nodeName string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Annotations[annotationCordonedBySwitch] != "true" {
			return nil
		}
		updated := n.DeepCopy()
		updated.Spec.Unschedulable = false
		delete(updated.Annotations, annotationCordonedBySwitch)
		_, err = r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (r *Reconciler) commitSwitchStartOnNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	var resultNode *corev1.Node
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		updated := n.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		if updated.Annotations == nil {
			updated.Annotations = map[string]string{}
		}
		updated.Labels[api.NodeGPUModeLabel] = string(api.GPUModeSwitching)
		updated.Annotations[annotationSwitchInProgress] = "true"
		if updated.Annotations[annotationSwitchStartedAt] == "" {
			updated.Annotations[annotationSwitchStartedAt] = r.now().UTC().Format(time.RFC3339Nano)
		}
		out, err := r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("mark node %q switching: %w", nodeName, err)
	}
	return resultNode, nil
}

func (r *Reconciler) ensureNodeModeLabel(ctx context.Context, nodeName string, mode api.GPUMode) (*corev1.Node, error) {
	var resultNode *corev1.Node
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Labels != nil && n.Labels[api.NodeGPUModeLabel] == string(mode) {
			resultNode = n
			return nil
		}
		updated := n.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		updated.Labels[api.NodeGPUModeLabel] = string(mode)
		out, err := r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("update node %q mode label to %s: %w", nodeName, mode, err)
	}
	return resultNode, nil
}

func (r *Reconciler) finishSwitchOnNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	var resultNode *corev1.Node
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		updated := n.DeepCopy()
		if updated.Annotations[annotationCordonedBySwitch] == "true" {
			updated.Spec.Unschedulable = false
			delete(updated.Annotations, annotationCordonedBySwitch)
		}
		delete(updated.Annotations, annotationSwitchInProgress)
		delete(updated.Annotations, annotationSwitchStartedAt)
		delete(updated.Annotations, annotationInheritedRuntimeClass)
		out, err := r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("finalize node %q switch state: %w", nodeName, err)
	}
	return resultNode, nil
}

func (r *Reconciler) clearInProgressAnnotations(ctx context.Context, nodeName string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		updated := n.DeepCopy()
		delete(updated.Annotations, annotationSwitchInProgress)
		delete(updated.Annotations, annotationSwitchStartedAt)
		delete(updated.Annotations, annotationInheritedRuntimeClass)
		_, err = r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (r *Reconciler) persistInheritedRuntimeClass(ctx context.Context, nodeName, runtimeClass string) error {
	if strings.TrimSpace(runtimeClass) == "" {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Annotations != nil && n.Annotations[annotationInheritedRuntimeClass] == runtimeClass {
			return nil
		}
		updated := n.DeepCopy()
		if updated.Annotations == nil {
			updated.Annotations = map[string]string{}
		}
		updated.Annotations[annotationInheritedRuntimeClass] = runtimeClass
		_, err = r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (r *Reconciler) recordPassthroughDeletedState(ctx context.Context) error {
	cmClient := r.client.CoreV1().ConfigMaps(r.cfg.Namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := cmClient.Get(ctx, manifests.PassthroughStateConfigMapName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      manifests.PassthroughStateConfigMapName,
					Namespace: r.cfg.Namespace,
					Labels: map[string]string{
						manifests.LabelManagedBy: manifests.ManagedByMaasManager,
					},
				},
				Data: map[string]string{
					manifests.StateKeyPassthroughDeleted: "true",
				},
			}
			_, createErr := cmClient.Create(ctx, cm, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(createErr) {
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, manifests.PassthroughStateConfigMapName, createErr)
			}
			return createErr
		}
		if existing.Data != nil && existing.Data[manifests.StateKeyPassthroughDeleted] == "true" {
			return nil
		}
		updated := existing.DeepCopy()
		if updated.Data == nil {
			updated.Data = map[string]string{}
		}
		updated.Data[manifests.StateKeyPassthroughDeleted] = "true"
		_, err = cmClient.Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (r *Reconciler) uninstallPassthroughPlugin(ctx context.Context, nodeName string, strategy api.UninstallStrategy) (string, error) {
	dsClient := r.client.AppsV1().DaemonSets(r.cfg.Namespace)
	var runtimeClass string

	if strategy == api.UninstallStrategyDeleteDaemonSet {
		r.cfg.PassthroughMu.Lock()
		defer r.cfg.PassthroughMu.Unlock()

		ds, err := dsClient.Get(ctx, r.cfg.PassthroughDaemonSetName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return "", fmt.Errorf("get passthrough daemonset before delete: %w", err)
		}
		if err == nil && ds.Spec.Template.Spec.RuntimeClassName != nil {
			runtimeClass = *ds.Spec.Template.Spec.RuntimeClassName
			if persistErr := r.persistInheritedRuntimeClass(ctx, nodeName, runtimeClass); persistErr != nil {
				return "", fmt.Errorf("persist inherited runtimeClassName on node %q: %w", nodeName, persistErr)
			}
		}
		if stateErr := r.recordPassthroughDeletedState(ctx); stateErr != nil {
			return "", fmt.Errorf("persist passthrough delete intent: %w", stateErr)
		}
		if err == nil {
			delErr := dsClient.Delete(ctx, r.cfg.PassthroughDaemonSetName, metav1.DeleteOptions{})
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				return "", fmt.Errorf("delete passthrough daemonset: %w", delErr)
			}
		}
		return runtimeClass, nil
	}

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		ds, err := dsClient.Get(ctx, r.cfg.PassthroughDaemonSetName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if ds.Spec.Template.Spec.RuntimeClassName != nil {
			runtimeClass = *ds.Spec.Template.Spec.RuntimeClassName
		}
		updated := ds.DeepCopy()
		if manifests.EnsureExcludeVGPUNodesAffinity(updated) {
			if _, err := dsClient.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("patch passthrough daemonset nodeAffinity: %w", err)
	}
	if runtimeClass != "" {
		if persistErr := r.persistInheritedRuntimeClass(ctx, nodeName, runtimeClass); persistErr != nil {
			return "", fmt.Errorf("persist inherited runtimeClassName on node %q: %w", nodeName, persistErr)
		}
	}
	return runtimeClass, nil
}

func (r *Reconciler) reconcileVolcanoStack(ctx context.Context, nodeName string, vgpuCfg api.VGPUConfig, runtimeClass string) error {
	ns := r.cfg.Namespace

	// 1. volcano-vgpu-device-config ConfigMap
	cmClient := r.client.CoreV1().ConfigMaps(ns)
	if _, err := cmClient.Get(ctx, manifests.VolcanoDeviceConfigMapName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s configmap: %w", manifests.VolcanoDeviceConfigMapName, err)
		}
		if _, err := cmClient.Create(ctx, manifests.BuildVolcanoDeviceConfigMap(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s configmap: %w", manifests.VolcanoDeviceConfigMapName, err)
		}
	}

	// 2. volcano-vgpu-node-config ConfigMap (conflict-safe upsert; skips no-op writes)
	if err := r.reconcileVolcanoNodeConfigMap(ctx, nodeName, vgpuCfg); err != nil {
		return err
	}

	// 3. ServiceAccount
	saClient := r.client.CoreV1().ServiceAccounts(ns)
	if _, err := saClient.Get(ctx, manifests.VolcanoServiceAccountName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s serviceaccount: %w", manifests.VolcanoServiceAccountName, err)
		}
		if _, err := saClient.Create(ctx, manifests.BuildVolcanoServiceAccount(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s serviceaccount: %w", manifests.VolcanoServiceAccountName, err)
		}
	}

	// 4. ClusterRole
	crClient := r.client.RbacV1().ClusterRoles()
	if _, err := crClient.Get(ctx, manifests.VolcanoClusterRoleName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s clusterrole: %w", manifests.VolcanoClusterRoleName, err)
		}
		if _, err := crClient.Create(ctx, manifests.BuildVolcanoClusterRole(), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s clusterrole: %w", manifests.VolcanoClusterRoleName, err)
		}
	}

	// 5. ClusterRoleBinding
	crbClient := r.client.RbacV1().ClusterRoleBindings()
	if _, err := crbClient.Get(ctx, manifests.VolcanoClusterRoleBindingName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s clusterrolebinding: %w", manifests.VolcanoClusterRoleBindingName, err)
		}
		if _, err := crbClient.Create(ctx, manifests.BuildVolcanoClusterRoleBinding(ns), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s clusterrolebinding: %w", manifests.VolcanoClusterRoleBindingName, err)
		}
	}

	// 6. DaemonSet (conflict-safe create or guard existing scheduling)
	dsClient := r.client.AppsV1().DaemonSets(ns)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingDS, err := dsClient.Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			_, err = dsClient.Create(ctx, manifests.BuildVolcanoDaemonSet(ns, r.cfg.VolcanoImage, runtimeClass), metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				return apierrors.NewConflict(schema.GroupResource{Group: "apps", Resource: "daemonsets"}, manifests.VolcanoDaemonSetName, err)
			}
			return err
		}

		updatedDS := existingDS.DeepCopy()
		if manifests.EnsureVolcanoSchedulingGuard(updatedDS) {
			_, err = dsClient.Update(ctx, updatedDS, metav1.UpdateOptions{})
			return err
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("reconcile %s daemonset: %w", manifests.VolcanoDaemonSetName, err)
	}

	return nil
}

func (r *Reconciler) reconcileVolcanoNodeConfigMap(ctx context.Context, nodeName string, vgpuCfg api.VGPUConfig) error {
	cmClient := r.client.CoreV1().ConfigMaps(r.cfg.Namespace)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingNodeCM, err := cmClient.Get(ctx, manifests.VolcanoNodeConfigMapName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if apierrors.IsNotFound(err) {
			existingNodeCM = nil
		}

		desiredNodeCM, err := manifests.BuildVolcanoNodeConfigMap(r.cfg.Namespace, existingNodeCM, nodeName, vgpuCfg)
		if err != nil {
			return err
		}

		if existingNodeCM == nil {
			_, err := cmClient.Create(ctx, desiredNodeCM, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(err) {
				// Concurrent switch created the ConfigMap first; convert to Conflict so RetryOnConflict merges our entry.
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, manifests.VolcanoNodeConfigMapName, err)
			}
			return err
		}

		// Skip no-op updates to avoid unnecessary ConfigMap write churn on polling loops.
		if existingNodeCM.Data["config.json"] == desiredNodeCM.Data["config.json"] {
			return nil
		}
		_, err = cmClient.Update(ctx, desiredNodeCM, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("reconcile %s configmap: %w", manifests.VolcanoNodeConfigMapName, err)
	}
	return nil
}

func (r *Reconciler) findExternalNvidiaPluginPodOnNode(ctx context.Context, nodeName string) (string, error) {
	podList, err := r.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return "", fmt.Errorf("list pods on node %q for external plugin check: %w", nodeName, err)
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		// Skip the managed passthrough plugin pod in r.cfg.Namespace.
		if pod.Namespace == r.cfg.Namespace && pod.Labels[r.cfg.PassthroughPodLabelKey] == r.cfg.PassthroughPodLabelValue {
			continue
		}
		if manifests.IsNvidiaPassthroughPod(pod, r.cfg.PassthroughPodLabelKey, r.cfg.PassthroughPodLabelValue) {
			return fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), nil
		}
	}
	return "", nil
}

func (r *Reconciler) hasPluginPodOnNode(ctx context.Context, nodeName, labelKey, labelVal string) (bool, error) {
	podList, err := r.client.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{labelKey: labelVal}).String(),
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return false, fmt.Errorf("list plugin pods (%s=%s) on node %q: %w", labelKey, labelVal, nodeName, err)
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		return true, nil
	}
	return false, nil
}

func (r *Reconciler) isVolcanoReadyOnNode(ctx context.Context, node *corev1.Node) (bool, error) {
	qty, ok := node.Status.Allocatable[checker.ResourceVolcanoVGPUNum]
	if !ok || qty.Cmp(resource.MustParse("0")) <= 0 {
		return false, nil
	}

	podList, err := r.client.CoreV1().Pods(r.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{
			manifests.VolcanoPodLabelKey: manifests.VolcanoPodLabelValue,
		}).String(),
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", node.Name).String(),
	})
	if err != nil {
		return false, fmt.Errorf("list volcano pods on node %q: %w", node.Name, err)
	}

	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != node.Name {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase != corev1.PodRunning {
			continue
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				return true, nil
			}
		}
	}
	return false, nil
}

func (r *Reconciler) status(
	req api.SwitchRequest,
	currentMode api.GPUMode,
	phase api.SwitchPhase,
	reason string,
	message string,
	occupyingPods []string,
) api.SwitchStatus {
	return api.SwitchStatus{
		TaskID:        req.TaskID,
		ClusterID:     req.ClusterID,
		NodeName:      req.NodeName,
		CurrentMode:   currentMode,
		TargetMode:    req.TargetMode,
		Phase:         phase,
		Reason:        reason,
		Message:       message,
		OccupyingPods: occupyingPods,
		UpdatedAt:     r.now(),
	}
}

func currentNodeMode(node *corev1.Node) api.GPUMode {
	if node == nil {
		return ""
	}
	if mode := api.GPUMode(node.Labels[api.NodeGPUModeLabel]); mode != "" {
		return mode
	}
	if qty, ok := node.Status.Allocatable[checker.ResourceVolcanoVGPUNum]; ok && qty.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModeVGPU
	}
	if qty, ok := node.Status.Allocatable[checker.ResourceNvidiaGPU]; ok && qty.Cmp(resource.MustParse("0")) > 0 {
		return api.GPUModePassthrough
	}
	return ""
}
