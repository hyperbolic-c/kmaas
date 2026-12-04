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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// Config configures the generic accelerator mode-switch Reconciler and its built-in/custom drivers.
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
	// SwitchDrivers registers additional vendor ModeSwitchDrivers (e.g., Ascend NPU -> vNPU,
	// Hygon DCU -> vDCU, or reverse passthrough transitions). Custom drivers are checked before
	// the built-in NvidiaVolcanoDriver so hosts can either extend or override transitions.
	SwitchDrivers []ModeSwitchDriver
	Clock         func() time.Time
}

// Result is returned by Reconcile to communicate current status and whether to requeue.
type Result struct {
	Status       api.SwitchStatus
	RequeueAfter time.Duration
}

// Reconciler is the vendor-agnostic mode-switch state machine (SwitchEngine).
// It enforces all common safety invariants (timeout, TOCTOU-free Cordon + occupancy rollback,
// switching mode lifecycle, requeue polling, final Uncordon) while delegating vendor-specific
// plugin uninstall/install/verification to the matched ModeSwitchDriver.
type Reconciler struct {
	client  kubernetes.Interface
	cfg     Config
	drivers []ModeSwitchDriver
	now     func() time.Time
}

// New constructs a Reconciler with the built-in NvidiaVolcanoDriver plus any custom SwitchDrivers.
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
	if cfg.GPUDetector == nil {
		cfg.GPUDetector = checker.NewDefaultGPUDetector()
	}
	if cfg.Occupancy == nil {
		cfg.Occupancy = checker.NewKubeOccupancyChecker(client, cfg.Namespace)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}

	drivers := make([]ModeSwitchDriver, 0, len(cfg.SwitchDrivers)+1)
	for _, d := range cfg.SwitchDrivers {
		if d != nil {
			drivers = append(drivers, d)
		}
	}
	drivers = append(drivers, NewNvidiaVolcanoDriver(client, cfg))

	return &Reconciler{
		client:  client,
		cfg:     cfg,
		drivers: drivers,
		now:     clock,
	}
}

func (r *Reconciler) matchDriver(vendor api.AcceleratorVendor, fromMode, toMode api.GPUMode) ModeSwitchDriver {
	for _, d := range r.drivers {
		if d.Vendor() == vendor && d.Supports(fromMode, toMode) {
			return d
		}
	}
	return nil
}

// Reconcile executes one idempotent reconciliation pass for req.NodeName using the matched ModeSwitchDriver.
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

	vendor := req.EffectiveVendor()
	inProgress := node.Annotations[annotationSwitchInProgress] == "true"

	// Resolve driver using vendor and node's current mode.
	var driver ModeSwitchDriver
	var curMode api.GPUMode
	for _, d := range r.drivers {
		if d.Vendor() != vendor {
			continue
		}
		cm := d.CurrentMode(node)
		if d.Supports(cm, req.TargetMode) {
			driver = d
			curMode = cm
			break
		}
	}
	if driver == nil {
		return Result{
			Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonUnsupportedTransition,
				fmt.Sprintf("no switch driver registered for vendor=%q targetMode=%q", vendor, req.TargetMode), nil),
		}, nil
	}
	if err := driver.ValidateRequest(req); err != nil {
		return Result{
			Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonUnsupportedTransition, err.Error(), nil),
		}, nil
	}

	modeLabelKey := driver.ModeLabelKey()
	if strings.TrimSpace(modeLabelKey) == "" {
		modeLabelKey = api.NodeDeviceModeLabel(vendor)
	}

	// Step 1: Verify target accelerator hardware only before a switch commits.
	// Once inProgress is true, eviction of the source plugin can temporarily drop node capacity to 0.
	if !inProgress {
		ok, hwReason, detectDetail := driver.DetectHardware(ctx, node)
		if !ok {
			if hwReason == "" {
				hwReason = api.ReasonHardwareMismatch
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, hwReason,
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

	// Step 2: Idempotent fast-path if node is already explicitly labeled and healthy in TargetMode.
	if !inProgress && node.Labels[modeLabelKey] == string(req.TargetMode) {
		srcActive, _, err := driver.IsSourceActiveOnNode(ctx, req.NodeName)
		if err != nil {
			return Result{
				Status: r.status(req, req.TargetMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		targetReady, _, err := driver.IsTargetReadyOnNode(ctx, node, req)
		if err != nil {
			return Result{
				Status: r.status(req, req.TargetMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if !srcActive && targetReady {
			return Result{
				Status: r.status(req, req.TargetMode, api.PhaseSucceeded, api.ReasonAlreadyInTargetMode,
					fmt.Sprintf("node %q is already in %s mode", req.NodeName, req.TargetMode), nil),
			}, nil
		}
	}

	// Step 2b: Guard against conflicting external device plugin ownership before mutating node state.
	if !inProgress {
		conflict, err := driver.CheckExternalConflict(ctx, node, req)
		if err != nil {
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if conflict != "" {
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, api.ReasonExternalPluginManaged,
					fmt.Sprintf("switch terminated: %s", conflict), nil),
			}, nil
		}
	}

	// Step 3: Enforce driver-defined cluster-wide preconditions before mutating anything.
	if !inProgress {
		refuseReason, refuseDetail, err := driver.ValidateClusterGuards(ctx, node, req)
		if err != nil {
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
		if refuseReason != "" {
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, refuseReason, refuseDetail, nil),
			}, nil
		}
	}

	// Step 4: Cordon FIRST to close the TOCTOU window, then check accelerator occupancy,
	// rolling back our temporary cordon if any workload occupies the device.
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

		occupyingPods, err := driver.FindOccupyingPods(ctx, req.NodeName)
		if err != nil {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, fmt.Errorf("check device occupancy on node %q: %w", req.NodeName, err)
		}
		if len(occupyingPods) > 0 {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			busyReason := driver.DeviceInUseReason()
			if busyReason == "" {
				busyReason = api.ReasonDeviceInUse
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseTerminated, busyReason,
					fmt.Sprintf("switch terminated: accelerator on node %q is occupied by %d pod(s)", req.NodeName, len(occupyingPods)),
					occupyingPods),
			}, nil
		}

		node, err = r.commitSwitchStartOnNode(ctx, req.NodeName, modeLabelKey)
		if err != nil {
			if cordonedByUs {
				_ = r.rollbackCordonOnNode(ctx, req.NodeName)
			}
			return Result{
				Status: r.status(req, curMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
			}, err
		}
	}

	// Step 5: Deactivate source-mode device plugin on this node and wait for its pod(s) to exit.
	if err := driver.DeactivateSource(ctx, node, req); err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	srcActive, waitDetail, err := driver.IsSourceActiveOnNode(ctx, req.NodeName)
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}
	if srcActive {
		if waitDetail == "" {
			waitDetail = fmt.Sprintf("waiting for source device plugin pod on node %q to terminate", req.NodeName)
		}
		return Result{
			Status:       r.status(req, api.GPUModeSwitching, api.PhaseUninstallingOldPlugin, "", waitDetail, nil),
			RequeueAfter: r.cfg.RequeueInterval,
		}, nil
	}

	// Step 6: Activate target-mode device plugin stack and label node with TargetMode.
	if err := driver.ActivateTarget(ctx, node, req); err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	node, err = r.ensureNodeModeLabel(ctx, req.NodeName, modeLabelKey, req.TargetMode)
	if err != nil {
		return Result{
			Status: r.status(req, api.GPUModeSwitching, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	// Step 7: Verify target-mode device plugin pod is Ready and expected extended resources are advertised.
	ready, verifyDetail, err := driver.IsTargetReadyOnNode(ctx, node, req)
	if err != nil {
		return Result{
			Status: r.status(req, req.TargetMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}
	if !ready {
		if verifyDetail == "" {
			verifyDetail = fmt.Sprintf("waiting for target %s device plugin readiness on node %q", req.TargetMode, req.NodeName)
		}
		return Result{
			Status:       r.status(req, req.TargetMode, api.PhaseVerifying, "", verifyDetail, nil),
			RequeueAfter: r.cfg.RequeueInterval,
		}, nil
	}

	// Step 8: Complete switch and release any temporary cordon created by us.
	if _, err := r.finishSwitchOnNode(ctx, req.NodeName); err != nil {
		return Result{
			Status: r.status(req, req.TargetMode, api.PhaseFailed, api.ReasonReconcileError, err.Error(), nil),
		}, err
	}

	return Result{
		Status: r.status(req, req.TargetMode, api.PhaseSucceeded, api.ReasonSwitchSucceeded,
			fmt.Sprintf("node %q switched to %s mode successfully", req.NodeName, req.TargetMode), nil),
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

func (r *Reconciler) commitSwitchStartOnNode(ctx context.Context, nodeName, modeLabelKey string) (*corev1.Node, error) {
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
		updated.Labels[modeLabelKey] = string(api.GPUModeSwitching)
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

func (r *Reconciler) ensureNodeModeLabel(ctx context.Context, nodeName, modeLabelKey string, mode api.GPUMode) (*corev1.Node, error) {
	var resultNode *corev1.Node
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if n.Labels != nil && n.Labels[modeLabelKey] == string(mode) {
			resultNode = n
			return nil
		}
		updated := n.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}
		updated.Labels[modeLabelKey] = string(mode)
		out, err := r.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("update node %q mode label %s to %s: %w", nodeName, modeLabelKey, mode, err)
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
