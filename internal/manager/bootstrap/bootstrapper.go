package bootstrap

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

const (
	listPageLimit = 200
)

var zeroQuantity = resource.MustParse("0")

// Config configures the default NVIDIA passthrough device plugin bootstrapper.
type Config struct {
	ClusterID        string
	Enabled          bool
	Namespace        string
	DaemonSetName    string
	PodLabelKey      string
	PodLabelValue    string
	Image            string
	RuntimeClassName string
	NodeSelector     map[string]string
	FailOnInitError  bool
	RequeueInterval  time.Duration
	PassthroughMu    *sync.Mutex
	GPUDetector      checker.GPUDetector
	Clock            func() time.Time
}

// Result communicates the current bootstrap status and whether another pass is needed.
type Result struct {
	Status       api.PassthroughBootstrapStatus
	RequeueAfter time.Duration
}

// Bootstrapper ensures a default NVIDIA passthrough device plugin is installed when
// maas-manager initializes on a fresh cluster, while safeguarding pre-existing,
// GPU-Operator-managed, and pure-vGPU clusters.
type Bootstrapper struct {
	client      kubernetes.Interface
	cfg         Config
	gpuDetector checker.GPUDetector
	now         func() time.Time

	mu               sync.Mutex
	createdByThisRun bool
}

// New constructs a Bootstrapper with sane defaults for omitted fields.
func New(client kubernetes.Interface, cfg Config) *Bootstrapper {
	if strings.TrimSpace(cfg.Namespace) == "" {
		cfg.Namespace = manifests.DefaultPluginNamespace
	}
	if strings.TrimSpace(cfg.DaemonSetName) == "" {
		cfg.DaemonSetName = manifests.PassthroughDaemonSetName
	}
	if strings.TrimSpace(cfg.PodLabelKey) == "" {
		cfg.PodLabelKey = manifests.PassthroughPodLabelKey
	}
	if strings.TrimSpace(cfg.PodLabelValue) == "" {
		cfg.PodLabelValue = manifests.PassthroughPodLabelValue
	}
	if strings.TrimSpace(cfg.Image) == "" {
		cfg.Image = manifests.DefaultPassthroughImage
	}
	if cfg.RequeueInterval <= 0 {
		cfg.RequeueInterval = 3 * time.Second
	}
	if cfg.PassthroughMu == nil {
		cfg.PassthroughMu = &sync.Mutex{}
	}
	if len(cfg.NodeSelector) > 0 {
		copied := make(map[string]string, len(cfg.NodeSelector))
		for k, v := range cfg.NodeSelector {
			copied[k] = v
		}
		cfg.NodeSelector = copied
	}
	detector := cfg.GPUDetector
	if detector == nil {
		detector = checker.NewDefaultGPUDetector()
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Bootstrapper{
		client:      client,
		cfg:         cfg,
		gpuDetector: detector,
		now:         clock,
	}
}

// ApplySpec dynamically updates mutable passthrough bootstrap settings (e.g., from PG pull-sync).
func (b *Bootstrapper) ApplySpec(spec api.PassthroughBootstrapSpec) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cfg.Enabled = spec.Enabled
	if strings.TrimSpace(spec.Image) != "" {
		b.cfg.Image = strings.TrimSpace(spec.Image)
	}
	b.cfg.RuntimeClassName = strings.TrimSpace(spec.RuntimeClassName)
	if len(spec.NodeSelector) > 0 {
		copied := make(map[string]string, len(spec.NodeSelector))
		for k, v := range spec.NodeSelector {
			copied[k] = v
		}
		b.cfg.NodeSelector = copied
	} else {
		b.cfg.NodeSelector = nil
	}
	if spec.FailOnInitError != nil {
		b.cfg.FailOnInitError = *spec.FailOnInitError
	}
}

func (b *Bootstrapper) snapshotMutableConfig() (enabled bool, image, runtimeClass string, nodeSelector map[string]string, failOnInitErr bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	enabled = b.cfg.Enabled
	image = b.cfg.Image
	runtimeClass = b.cfg.RuntimeClassName
	failOnInitErr = b.cfg.FailOnInitError
	if len(b.cfg.NodeSelector) > 0 {
		nodeSelector = make(map[string]string, len(b.cfg.NodeSelector))
		for k, v := range b.cfg.NodeSelector {
			nodeSelector[k] = v
		}
	}
	return enabled, image, runtimeClass, nodeSelector, failOnInitErr
}

// Reconcile performs one idempotent bootstrap pass.
func (b *Bootstrapper) Reconcile(ctx context.Context) (Result, error) {
	enabled, cfgImage, cfgRuntimeClass, cfgNodeSelector, cfgFailOnInit := b.snapshotMutableConfig()

	// Guard 1: Explicitly disabled via configuration.
	if !enabled {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseDisabled,
				api.ReasonBootstrapDisabled,
				0, 0,
				"default passthrough device plugin installation is disabled",
			),
		}, nil
	}

	dsClient := b.client.AppsV1().DaemonSets(b.cfg.Namespace)
	existingDS, err := dsClient.Get(ctx, b.cfg.DaemonSetName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to inspect %s daemonset: %v", b.cfg.DaemonSetName, err),
			),
		}, fmt.Errorf("get %s daemonset: %w", b.cfg.DaemonSetName, err)
	}

	// Guard 2: DaemonSet already exists.
	// - If managed by maas-manager (including after restart or concurrent AlreadyExists),
	//   resume read-only rollout & GPU registration tracking until Ready.
	// - If unmanaged (pre-existing external/user DS), preserve untouched and settle as AlreadyPresent.
	if err == nil {
		return b.evaluateExistingDaemonSet(ctx, existingDS, cfgImage)
	}

	// Guard 2b: Check persisted cluster-level delete intent (survives restarts across delete-daemonset)
	// as well as in-memory creation tracking so bootstrap never fights delete-daemonset.
	stateCM, err := b.getBootstrapStateConfigMap(ctx)
	if err != nil {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to read %s state configmap: %v", manifests.PassthroughStateConfigMapName, err),
			),
		}, err
	}
	if b.wasCreatedByThisRun() || (stateCM != nil && stateCM.Data[manifests.StateKeyPassthroughDeleted] == "true") {
		return Result{
			Status: b.status(
				cfgImage,
				true,
				api.PassthroughPhaseSkipped,
				api.ReasonVGPUOnlyCluster,
				0, 0,
				fmt.Sprintf("passthrough device plugin %s was intentionally removed; skipping recreation", b.cfg.DaemonSetName),
			),
		}, nil
	}

	// Guard 3: Detect any external NVIDIA passthrough device plugin (DaemonSet-first, paginated,
	// with kubelet device-plugin mount evidence) to avoid nvidia.sock conflicts and false positives.
	extWorkload, err := b.findExternalNvidiaPluginWorkload(ctx)
	if err != nil {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to scan for external nvidia device plugin workloads: %v", err),
			),
		}, err
	}
	if extWorkload != "" {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseSkipped,
				api.ReasonExternalPluginDetected,
				0, 0,
				fmt.Sprintf("detected existing external nvidia device plugin %s; skipping default passthrough installation", extWorkload),
			),
		}, nil
	}

	// Guard 4: Per-node vGPU & mixed-cluster inspection:
	// - Skip if any node reports volcano.sh/vgpu-number without maas.sangfor.com/gpu-mode=vgpu
	//   (unlabeled vGPU node would conflict with default passthrough DS).
	// - Skip if volcano-device-plugin exists and no node needs passthrough.
	// - Allow mixed clusters where unlabeled NVIDIA GPU nodes coexist with labeled vGPU nodes.
	skipMsg, err := b.checkVGPUClusterSkipReason(ctx)
	if err != nil {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to inspect cluster vGPU state: %v", err),
			),
		}, err
	}
	if skipMsg != "" {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseSkipped,
				api.ReasonVGPUOnlyCluster,
				0, 0,
				skipMsg,
			),
		}, nil
	}

	// Step 5: Serialize delete-intent re-check + DS creation with reconciler's delete-daemonset (H4).
	b.cfg.PassthroughMu.Lock()
	defer b.cfg.PassthroughMu.Unlock()

	if stateAfterLock, cmErr := b.getBootstrapStateConfigMap(ctx); cmErr != nil {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to re-check %s state configmap: %v", manifests.PassthroughStateConfigMapName, cmErr),
			),
		}, cmErr
	} else if stateAfterLock != nil && stateAfterLock.Data[manifests.StateKeyPassthroughDeleted] == "true" {
		return Result{
			Status: b.status(
				cfgImage,
				true,
				api.PassthroughPhaseSkipped,
				api.ReasonVGPUOnlyCluster,
				0, 0,
				fmt.Sprintf("passthrough device plugin %s was intentionally removed; skipping recreation", b.cfg.DaemonSetName),
			),
		}, nil
	}

	// Install minimal ServiceAccount + default NVIDIA passthrough DaemonSet.
	if err := b.ensureServiceAccount(ctx); err != nil {
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				err.Error(),
			),
		}, err
	}

	failOnInit := cfgFailOnInit
	desiredDS := manifests.BuildPassthroughDaemonSet(manifests.PassthroughOptions{
		Namespace:        b.cfg.Namespace,
		DaemonSetName:    b.cfg.DaemonSetName,
		PodLabelKey:      b.cfg.PodLabelKey,
		PodLabelValue:    b.cfg.PodLabelValue,
		Image:            cfgImage,
		RuntimeClassName: cfgRuntimeClass,
		NodeSelector:     cfgNodeSelector,
		FailOnInitError:  &failOnInit,
	})

	createdDS, err := dsClient.Create(ctx, desiredDS, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			cur, getErr := dsClient.Get(ctx, b.cfg.DaemonSetName, metav1.GetOptions{})
			if getErr != nil {
				return Result{
					Status: b.status(
						cfgImage,
						false,
						api.PassthroughPhaseFailed,
						api.ReasonBootstrapError,
						0, 0,
						getErr.Error(),
					),
				}, fmt.Errorf("get existing %s daemonset after AlreadyExists: %w", b.cfg.DaemonSetName, getErr)
			}
			// Unified handling: if MaaS-owned, track rollout to Ready; if unmanaged, report AlreadyPresent.
			return b.evaluateExistingDaemonSet(ctx, cur, cfgImage)
		}
		return Result{
			Status: b.status(
				cfgImage,
				false,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				0, 0,
				fmt.Sprintf("failed to create %s daemonset: %v", b.cfg.DaemonSetName, err),
			),
		}, fmt.Errorf("create %s daemonset: %w", b.cfg.DaemonSetName, err)
	}

	b.markCreatedByThisRun()
	_ = b.recordManagedDaemonSetUID(ctx, string(createdDS.UID))

	return b.evaluateManagedRollout(ctx, createdDS, cfgImage)
}

func (b *Bootstrapper) evaluateExistingDaemonSet(ctx context.Context, ds *appsv1.DaemonSet, fallbackImage string) (Result, error) {
	img := firstContainerImage(ds, fallbackImage)
	managed := manifests.IsManagedByMaas(ds)
	desired := ds.Status.DesiredNumberScheduled
	ready := ds.Status.NumberReady

	if managed {
		if ds.UID != "" {
			_ = b.recordManagedDaemonSetUID(ctx, string(ds.UID))
		}
		return b.evaluateManagedRollout(ctx, ds, fallbackImage)
	}

	// Pre-existing unmanaged DaemonSet: never overwrite or trigger unexpected restarts.
	return Result{
		Status: b.status(
			img,
			false,
			api.PassthroughPhaseAlreadyPresent,
			api.ReasonPassthroughAlreadyPresent,
			desired, ready,
			fmt.Sprintf("passthrough device plugin %s already exists in namespace %s; preserving existing configuration",
				b.cfg.DaemonSetName, b.cfg.Namespace),
		),
	}, nil
}

func (b *Bootstrapper) evaluateManagedRollout(ctx context.Context, ds *appsv1.DaemonSet, fallbackImage string) (Result, error) {
	img := firstContainerImage(ds, fallbackImage)
	desired := ds.Status.DesiredNumberScheduled
	ready := ds.Status.NumberReady

	// 1. Wait for DaemonSet controller to observe the latest generation.
	if ds.Generation > 0 && ds.Status.ObservedGeneration < ds.Generation {
		return Result{
			Status: b.status(
				img,
				true,
				api.PassthroughPhaseInstalling,
				api.ReasonPassthroughInstalled,
				desired, ready,
				fmt.Sprintf("waiting for controller to observe %s daemonset generation %d", b.cfg.DaemonSetName, ds.Generation),
			),
			RequeueAfter: b.cfg.RequeueInterval,
		}, nil
	}

	// 2. Do not mark 0/0 as settled Ready; wait for target nodes to match and schedule.
	if desired == 0 {
		return Result{
			Status: b.status(
				img,
				true,
				api.PassthroughPhaseInstalling,
				api.ReasonWaitingForTargetNodes,
				desired, ready,
				fmt.Sprintf("%s daemonset has 0 target nodes scheduled; waiting for eligible nodes", b.cfg.DaemonSetName),
			),
			RequeueAfter: b.cfg.RequeueInterval,
		}, nil
	}

	// 3. Verify rollout completeness: Updated, Ready, and Available must all meet Desired.
	if ds.Status.UpdatedNumberScheduled < desired ||
		ds.Status.NumberReady < desired ||
		ds.Status.NumberAvailable < desired {
		return Result{
			Status: b.status(
				img,
				true,
				api.PassthroughPhaseInstalling,
				api.ReasonPassthroughInstalled,
				desired, ready,
				fmt.Sprintf("waiting for %s daemonset rollout (updated=%d ready=%d available=%d desired=%d)",
					b.cfg.DaemonSetName, ds.Status.UpdatedNumberScheduled, ready, ds.Status.NumberAvailable, desired),
			),
			RequeueAfter: b.cfg.RequeueInterval,
		}, nil
	}

	// 4. Verify expected passthrough NVIDIA GPU nodes actually register nvidia.com/gpu > 0
	// (prevents false Ready when FAIL_ON_INIT_ERROR=false masks missing NVIDIA RuntimeClass/driver).
	missingGPUNodes, err := b.findExpectedGPUNodesWithoutNvidiaResource(ctx, ds)
	if err != nil {
		return Result{
			Status: b.status(
				img,
				true,
				api.PassthroughPhaseFailed,
				api.ReasonBootstrapError,
				desired, ready,
				fmt.Sprintf("failed to verify nvidia.com/gpu registration on nodes: %v", err),
			),
		}, err
	}
	if len(missingGPUNodes) > 0 {
		return Result{
			Status: b.status(
				img,
				true,
				api.PassthroughPhaseInstalling,
				api.ReasonWaitingForGPUResources,
				desired, ready,
				fmt.Sprintf("%s pods are running (%d/%d), but expected NVIDIA node(s) still report 0 %s (check NVIDIA driver or --passthrough-runtime-class): %s",
					b.cfg.DaemonSetName, ready, desired, checker.ResourceNvidiaGPU, strings.Join(missingGPUNodes, ", ")),
			),
			RequeueAfter: b.cfg.RequeueInterval,
		}, nil
	}

	return Result{
		Status: b.status(
			img,
			true,
			api.PassthroughPhaseReady,
			api.ReasonPassthroughInstalled,
			desired, ready,
			fmt.Sprintf("default passthrough device plugin %s is ready (%d/%d nodes)", b.cfg.DaemonSetName, ready, desired),
		),
	}, nil
}

func (b *Bootstrapper) findExpectedGPUNodesWithoutNvidiaResource(ctx context.Context, ds *appsv1.DaemonSet) ([]string, error) {
	nodes, err := b.listAllNodes(ctx)
	if err != nil {
		return nil, err
	}
	selector := ds.Spec.Template.Spec.NodeSelector
	var missing []string
	for i := range nodes {
		n := &nodes[i]
		mode := n.Labels[api.NodeGPUModeLabel]
		if mode == string(api.GPUModeVGPU) || mode == string(api.GPUModeSwitching) {
			continue
		}
		if len(selector) > 0 && !nodeMatchesSelector(n, selector) {
			continue
		}
		if !isExpectedPassthroughNvidiaHardwareNode(n) {
			continue
		}
		if !hasPositiveResource(n.Status.Allocatable, checker.ResourceNvidiaGPU) {
			missing = append(missing, n.Name)
		}
	}
	sort.Strings(missing)
	return missing, nil
}

func (b *Bootstrapper) ensureServiceAccount(ctx context.Context) error {
	saClient := b.client.CoreV1().ServiceAccounts(b.cfg.Namespace)
	if _, err := saClient.Get(ctx, manifests.PassthroughServiceAccountName, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get %s serviceaccount: %w", manifests.PassthroughServiceAccountName, err)
		}
		if _, err := saClient.Create(ctx, manifests.BuildPassthroughServiceAccount(b.cfg.Namespace), metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create %s serviceaccount: %w", manifests.PassthroughServiceAccountName, err)
		}
	}
	return nil
}

// findExternalNvidiaPluginWorkload checks cluster-wide DaemonSets first (paginated, low memory,
// catches 0-Pod external DaemonSets such as Helm/GPU Operator awaiting NFD labels) and then
// performs targeted server-side label-filtered Pod queries as a fallback for static/standalone pods.
func (b *Bootstrapper) findExternalNvidiaPluginWorkload(ctx context.Context) (string, error) {
	// 1. DaemonSet-first paginated scan across all namespaces.
	var dsContinue string
	for {
		dsList, err := b.client.AppsV1().DaemonSets(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			Limit:    listPageLimit,
			Continue: dsContinue,
		})
		if err != nil {
			return "", fmt.Errorf("list daemonsets for external nvidia device plugin detection: %w", err)
		}
		for i := range dsList.Items {
			ds := &dsList.Items[i]
			if ds.Namespace == b.cfg.Namespace && ds.Name == b.cfg.DaemonSetName {
				continue
			}
			if manifests.IsNvidiaPassthroughDaemonSet(ds, b.cfg.PodLabelKey, b.cfg.PodLabelValue) {
				return fmt.Sprintf("daemonset %s/%s", ds.Namespace, ds.Name), nil
			}
		}
		if dsList.Continue == "" {
			break
		}
		dsContinue = dsList.Continue
	}

	// 2. Targeted label-filtered paginated Pod scan (never lists all cluster pods).
	labelSelectors := buildExternalPluginLabelSelectors(b.cfg.PodLabelKey, b.cfg.PodLabelValue)
	for _, sel := range labelSelectors {
		var podContinue string
		for {
			podList, err := b.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
				LabelSelector: sel,
				Limit:         listPageLimit,
				Continue:      podContinue,
			})
			if err != nil {
				return "", fmt.Errorf("list pods (%s) for external nvidia device plugin detection: %w", sel, err)
			}
			for i := range podList.Items {
				pod := &podList.Items[i]
				if pod.DeletionTimestamp != nil {
					continue
				}
				if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
					continue
				}
				if manifests.IsNvidiaPassthroughPod(pod, b.cfg.PodLabelKey, b.cfg.PodLabelValue) {
					return fmt.Sprintf("pod %s/%s", pod.Namespace, pod.Name), nil
				}
			}
			if podList.Continue == "" {
				break
			}
			podContinue = podList.Continue
		}
	}

	return "", nil
}

func buildExternalPluginLabelSelectors(podLabelKey, podLabelValue string) []string {
	candidates := []string{
		"app=nvidia-device-plugin-daemonset",
		"app=nvidia-device-plugin",
		"app.kubernetes.io/name=nvidia-device-plugin",
		labels.SelectorFromSet(labels.Set{manifests.PassthroughPodLabelKey: manifests.PassthroughPodLabelValue}).String(),
	}
	if podLabelKey != "" && podLabelValue != "" {
		custom := labels.SelectorFromSet(labels.Set{podLabelKey: podLabelValue}).String()
		candidates = append(candidates, custom)
	}
	seen := make(map[string]struct{}, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if _, ok := seen[c]; ok {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out
}

func (b *Bootstrapper) checkVGPUClusterSkipReason(ctx context.Context) (string, error) {
	volcanoExists := false
	if _, err := b.client.AppsV1().DaemonSets(b.cfg.Namespace).Get(ctx, manifests.VolcanoDaemonSetName, metav1.GetOptions{}); err == nil {
		volcanoExists = true
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("get %s daemonset: %w", manifests.VolcanoDaemonSetName, err)
	}

	nodes, err := b.listAllNodes(ctx)
	if err != nil {
		return "", err
	}

	var unlabeledVGPUNodes []string
	hasLabeledVGPUNode := false
	hasPassthroughCandidate := false

	for i := range nodes {
		n := &nodes[i]
		mode := n.Labels[api.NodeGPUModeLabel]
		hasVGPUResource := hasPositiveResource(n.Status.Capacity, checker.ResourceVolcanoVGPUNum) ||
			hasPositiveResource(n.Status.Allocatable, checker.ResourceVolcanoVGPUNum)

		// If a node advertises volcano vGPU resources without MaaS's vgpu/switching label,
		// installing default passthrough DS would schedule onto that vGPU node and conflict.
		if hasVGPUResource && mode != string(api.GPUModeVGPU) && mode != string(api.GPUModeSwitching) {
			unlabeledVGPUNodes = append(unlabeledVGPUNodes, n.Name)
			continue
		}

		if mode == string(api.GPUModeVGPU) || mode == string(api.GPUModeSwitching) {
			hasLabeledVGPUNode = true
			continue
		}

		if mode == string(api.GPUModePassthrough) {
			hasPassthroughCandidate = true
			continue
		}

		if isNvidia, _ := b.gpuDetector.IsNvidiaNode(ctx, n); isNvidia && !hasVGPUResource {
			hasPassthroughCandidate = true
		}
	}

	if len(unlabeledVGPUNodes) > 0 {
		sort.Strings(unlabeledVGPUNodes)
		return fmt.Sprintf("detected unlabeled vGPU node(s) advertising %s (%s); skipping default passthrough installation to avoid plugin conflict",
			checker.ResourceVolcanoVGPUNum, strings.Join(unlabeledVGPUNodes, ", ")), nil
	}

	if (volcanoExists || hasLabeledVGPUNode) && !hasPassthroughCandidate {
		return fmt.Sprintf("%s is active and no non-vGPU NVIDIA passthrough nodes were found; skipping default passthrough installation",
			manifests.VolcanoDaemonSetName), nil
	}

	return "", nil
}

func (b *Bootstrapper) listAllNodes(ctx context.Context) ([]corev1.Node, error) {
	var all []corev1.Node
	var cont string
	for {
		list, err := b.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
			Limit:    listPageLimit,
			Continue: cont,
		})
		if err != nil {
			return nil, fmt.Errorf("list nodes: %w", err)
		}
		all = append(all, list.Items...)
		if list.Continue == "" {
			break
		}
		cont = list.Continue
	}
	return all, nil
}

func (b *Bootstrapper) getBootstrapStateConfigMap(ctx context.Context) (*corev1.ConfigMap, error) {
	cm, err := b.client.CoreV1().ConfigMaps(b.cfg.Namespace).Get(ctx, manifests.PassthroughStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return cm, nil
}

func (b *Bootstrapper) recordManagedDaemonSetUID(ctx context.Context, uid string) error {
	if strings.TrimSpace(uid) == "" {
		return nil
	}
	cmClient := b.client.CoreV1().ConfigMaps(b.cfg.Namespace)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, err := cmClient.Get(ctx, manifests.PassthroughStateConfigMapName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      manifests.PassthroughStateConfigMapName,
					Namespace: b.cfg.Namespace,
					Labels: map[string]string{
						manifests.LabelManagedBy: manifests.ManagedByMaasManager,
					},
				},
				Data: map[string]string{
					manifests.StateKeyManagedDaemonSetUID: uid,
				},
			}
			_, createErr := cmClient.Create(ctx, cm, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(createErr) {
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, manifests.PassthroughStateConfigMapName, createErr)
			}
			return createErr
		}
		if existing.Data != nil && existing.Data[manifests.StateKeyManagedDaemonSetUID] == uid {
			return nil
		}
		updated := existing.DeepCopy()
		if updated.Data == nil {
			updated.Data = map[string]string{}
		}
		updated.Data[manifests.StateKeyManagedDaemonSetUID] = uid
		_, err = cmClient.Update(ctx, updated, metav1.UpdateOptions{})
		return err
	})
}

func (b *Bootstrapper) wasCreatedByThisRun() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.createdByThisRun
}

func (b *Bootstrapper) markCreatedByThisRun() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.createdByThisRun = true
}

func (b *Bootstrapper) status(
	image string,
	managedByMaas bool,
	phase api.PassthroughBootstrapPhase,
	reason string,
	desired, ready int32,
	message string,
) api.PassthroughBootstrapStatus {
	return api.PassthroughBootstrapStatus{
		ClusterID:     b.cfg.ClusterID,
		DaemonSetName: b.cfg.DaemonSetName,
		Namespace:     b.cfg.Namespace,
		Image:         image,
		ManagedByMaas: managedByMaas,
		Phase:         phase,
		Reason:        reason,
		DesiredNodes:  desired,
		ReadyNodes:    ready,
		Message:       message,
		UpdatedAt:     b.now(),
	}
}

func firstContainerImage(ds *appsv1.DaemonSet, fallback string) string {
	if ds != nil && len(ds.Spec.Template.Spec.Containers) > 0 && strings.TrimSpace(ds.Spec.Template.Spec.Containers[0].Image) != "" {
		return ds.Spec.Template.Spec.Containers[0].Image
	}
	return fallback
}

func isExpectedPassthroughNvidiaHardwareNode(node *corev1.Node) bool {
	if node == nil || node.Labels == nil {
		return false
	}
	if node.Labels[api.NodeGPUModeLabel] == string(api.GPUModePassthrough) {
		return true
	}
	if strings.EqualFold(node.Labels[checker.LabelNvidiaGPUPresent], "true") {
		return true
	}
	if strings.EqualFold(node.Labels[checker.LabelNFDPCI10DEPresent], "true") {
		return true
	}
	if strings.TrimSpace(node.Labels[checker.LabelNvidiaGPUProduct]) != "" {
		return true
	}
	return false
}

func nodeMatchesSelector(node *corev1.Node, selector map[string]string) bool {
	for k, v := range selector {
		if node.Labels == nil {
			return false
		}
		got, ok := node.Labels[k]
		if !ok || got != v {
			return false
		}
	}
	return true
}

func hasPositiveResource(list corev1.ResourceList, name corev1.ResourceName) bool {
	if list == nil {
		return false
	}
	qty, ok := list[name]
	if !ok {
		return false
	}
	return qty.Cmp(zeroQuantity) > 0
}
