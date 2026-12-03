package devicestack

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

// Config configures the multi-architecture DeviceStack reconciler.
type Config struct {
	ClusterID          string
	ConfigNamespace    string
	ConfigMapName      string
	StateNamespace     string
	PluginNamespace    string
	NvidiaImage        string
	NvidiaRuntimeClass string
	RequeueInterval    time.Duration
	Clock              func() time.Time
}

// Result is returned by ReconcileNode to indicate the persisted DeviceStackState and requeue policy.
type Result struct {
	State        *v1alpha1.DeviceStackState
	RequeueAfter time.Duration
}

// Reconciler matches reported node hardware against the device-stack ConfigMap,
// reconciles the required Kubernetes components per profile, and persists live
// status to the DeviceStackState CRD.
type Reconciler struct {
	kube  kubernetes.Interface
	state StateClient
	cfg   Config
	now   func() time.Time
}

// NewReconciler constructs a device stack Reconciler with defaults.
func NewReconciler(kube kubernetes.Interface, state StateClient, cfg Config) *Reconciler {
	if strings.TrimSpace(cfg.ConfigNamespace) == "" {
		cfg.ConfigNamespace = DefaultConfigMapNamespace
	}
	if strings.TrimSpace(cfg.ConfigMapName) == "" {
		cfg.ConfigMapName = DefaultConfigMapName
	}
	if strings.TrimSpace(cfg.StateNamespace) == "" {
		cfg.StateNamespace = v1alpha1.DefaultCRDNamespace
	}
	if strings.TrimSpace(cfg.PluginNamespace) == "" {
		cfg.PluginNamespace = manifests.DefaultPluginNamespace
	}
	if strings.TrimSpace(cfg.NvidiaImage) == "" {
		cfg.NvidiaImage = manifests.DefaultPassthroughImage
	}
	if cfg.RequeueInterval <= 0 {
		cfg.RequeueInterval = 3 * time.Second
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Reconciler{
		kube:  kube,
		state: state,
		cfg:   cfg,
		now:   clock,
	}
}

// EnsureConfigMap guarantees maas-device-stack-config exists in ConfigNamespace without overwriting user edits.
func (r *Reconciler) EnsureConfigMap(ctx context.Context) (*corev1.ConfigMap, error) {
	cmClient := r.kube.CoreV1().ConfigMaps(r.cfg.ConfigNamespace)
	cm, err := cmClient.Get(ctx, r.cfg.ConfigMapName, metav1.GetOptions{})
	if err == nil {
		return cm, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("get %s/%s configmap: %w", r.cfg.ConfigNamespace, r.cfg.ConfigMapName, err)
	}
	desired, err := BuildDefaultConfigMap(
		r.cfg.ConfigNamespace,
		r.cfg.ConfigMapName,
		r.cfg.PluginNamespace,
		r.cfg.NvidiaImage,
		r.cfg.NvidiaRuntimeClass,
	)
	if err != nil {
		return nil, err
	}
	created, err := cmClient.Create(ctx, desired, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return cmClient.Get(ctx, r.cfg.ConfigMapName, metav1.GetOptions{})
		}
		return nil, fmt.Errorf("create %s/%s configmap: %w", r.cfg.ConfigNamespace, r.cfg.ConfigMapName, err)
	}
	return created, nil
}

// ReconcileNode reconciles device stack components for one node based on its hardware report
// and persists the resulting DeviceStackState CRD.
func (r *Reconciler) ReconcileNode(ctx context.Context, report api.NodeHardwareReport) (Result, error) {
	if err := report.Validate(); err != nil {
		return Result{}, fmt.Errorf("invalid hardware report: %w", err)
	}
	if report.ClusterID == "" {
		report.ClusterID = r.cfg.ClusterID
	}

	cm, err := r.EnsureConfigMap(ctx)
	if err != nil {
		return Result{}, err
	}
	stackCfg, cfgHash, err := ParseConfigMap(cm)
	if err != nil {
		return Result{}, err
	}

	matched := stackCfg.MatchProfiles(report)
	matchedNames := make([]string, 0, len(matched))
	for _, p := range matched {
		matchedNames = append(matchedNames, p.Name)
	}

	node, err := r.syncNodeLabels(ctx, report, matchedNames)
	if err != nil {
		return Result{}, err
	}

	nowTime := metav1.NewTime(r.now())
	desiredState := &v1alpha1.DeviceStackState{
		ObjectMeta: metav1.ObjectMeta{
			Name:      report.NodeName,
			Namespace: r.cfg.StateNamespace,
		},
		Spec: v1alpha1.DeviceStackStateSpec{
			NodeName:        report.NodeName,
			ClusterID:       report.ClusterID,
			DesiredProfiles: matchedNames,
			ConfigHash:      cfgHash,
		},
		Status: v1alpha1.DeviceStackStateStatus{
			Hardware:          &report,
			MatchedProfiles:   matchedNames,
			ProfilesSummary:   joinOrNone(matchedNames),
			LastReconcileTime: &nowTime,
		},
	}

	// Case A: Node has no accelerators reported.
	if len(report.Vendors()) == 0 {
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReady
		desiredState.Status.ComponentsSummary = "0/0"
		desiredState.Status.Message = fmt.Sprintf("no accelerator devices detected on %s node %q", report.Arch, report.NodeName)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, true, "NoAcceleratorDetected", desiredState.Status.Message)
		saved, err := r.persistState(ctx, desiredState)
		return Result{State: saved}, err
	}

	// Case B: Node has accelerators, but no matching profile in ConfigMap.
	if len(matched) == 0 {
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseUnsupported
		desiredState.Status.ComponentsSummary = "0/0"
		desiredState.Status.Message = fmt.Sprintf("no device stack profile configured for hardware keys %v", report.ProfileKeys())
		desiredState.Status.Conditions = buildConditions(nowTime, true, false, false, "NoMatchingProfile", desiredState.Status.Message)
		saved, err := r.persistState(ctx, desiredState)
		return Result{State: saved}, err
	}

	// Case C: Reconcile every enabled component across matched profiles.
	var compStates []v1alpha1.ComponentState
	readyCount := 0
	totalCount := 0
	needsRequeue := false
	hasFailed := false

	for _, profile := range matched {
		for _, comp := range profile.Components {
			if !comp.IsEnabled() {
				compStates = append(compStates, v1alpha1.ComponentState{
					Name:               comp.Name,
					Profile:            profile.Name,
					Kind:               comp.EffectiveKind(),
					Namespace:          comp.EffectiveNamespace(r.cfg.PluginNamespace),
					ResourceName:       comp.EffectiveResourceName(),
					Image:              comp.Image,
					Phase:              v1alpha1.ComponentPhaseSkipped,
					Reason:             "DisabledInConfig",
					Message:            "component is disabled in device stack config",
					LastTransitionTime: &nowTime,
				})
				continue
			}

			totalCount++
			cs, compRequeue, err := r.reconcileComponent(ctx, node, profile.Name, comp, nowTime)
			if err != nil {
				hasFailed = true
				cs = v1alpha1.ComponentState{
					Name:               comp.Name,
					Profile:            profile.Name,
					Kind:               comp.EffectiveKind(),
					Namespace:          comp.EffectiveNamespace(r.cfg.PluginNamespace),
					ResourceName:       comp.EffectiveResourceName(),
					Image:              comp.Image,
					Phase:              v1alpha1.ComponentPhaseFailed,
					Reason:             "ReconcileError",
					Message:            err.Error(),
					LastTransitionTime: &nowTime,
				}
			}
			if cs.Phase == v1alpha1.ComponentPhaseReady || cs.Phase == v1alpha1.ComponentPhaseSkipped {
				readyCount++
			}
			if compRequeue {
				needsRequeue = true
			}
			compStates = append(compStates, cs)
		}
	}

	desiredState.Status.Components = compStates
	desiredState.Status.ComponentsSummary = fmt.Sprintf("%d/%d", readyCount, totalCount)

	switch {
	case hasFailed:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseDegraded
		desiredState.Status.Message = fmt.Sprintf("one or more device stack components failed on node %q (%d/%d ready)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, false, "ComponentReconcileFailed", desiredState.Status.Message)
		needsRequeue = true
	case needsRequeue || readyCount < totalCount:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReconciling
		desiredState.Status.Message = fmt.Sprintf("reconciling device stack components on node %q (%d/%d ready)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, false, "ComponentsInstalling", desiredState.Status.Message)
		needsRequeue = true
	default:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReady
		desiredState.Status.Message = fmt.Sprintf("all device stack components ready on node %q (%d/%d)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, true, "AllComponentsReady", desiredState.Status.Message)
	}

	saved, err := r.persistState(ctx, desiredState)
	if err != nil {
		return Result{State: desiredState}, err
	}

	var requeueAfter time.Duration
	if needsRequeue {
		requeueAfter = r.cfg.RequeueInterval
	}
	return Result{State: saved, RequeueAfter: requeueAfter}, nil
}

func (r *Reconciler) reconcileComponent(
	ctx context.Context,
	node *corev1.Node,
	profileName string,
	comp ComponentSpec,
	nowTime metav1.Time,
) (v1alpha1.ComponentState, bool, error) {
	ns := comp.EffectiveNamespace(r.cfg.PluginNamespace)
	dsName := comp.EffectiveResourceName()

	// Special guards for NVIDIA passthrough component to coexist cleanly with vGPU mode & external plugins.
	if comp.Template == TemplateNvidiaPassthrough {
		if mode := node.Labels[api.NodeGPUModeLabel]; mode == string(api.GPUModeVGPU) || mode == string(api.GPUModeSwitching) {
			return v1alpha1.ComponentState{
				Name:               comp.Name,
				Profile:            profileName,
				Kind:               comp.EffectiveKind(),
				Namespace:          ns,
				ResourceName:       dsName,
				Image:              comp.Image,
				Phase:              v1alpha1.ComponentPhaseSkipped,
				Reason:             "NodeInVGPUMode",
				Message:            fmt.Sprintf("node %q is in %s mode; skipping passthrough plugin", node.Name, mode),
				LastTransitionTime: &nowTime,
			}, false, nil
		}
		if deleted, err := r.isPassthroughDeletedBySwitch(ctx, ns); err != nil {
			return v1alpha1.ComponentState{}, false, err
		} else if deleted {
			return v1alpha1.ComponentState{
				Name:               comp.Name,
				Profile:            profileName,
				Kind:               comp.EffectiveKind(),
				Namespace:          ns,
				ResourceName:       dsName,
				Image:              comp.Image,
				Phase:              v1alpha1.ComponentPhaseSkipped,
				Reason:             "PassthroughDeletedBySwitch",
				Message:            "passthrough plugin was intentionally deleted via delete-daemonset",
				LastTransitionTime: &nowTime,
			}, false, nil
		}
	}

	dsClient := r.kube.AppsV1().DaemonSets(ns)
	existingDS, err := dsClient.Get(ctx, dsName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return v1alpha1.ComponentState{}, false, fmt.Errorf("get %s/%s daemonset: %w", ns, dsName, err)
	}

	managed := true
	activeImage := comp.Image

	if apierrors.IsNotFound(err) {
		// Before creating NVIDIA passthrough DS, ensure no external GPU Operator DS exists elsewhere.
		if comp.Template == TemplateNvidiaPassthrough {
			if ext, extErr := r.findExternalNvidiaDaemonSet(ctx, ns, dsName); extErr != nil {
				return v1alpha1.ComponentState{}, false, extErr
			} else if ext != "" {
				return v1alpha1.ComponentState{
					Name:               comp.Name,
					Profile:            profileName,
					Kind:               comp.EffectiveKind(),
					Namespace:          ns,
					ResourceName:       dsName,
					Image:              comp.Image,
					Phase:              v1alpha1.ComponentPhaseSkipped,
					Reason:             api.ReasonExternalPluginDetected,
					Message:            fmt.Sprintf("external NVIDIA device plugin %s already exists", ext),
					LastTransitionTime: &nowTime,
				}, false, nil
			}
		}

		// Ensure ServiceAccount first.
		sa := BuildComponentServiceAccount(profileName, comp, r.cfg.PluginNamespace)
		if _, saErr := r.kube.CoreV1().ServiceAccounts(ns).Get(ctx, sa.Name, metav1.GetOptions{}); apierrors.IsNotFound(saErr) {
			if _, createErr := r.kube.CoreV1().ServiceAccounts(ns).Create(ctx, sa, metav1.CreateOptions{}); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				return v1alpha1.ComponentState{}, false, fmt.Errorf("create %s/%s serviceaccount: %w", ns, sa.Name, createErr)
			}
		} else if saErr != nil {
			return v1alpha1.ComponentState{}, false, fmt.Errorf("get %s/%s serviceaccount: %w", ns, sa.Name, saErr)
		}

		desiredDS := BuildComponentDaemonSet(profileName, comp, r.cfg.PluginNamespace)
		if _, createErr := dsClient.Create(ctx, desiredDS, metav1.CreateOptions{}); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return v1alpha1.ComponentState{}, false, fmt.Errorf("create %s/%s daemonset: %w", ns, dsName, createErr)
		}
	} else {
		managed = manifests.IsManagedByMaas(existingDS)
		if len(existingDS.Spec.Template.Spec.Containers) > 0 && existingDS.Spec.Template.Spec.Containers[0].Image != "" {
			activeImage = existingDS.Spec.Template.Spec.Containers[0].Image
		}
		if managed {
			desiredDS := BuildComponentDaemonSet(profileName, comp, r.cfg.PluginNamespace)
			updErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				cur, getErr := dsClient.Get(ctx, dsName, metav1.GetOptions{})
				if getErr != nil {
					return getErr
				}
				updated := cur.DeepCopy()
				if SyncManagedDaemonSet(updated, desiredDS) {
					_, uErr := dsClient.Update(ctx, updated, metav1.UpdateOptions{})
					return uErr
				}
				return nil
			})
			if updErr != nil {
				return v1alpha1.ComponentState{}, false, fmt.Errorf("sync %s/%s daemonset: %w", ns, dsName, updErr)
			}
			activeImage = comp.Image
		}
	}

	// Inspect Pod readiness on this specific node.
	podName, ready, err := r.inspectComponentPodOnNode(ctx, ns, node.Name, comp, managed)
	if err != nil {
		return v1alpha1.ComponentState{}, false, err
	}

	if ready {
		return v1alpha1.ComponentState{
			Name:               comp.Name,
			Profile:            profileName,
			Kind:               comp.EffectiveKind(),
			Namespace:          ns,
			ResourceName:       dsName,
			Image:              activeImage,
			Phase:              v1alpha1.ComponentPhaseReady,
			ManagedByMaas:      managed,
			ReadyOnNode:        true,
			PodName:            podName,
			Reason:             "PodReady",
			Message:            fmt.Sprintf("component pod %s is Ready on node %q", podName, node.Name),
			LastTransitionTime: &nowTime,
		}, false, nil
	}

	msg := fmt.Sprintf("waiting for %s/%s pod to become Ready on node %q", ns, dsName, node.Name)
	if podName != "" {
		msg = fmt.Sprintf("waiting for pod %s to become Ready on node %q", podName, node.Name)
	}
	return v1alpha1.ComponentState{
		Name:               comp.Name,
		Profile:            profileName,
		Kind:               comp.EffectiveKind(),
		Namespace:          ns,
		ResourceName:       dsName,
		Image:              activeImage,
		Phase:              v1alpha1.ComponentPhaseInstalling,
		ManagedByMaas:      managed,
		ReadyOnNode:        false,
		PodName:            podName,
		Reason:             "WaitingForPodReady",
		Message:            msg,
		LastTransitionTime: &nowTime,
	}, true, nil
}

func (r *Reconciler) inspectComponentPodOnNode(
	ctx context.Context,
	namespace string,
	nodeName string,
	comp ComponentSpec,
	requireDesiredImage bool,
) (string, bool, error) {
	sel := labels.SelectorFromSet(labels.Set(comp.EffectivePodLabels())).String()
	podList, err := r.kube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: sel,
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return "", false, fmt.Errorf("list pods (%s) on node %q: %w", sel, nodeName, err)
	}

	var observedPodName string
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName || pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		observedPodName = pod.Name
		if requireDesiredImage && comp.Image != "" && len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image != comp.Image {
			continue
		}
		if pod.Status.Phase == corev1.PodRunning && isPodReady(pod) {
			return pod.Name, true, nil
		}
	}
	return observedPodName, false, nil
}

func (r *Reconciler) syncNodeLabels(ctx context.Context, report api.NodeHardwareReport, matchedProfiles []string) (*corev1.Node, error) {
	desiredProfileLabels := make(map[string]struct{}, len(matchedProfiles))
	for _, p := range matchedProfiles {
		desiredProfileLabels[api.ProfileLabelKey(p)] = struct{}{}
	}

	vendors := report.Vendors()
	accelVal := ""
	if len(vendors) == 1 {
		accelVal = string(vendors[0])
	} else if len(vendors) > 1 {
		accelVal = "multi"
	}

	var resultNode *corev1.Node
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		n, err := r.kube.CoreV1().Nodes().Get(ctx, report.NodeName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		updated := n.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = map[string]string{}
		}

		changed := false
		if updated.Labels[api.NodeArchLabel] != string(report.Arch) {
			updated.Labels[api.NodeArchLabel] = string(report.Arch)
			changed = true
		}
		if accelVal == "" {
			if _, ok := updated.Labels[api.NodeAcceleratorLabel]; ok {
				delete(updated.Labels, api.NodeAcceleratorLabel)
				changed = true
			}
		} else if updated.Labels[api.NodeAcceleratorLabel] != accelVal {
			updated.Labels[api.NodeAcceleratorLabel] = accelVal
			changed = true
		}

		for k := range updated.Labels {
			if strings.HasPrefix(k, api.NodeProfileLabelPrefix) {
				if _, keep := desiredProfileLabels[k]; !keep {
					delete(updated.Labels, k)
					changed = true
				}
			}
		}
		for k := range desiredProfileLabels {
			if updated.Labels[k] != "true" {
				updated.Labels[k] = "true"
				changed = true
			}
		}

		if !changed {
			resultNode = n
			return nil
		}
		out, err := r.kube.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{})
		if err != nil {
			return err
		}
		resultNode = out
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("sync node %q hardware labels: %w", report.NodeName, err)
	}
	return resultNode, nil
}

func (r *Reconciler) isPassthroughDeletedBySwitch(ctx context.Context, pluginNS string) (bool, error) {
	cm, err := r.kube.CoreV1().ConfigMaps(pluginNS).Get(ctx, manifests.PassthroughStateConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return cm.Data != nil && cm.Data[manifests.StateKeyPassthroughDeleted] == "true", nil
}

func (r *Reconciler) findExternalNvidiaDaemonSet(ctx context.Context, targetNS, targetName string) (string, error) {
	var cont string
	for {
		list, err := r.kube.AppsV1().DaemonSets(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			Limit:    200,
			Continue: cont,
		})
		if err != nil {
			return "", fmt.Errorf("list daemonsets for external nvidia plugin check: %w", err)
		}
		for i := range list.Items {
			ds := &list.Items[i]
			if ds.Namespace == targetNS && ds.Name == targetName {
				continue
			}
			if manifests.IsNvidiaPassthroughDaemonSet(ds, manifests.PassthroughPodLabelKey, manifests.PassthroughPodLabelValue) {
				return fmt.Sprintf("%s/%s", ds.Namespace, ds.Name), nil
			}
		}
		if list.Continue == "" {
			break
		}
		cont = list.Continue
	}
	return "", nil
}

func (r *Reconciler) persistState(ctx context.Context, desired *v1alpha1.DeviceStackState) (*v1alpha1.DeviceStackState, error) {
	if r.state == nil {
		return desired, nil
	}
	return r.state.Upsert(ctx, desired)
}

func buildConditions(
	now metav1.Time,
	hwReported, profileMatched, componentsReady bool,
	reason, message string,
) []metav1.Condition {
	toStatus := func(v bool) metav1.ConditionStatus {
		if v {
			return metav1.ConditionTrue
		}
		return metav1.ConditionFalse
	}
	return []metav1.Condition{
		{
			Type:               "HardwareReported",
			Status:             toStatus(hwReported),
			Reason:             "ReportReceived",
			Message:            "node hardware report received from maas-agent",
			LastTransitionTime: now,
		},
		{
			Type:               "ProfileMatched",
			Status:             toStatus(profileMatched),
			Reason:             reason,
			Message:            message,
			LastTransitionTime: now,
		},
		{
			Type:               "ComponentsReady",
			Status:             toStatus(componentsReady),
			Reason:             reason,
			Message:            message,
			LastTransitionTime: now,
		},
	}
}

func joinOrNone(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	cp := append([]string(nil), items...)
	sort.Strings(cp)
	return strings.Join(cp, ",")
}

func isPodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// Compile-time check for schema import use if needed by future extensions.
var _ = schema.GroupResource{}
