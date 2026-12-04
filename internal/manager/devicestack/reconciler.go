package devicestack

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sangfor/maas/internal/manager/checker"
	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/yaml"
)

// ErrNodeDeleted is returned when the reported Kubernetes Node no longer exists
// so the Controller can purge stale in-memory state and stop retrying.
var ErrNodeDeleted = errors.New("node no longer exists")

var zeroQuantity = resource.MustParse("0")

// ComponentInstaller allows custom per-template reconciliation/installation logic
// (e.g., multi-resource stacks, CRDs, or vendor-specific installers) to be plugged into
// devicestack.Reconciler without modifying core reconciliation code.
type ComponentInstaller interface {
	Reconcile(
		ctx context.Context,
		node *corev1.Node,
		profileName string,
		comp ComponentSpec,
		now metav1.Time,
	) (v1alpha1.ComponentState, bool, error)
}

// Config configures the multi-architecture DeviceStack reconciler.
type Config struct {
	ClusterID                     string
	ConfigNamespace               string
	ConfigMapName                 string
	StateNamespace                string
	PluginNamespace               string
	NvidiaImage                   string
	NvidiaRuntimeClass            string
	AllowNvidiaPassthroughInstall *bool
	PassthroughNodeSelector       map[string]string
	PassthroughFailOnInitError    bool
	PassthroughMu                 *sync.Mutex
	ComponentInstallers           map[string]ComponentInstaller
	RequeueInterval               time.Duration
	Clock                         func() time.Time
}

// Result is returned by ReconcileNode to indicate the persisted DeviceStackState and requeue policy.
type Result struct {
	State        *v1alpha1.DeviceStackState
	RequeueAfter time.Duration
}

// Reconciler matches reported node hardware against the device-stack ConfigMap,
// reconciles the required Kubernetes components per profile, garbage-collects
// removed/disabled managed components, and persists live status to DeviceStackState CRD.
type Reconciler struct {
	kube  kubernetes.Interface
	state StateClient
	cfg   Config
	now   func() time.Time

	cfgMu        sync.RWMutex
	hasValidCfg  bool
	lastValidCfg DeviceStackConfig
	lastValidHsh string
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
	if cfg.PassthroughMu == nil {
		cfg.PassthroughMu = &sync.Mutex{}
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

func (r *Reconciler) allowNvidiaInstall() bool {
	if r.cfg.AllowNvidiaPassthroughInstall == nil {
		return true
	}
	return *r.cfg.AllowNvidiaPassthroughInstall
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

// SyncConfig validates desired DeviceStackConfig (e.g., pulled from PG) and idempotently
// writes it into the cluster's maas-device-stack-config ConfigMap, skipping no-op writes.
func (r *Reconciler) SyncConfig(ctx context.Context, desired DeviceStackConfig) (bool, error) {
	if err := desired.Validate(r.cfg.PluginNamespace); err != nil {
		return false, fmt.Errorf("validate desired device stack config: %w", err)
	}
	raw, err := yaml.Marshal(desired)
	if err != nil {
		return false, fmt.Errorf("marshal desired device stack config: %w", err)
	}
	wantYAML := string(raw)

	cmClient := r.kube.CoreV1().ConfigMaps(r.cfg.ConfigNamespace)
	changed := false
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing, getErr := cmClient.Get(ctx, r.cfg.ConfigMapName, metav1.GetOptions{})
		if getErr != nil {
			if !apierrors.IsNotFound(getErr) {
				return getErr
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      r.cfg.ConfigMapName,
					Namespace: r.cfg.ConfigNamespace,
					Labels: map[string]string{
						manifests.LabelManagedBy:      manifests.ManagedByMaasManager,
						"app.kubernetes.io/component": "device-stack-config",
					},
				},
				Data: map[string]string{
					ConfigDataKey: wantYAML,
				},
			}
			if _, createErr := cmClient.Create(ctx, cm, metav1.CreateOptions{}); createErr != nil {
				if apierrors.IsAlreadyExists(createErr) {
					return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, r.cfg.ConfigMapName, createErr)
				}
				return createErr
			}
			changed = true
			return nil
		}

		if existing.Data != nil && existing.Data[ConfigDataKey] == wantYAML {
			return nil
		}
		updated := existing.DeepCopy()
		if updated.Data == nil {
			updated.Data = map[string]string{}
		}
		updated.Data[ConfigDataKey] = wantYAML
		if _, updErr := cmClient.Update(ctx, updated, metav1.UpdateOptions{}); updErr != nil {
			return updErr
		}
		changed = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("sync %s/%s configmap: %w", r.cfg.ConfigNamespace, r.cfg.ConfigMapName, err)
	}
	return changed, nil
}

// loadActiveConfig parses maas-device-stack-config and falls back to the last-known-good
// configuration if an invalid edit is written, preventing a broken ConfigMap from freezing all nodes (M7).
func (r *Reconciler) loadActiveConfig(ctx context.Context) (DeviceStackConfig, string, string, error) {
	cm, err := r.EnsureConfigMap(ctx)
	if err != nil {
		return DeviceStackConfig{}, "", "", err
	}
	parsed, cfgHash, parseErr := ParseConfigMap(cm, r.cfg.PluginNamespace)
	if parseErr == nil {
		r.cfgMu.Lock()
		r.lastValidCfg = parsed
		r.lastValidHsh = cfgHash
		r.hasValidCfg = true
		r.cfgMu.Unlock()
		return parsed, cfgHash, "", nil
	}

	r.cfgMu.RLock()
	hasFallback := r.hasValidCfg
	fallbackCfg := r.lastValidCfg
	fallbackHash := r.lastValidHsh
	r.cfgMu.RUnlock()

	if hasFallback {
		warn := fmt.Sprintf("rejected invalid %s/%s configmap (using last-known-good hash %s): %v",
			r.cfg.ConfigNamespace, r.cfg.ConfigMapName, fallbackHash, parseErr)
		log.Printf("[maas-manager] WARNING: %s", warn)
		return fallbackCfg, fallbackHash, warn, nil
	}
	return DeviceStackConfig{}, "", "", parseErr
}

// GarbageCollectOrphans deletes MaaS-managed device-stack DaemonSets in PluginNamespace
// that are no longer present or are disabled across all profiles in activeCfg (H8).
// Canonical NVIDIA passthrough DS, Volcano DS, and unmanaged external DaemonSets are never deleted here.
func (r *Reconciler) GarbageCollectOrphans(ctx context.Context, activeCfg DeviceStackConfig) error {
	desiredEnabled := make(map[string]struct{})
	for _, p := range activeCfg.Profiles {
		for _, c := range p.Components {
			if !c.IsEnabled() {
				continue
			}
			desiredEnabled[c.EffectiveResourceName()] = struct{}{}
		}
	}

	dsClient := r.kube.AppsV1().DaemonSets(r.cfg.PluginNamespace)
	list, err := dsClient.List(ctx, metav1.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{
			manifests.LabelManagedBy: manifests.ManagedByMaasManager,
		}).String(),
	})
	if err != nil {
		return fmt.Errorf("list managed daemonsets for orphan GC: %w", err)
	}
	for i := range list.Items {
		ds := &list.Items[i]
		// Only GC DaemonSets explicitly created by devicestack (carrying LabelDeviceStackComponent).
		if ds.Labels[LabelDeviceStackComponent] == "" {
			continue
		}
		if ds.Name == manifests.PassthroughDaemonSetName || ds.Name == manifests.VolcanoDaemonSetName {
			continue
		}
		if _, keep := desiredEnabled[ds.Name]; !keep {
			log.Printf("[maas-manager] garbage-collecting removed/disabled device-stack daemonset %s/%s", ds.Namespace, ds.Name)
			if delErr := dsClient.Delete(ctx, ds.Name, metav1.DeleteOptions{}); delErr != nil && !apierrors.IsNotFound(delErr) {
				return fmt.Errorf("delete orphan daemonset %s/%s: %w", ds.Namespace, ds.Name, delErr)
			}
		}
	}
	return nil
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

	// Verify the node still exists; if deleted, clean up its DeviceStackState CRD and return ErrNodeDeleted (M5).
	node, err := r.kube.CoreV1().Nodes().Get(ctx, report.NodeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			if r.state != nil {
				_ = r.state.Delete(ctx, report.NodeName)
			}
			return Result{}, ErrNodeDeleted
		}
		return Result{}, fmt.Errorf("get node %q: %w", report.NodeName, err)
	}
	if report.NodeUID != "" && string(node.UID) != "" && report.NodeUID != string(node.UID) {
		// Stale report from a previously deleted node with the same name (M5).
		return Result{}, ErrNodeDeleted
	}
	if report.NodeUID == "" && node.UID != "" {
		report.NodeUID = string(node.UID)
	}

	stackCfg, cfgHash, cfgWarn, err := r.loadActiveConfig(ctx)
	if err != nil {
		return Result{}, err
	}

	if err := r.GarbageCollectOrphans(ctx, stackCfg); err != nil {
		log.Printf("[maas-manager] warning: device-stack orphan GC failed: %v", err)
	}

	matched := stackCfg.MatchProfilesForNode(report, node.Labels)
	matchedNames := make([]string, 0, len(matched))
	for _, p := range matched {
		matchedNames = append(matchedNames, p.Name)
	}

	// Filter out profiles whose NVIDIA eligibility disqualifies applying a profile label before mutating node labels (H2).
	node, err = r.syncNodeLabels(ctx, node, report, matchedNames)
	if err != nil {
		return Result{}, err
	}

	nowTime := metav1.NewTime(r.now())
	var ownerRefs []metav1.OwnerReference
	if node.UID != "" {
		ownerRefs = []metav1.OwnerReference{
			{
				APIVersion: "v1",
				Kind:       "Node",
				Name:       node.Name,
				UID:        node.UID,
			},
		}
	}

	desiredState := &v1alpha1.DeviceStackState{
		ObjectMeta: metav1.ObjectMeta{
			Name:            report.NodeName,
			Namespace:       r.cfg.StateNamespace,
			OwnerReferences: ownerRefs,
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
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, true, "NoAcceleratorDetected", desiredState.Status.Message, cfgWarn)
		saved, err := r.persistState(ctx, desiredState)
		return Result{State: saved}, err
	}

	// Case B: Node has accelerators, but no matching profile in ConfigMap.
	if len(matched) == 0 {
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseUnsupported
		desiredState.Status.ComponentsSummary = "0/0"
		desiredState.Status.Message = fmt.Sprintf("no device stack profile configured for hardware keys %v", report.ProfileKeys())
		desiredState.Status.Conditions = buildConditions(nowTime, true, false, false, "NoMatchingProfile", desiredState.Status.Message, cfgWarn)
		saved, err := r.persistState(ctx, desiredState)
		return Result{State: saved}, err
	}

	// Case C: Reconcile every component across matched profiles.
	var compStates []v1alpha1.ComponentState
	readyCount := 0
	totalCount := 0
	disabledCount := 0
	needsRequeue := false
	hasFailed := false
	hasSkippedNotReady := false

	for _, profile := range matched {
		for _, comp := range profile.Components {
			if !comp.IsEnabled() {
				disabledCount++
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
			cs, compRequeue, err := r.reconcileComponent(ctx, node, profile, comp, nowTime)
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
			switch cs.Phase {
			case v1alpha1.ComponentPhaseReady:
				readyCount++
			case v1alpha1.ComponentPhaseSkipped:
				if cs.ReadyOnNode || cs.Reason == "NodeInVGPUMode" || cs.Reason == "NodeInVirtualizedMode" || cs.Reason == "PassthroughDeletedBySwitch" || cs.Reason == api.ReasonBootstrapDisabled {
					readyCount++
				} else {
					hasSkippedNotReady = true
				}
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
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, false, "ComponentReconcileFailed", desiredState.Status.Message, cfgWarn)
		needsRequeue = true
	case hasSkippedNotReady:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseDegraded
		desiredState.Status.Message = fmt.Sprintf("component skipped due to external conflict without active plugin pod on node %q (%d/%d ready)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, false, "ExternalPluginConflict", desiredState.Status.Message, cfgWarn)
	case totalCount == 0 && disabledCount > 0:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReady
		desiredState.Status.Message = fmt.Sprintf("all %d matched component(s) are disabled in config on node %q", disabledCount, report.NodeName)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, true, "AllComponentsDisabled", desiredState.Status.Message, cfgWarn)
	case needsRequeue || readyCount < totalCount:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReconciling
		desiredState.Status.Message = fmt.Sprintf("reconciling device stack components on node %q (%d/%d ready)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, false, "ComponentsInstalling", desiredState.Status.Message, cfgWarn)
		needsRequeue = true
	default:
		desiredState.Status.Phase = v1alpha1.DeviceStackPhaseReady
		desiredState.Status.Message = fmt.Sprintf("all device stack components ready on node %q (%d/%d)", report.NodeName, readyCount, totalCount)
		desiredState.Status.Conditions = buildConditions(nowTime, true, true, true, "AllComponentsReady", desiredState.Status.Message, cfgWarn)
	}

	saved, err := r.persistState(ctx, desiredState)
	if err != nil {
		return Result{State: nil}, err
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
	profile DeviceProfileSpec,
	comp ComponentSpec,
	nowTime metav1.Time,
) (v1alpha1.ComponentState, bool, error) {
	profileName := profile.Name
	if tmpl := strings.TrimSpace(comp.Template); tmpl != "" && len(r.cfg.ComponentInstallers) > 0 {
		if installer, ok := r.cfg.ComponentInstallers[tmpl]; ok && installer != nil {
			return installer.Reconcile(ctx, node, profileName, comp, nowTime)
		}
	}
	if comp.Template == TemplateNvidiaPassthrough {
		return r.reconcileNvidiaPassthroughComponent(ctx, node, profileName, comp, nowTime)
	}

	// Mode-awareness for all non-NVIDIA passthrough components (e.g., Ascend NPU, Hygon DCU):
	// when a node is actively switching or already running in a virtualized mode (vgpu/vnpu),
	// skip reconciling the passthrough plugin so DeviceStack never fights ModeSwitchDriver.
	if profile.Match.EffectiveMode() == api.GPUModePassthrough {
		modeLabelKey := profile.Match.EffectiveModeLabelKey()
		nodeMode := api.GPUMode(strings.TrimSpace(node.Labels[modeLabelKey]))
		if nodeMode == api.GPUModeSwitching || nodeMode.IsVirtualized() {
			return v1alpha1.ComponentState{
				Name:               comp.Name,
				Profile:            profileName,
				Kind:               comp.EffectiveKind(),
				Namespace:          comp.EffectiveNamespace(r.cfg.PluginNamespace),
				ResourceName:       comp.EffectiveResourceName(),
				Image:              comp.Image,
				Phase:              v1alpha1.ComponentPhaseSkipped,
				Reason:             "NodeInVirtualizedMode",
				Message:            fmt.Sprintf("node %q is in %s mode (%s); skipping passthrough component", node.Name, nodeMode, modeLabelKey),
				LastTransitionTime: &nowTime,
			}, false, nil
		}
	}

	ns := comp.EffectiveNamespace(r.cfg.PluginNamespace)
	dsName := comp.EffectiveResourceName()
	dsClient := r.kube.AppsV1().DaemonSets(ns)

	// Always ensure ServiceAccount (and minimal RBAC when requested, e.g. Ascend v6.0.0) on both create & update paths (H7, M1).
	if err := r.ensureComponentIdentity(ctx, profileName, comp); err != nil {
		return v1alpha1.ComponentState{}, false, err
	}

	desiredDS := BuildProfileComponentDaemonSet(profile, comp, r.cfg.PluginNamespace, r.cfg.PassthroughNodeSelector, r.cfg.PassthroughFailOnInitError)
	wantHash := desiredDS.Spec.Template.Annotations[AnnotationComponentConfigHash]

	var activeDS *appsv1.DaemonSet
	existingDS, err := dsClient.Get(ctx, dsName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return v1alpha1.ComponentState{}, false, fmt.Errorf("get %s/%s daemonset: %w", ns, dsName, err)
	}

	managed := true
	activeImage := comp.Image

	if apierrors.IsNotFound(err) {
		created, createErr := dsClient.Create(ctx, desiredDS, metav1.CreateOptions{})
		if createErr != nil {
			if !apierrors.IsAlreadyExists(createErr) {
				return v1alpha1.ComponentState{}, false, fmt.Errorf("create %s/%s daemonset: %w", ns, dsName, createErr)
			}
			activeDS, err = dsClient.Get(ctx, dsName, metav1.GetOptions{})
			if err != nil {
				return v1alpha1.ComponentState{}, false, fmt.Errorf("get %s/%s after AlreadyExists: %w", ns, dsName, err)
			}
		} else {
			activeDS = created
		}
	} else {
		activeDS = existingDS
		managed = manifests.IsManagedByMaas(existingDS)
		if len(existingDS.Spec.Template.Spec.Containers) > 0 && existingDS.Spec.Template.Spec.Containers[0].Image != "" {
			activeImage = existingDS.Spec.Template.Spec.Containers[0].Image
		}
		if managed {
			updErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				cur, getErr := dsClient.Get(ctx, dsName, metav1.GetOptions{})
				if getErr != nil {
					return getErr
				}
				updated := cur.DeepCopy()
				if SyncManagedDaemonSet(updated, desiredDS) {
					out, uErr := dsClient.Update(ctx, updated, metav1.UpdateOptions{})
					if uErr != nil {
						return uErr
					}
					activeDS = out
					return nil
				}
				activeDS = cur
				return nil
			})
			if updErr != nil {
				return v1alpha1.ComponentState{}, false, fmt.Errorf("sync %s/%s daemonset: %w", ns, dsName, updErr)
			}
			activeImage = comp.Image
		}
	}

	return r.buildComponentReadinessState(ctx, node, profileName, comp, activeDS, managed, activeImage, wantHash, nowTime)
}

// reconcileNvidiaPassthroughComponent observes existing canonical nvidia-device-plugin-daemonset
// without ever overwriting/narrowing its NodeSelector or containers (H1), enforces all bootstrap
// opt-out & conflict guards (H2), and serializes creation with delete-daemonset via PassthroughMu (H4).
func (r *Reconciler) reconcileNvidiaPassthroughComponent(
	ctx context.Context,
	node *corev1.Node,
	profileName string,
	comp ComponentSpec,
	nowTime metav1.Time,
) (v1alpha1.ComponentState, bool, error) {
	ns := comp.EffectiveNamespace(r.cfg.PluginNamespace)
	dsName := comp.EffectiveResourceName()

	// 1. Respect vGPU / switching nodes and unlabeled vGPU nodes.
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
	if hasPositiveResource(node.Status.Capacity, checker.ResourceVolcanoVGPUNum) ||
		hasPositiveResource(node.Status.Allocatable, checker.ResourceVolcanoVGPUNum) {
		return v1alpha1.ComponentState{
			Name:               comp.Name,
			Profile:            profileName,
			Kind:               comp.EffectiveKind(),
			Namespace:          ns,
			ResourceName:       dsName,
			Image:              comp.Image,
			Phase:              v1alpha1.ComponentPhaseSkipped,
			Reason:             api.ReasonVGPUOnlyCluster,
			Message:            fmt.Sprintf("node %q already advertises %s; skipping passthrough plugin", node.Name, checker.ResourceVolcanoVGPUNum),
			LastTransitionTime: &nowTime,
		}, false, nil
	}

	dsClient := r.kube.AppsV1().DaemonSets(ns)
	existingDS, err := dsClient.Get(ctx, dsName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return v1alpha1.ComponentState{}, false, fmt.Errorf("get %s/%s daemonset: %w", ns, dsName, err)
	}

	// 2. If canonical nvidia-device-plugin-daemonset already exists (from bootstrap or operator),
	// strictly OBSERVE it without overwriting NodeSelector/containers/annotations (H1).
	if err == nil {
		managed := manifests.IsManagedByMaas(existingDS)
		activeImage := comp.Image
		if len(existingDS.Spec.Template.Spec.Containers) > 0 && existingDS.Spec.Template.Spec.Containers[0].Image != "" {
			activeImage = existingDS.Spec.Template.Spec.Containers[0].Image
		}
		return r.buildComponentReadinessState(ctx, node, profileName, comp, existingDS, managed, activeImage, "", nowTime)
	}

	// 3. Canonical DS is absent: check opt-out flag, external plugin DS/Pods, and persisted delete intent (H2, H4).
	if !r.allowNvidiaInstall() {
		return v1alpha1.ComponentState{
			Name:               comp.Name,
			Profile:            profileName,
			Kind:               comp.EffectiveKind(),
			Namespace:          ns,
			ResourceName:       dsName,
			Image:              comp.Image,
			Phase:              v1alpha1.ComponentPhaseSkipped,
			Reason:             api.ReasonBootstrapDisabled,
			Message:            "default NVIDIA passthrough installation is disabled (--install-default-passthrough-plugin=false)",
			LastTransitionTime: &nowTime,
		}, false, nil
	}

	// Serialize delete-daemonset check + creation with reconciler/bootstrap (H4).
	r.cfg.PassthroughMu.Lock()
	defer r.cfg.PassthroughMu.Unlock()

	if deleted, delErr := r.isPassthroughDeletedBySwitch(ctx, ns); delErr != nil {
		return v1alpha1.ComponentState{}, false, delErr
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

	// Re-check DS existence under lock.
	if curDS, getErr := dsClient.Get(ctx, dsName, metav1.GetOptions{}); getErr == nil {
		managed := manifests.IsManagedByMaas(curDS)
		activeImage := comp.Image
		if len(curDS.Spec.Template.Spec.Containers) > 0 && curDS.Spec.Template.Spec.Containers[0].Image != "" {
			activeImage = curDS.Spec.Template.Spec.Containers[0].Image
		}
		return r.buildComponentReadinessState(ctx, node, profileName, comp, curDS, managed, activeImage, "", nowTime)
	} else if !apierrors.IsNotFound(getErr) {
		return v1alpha1.ComponentState{}, false, fmt.Errorf("re-check %s/%s daemonset: %w", ns, dsName, getErr)
	}

	// Check both external NVIDIA DaemonSets AND standalone external NVIDIA Pods (H2, H3).
	if ext, extPodOnNode, extErr := r.findExternalNvidiaPlugin(ctx, ns, dsName, node.Name); extErr != nil {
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
			ManagedByMaas:      false,
			ReadyOnNode:        extPodOnNode != "",
			PodName:            extPodOnNode,
			Reason:             api.ReasonExternalPluginDetected,
			Message:            fmt.Sprintf("external NVIDIA device plugin %s already exists", ext),
			LastTransitionTime: &nowTime,
		}, false, nil
	}

	// Ensure SA + create cluster-wide canonical passthrough DaemonSet (without narrowing NodeSelector).
	if err := r.ensureComponentIdentity(ctx, profileName, comp); err != nil {
		return v1alpha1.ComponentState{}, false, err
	}
	desiredDS := BuildComponentDaemonSet(profileName, comp, r.cfg.PluginNamespace, r.cfg.PassthroughNodeSelector, r.cfg.PassthroughFailOnInitError)
	created, createErr := dsClient.Create(ctx, desiredDS, metav1.CreateOptions{})
	if createErr != nil {
		if !apierrors.IsAlreadyExists(createErr) {
			return v1alpha1.ComponentState{}, false, fmt.Errorf("create %s/%s daemonset: %w", ns, dsName, createErr)
		}
		created, err = dsClient.Get(ctx, dsName, metav1.GetOptions{})
		if err != nil {
			return v1alpha1.ComponentState{}, false, err
		}
	}
	return r.buildComponentReadinessState(ctx, node, profileName, comp, created, manifests.IsManagedByMaas(created), comp.Image, "", nowTime)
}

func (r *Reconciler) ensureComponentIdentity(ctx context.Context, profileName string, comp ComponentSpec) error {
	ns := comp.EffectiveNamespace(r.cfg.PluginNamespace)
	sa := BuildComponentServiceAccount(profileName, comp, r.cfg.PluginNamespace)
	saClient := r.kube.CoreV1().ServiceAccounts(ns)
	if _, err := saClient.Get(ctx, sa.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
		if _, cErr := saClient.Create(ctx, sa, metav1.CreateOptions{}); cErr != nil && !apierrors.IsAlreadyExists(cErr) {
			return fmt.Errorf("create %s/%s serviceaccount: %w", ns, sa.Name, cErr)
		}
	} else if err != nil {
		return fmt.Errorf("get %s/%s serviceaccount: %w", ns, sa.Name, err)
	}

	if comp.NeedsKubeRBAC {
		cr := BuildComponentClusterRole(profileName, comp)
		if _, err := r.kube.RbacV1().ClusterRoles().Get(ctx, cr.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			if _, cErr := r.kube.RbacV1().ClusterRoles().Create(ctx, cr, metav1.CreateOptions{}); cErr != nil && !apierrors.IsAlreadyExists(cErr) {
				return fmt.Errorf("create clusterrole %s: %w", cr.Name, cErr)
			}
		} else if err != nil {
			return fmt.Errorf("get clusterrole %s: %w", cr.Name, err)
		}

		crb := BuildComponentClusterRoleBinding(profileName, comp, r.cfg.PluginNamespace)
		if _, err := r.kube.RbacV1().ClusterRoleBindings().Get(ctx, crb.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			if _, cErr := r.kube.RbacV1().ClusterRoleBindings().Create(ctx, crb, metav1.CreateOptions{}); cErr != nil && !apierrors.IsAlreadyExists(cErr) {
				return fmt.Errorf("create clusterrolebinding %s: %w", crb.Name, cErr)
			}
		} else if err != nil {
			return fmt.Errorf("get clusterrolebinding %s: %w", crb.Name, err)
		}
	}
	return nil
}

func (r *Reconciler) buildComponentReadinessState(
	ctx context.Context,
	node *corev1.Node,
	profileName string,
	comp ComponentSpec,
	ds *appsv1.DaemonSet,
	managed bool,
	activeImage string,
	wantHash string,
	nowTime metav1.Time,
) (v1alpha1.ComponentState, bool, error) {
	ns := comp.EffectiveNamespace(r.cfg.PluginNamespace)
	dsName := comp.EffectiveResourceName()

	podName, podReady, err := r.inspectComponentPodOnNode(ctx, ns, node.Name, ds, comp, managed, wantHash)
	if err != nil {
		return v1alpha1.ComponentState{}, false, err
	}

	// Verify expected extended resource on node when configured (e.g. nvidia.com/gpu > 0) (M2).
	if podReady && strings.TrimSpace(comp.ExpectedNodeResource) != "" {
		resName := corev1.ResourceName(strings.TrimSpace(comp.ExpectedNodeResource))
		if !hasPositiveResource(node.Status.Allocatable, resName) {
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
				Reason:             api.ReasonWaitingForGPUResources,
				Message:            fmt.Sprintf("pod %s is Ready on node %q, waiting for %s allocatable > 0", podName, node.Name, resName),
				LastTransitionTime: &nowTime,
			}, true, nil
		}
	}

	if podReady {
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
	ds *appsv1.DaemonSet,
	comp ComponentSpec,
	managed bool,
	wantHash string,
) (string, bool, error) {
	selectorMap := comp.StablePodSelector()
	if ds != nil && ds.Spec.Selector != nil && len(ds.Spec.Selector.MatchLabels) > 0 {
		selectorMap = ds.Spec.Selector.MatchLabels
	}
	sel := labels.SelectorFromSet(labels.Set(selectorMap)).String()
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
		// Verify controller ownership UID when DaemonSet has a real UID (M2).
		if ds != nil && ds.UID != "" && !metav1.IsControlledBy(pod, ds) {
			continue
		}
		observedPodName = pod.Name
		if managed && wantHash != "" {
			if pod.Annotations == nil || pod.Annotations[AnnotationComponentConfigHash] != wantHash {
				continue
			}
		} else if managed && comp.Image != "" && len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image != comp.Image {
			continue
		}
		if pod.Status.Phase == corev1.PodRunning && isPodReady(pod) {
			return pod.Name, true, nil
		}
	}
	return observedPodName, false, nil
}

func (r *Reconciler) syncNodeLabels(ctx context.Context, currentNode *corev1.Node, report api.NodeHardwareReport, matchedProfiles []string) (*corev1.Node, error) {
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

	resultNode := currentNode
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

// findExternalNvidiaPlugin checks both cross-namespace external NVIDIA DaemonSets AND
// external standalone NVIDIA device plugin Pods on this node/cluster (H2, H3, M2).
func (r *Reconciler) findExternalNvidiaPlugin(ctx context.Context, targetNS, targetName, nodeName string) (string, string, error) {
	var extDesc string
	var cont string
	for {
		list, err := r.kube.AppsV1().DaemonSets(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			Limit:    200,
			Continue: cont,
		})
		if err != nil {
			return "", "", fmt.Errorf("list daemonsets for external nvidia plugin check: %w", err)
		}
		for i := range list.Items {
			ds := &list.Items[i]
			if ds.Namespace == targetNS && ds.Name == targetName {
				continue
			}
			if manifests.IsNvidiaPassthroughDaemonSet(ds, manifests.PassthroughPodLabelKey, manifests.PassthroughPodLabelValue) {
				extDesc = fmt.Sprintf("daemonset %s/%s", ds.Namespace, ds.Name)
				break
			}
		}
		if extDesc != "" || list.Continue == "" {
			break
		}
		cont = list.Continue
	}

	// Check whether an external NVIDIA plugin pod is actually running Ready on nodeName (M2),
	// and also detect standalone external NVIDIA plugin pods even when no DaemonSet exists (H2).
	var readyExtPodOnNode string
	podList, err := r.kube.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return "", "", fmt.Errorf("list pods on node %q for external nvidia plugin check: %w", nodeName, err)
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Spec.NodeName != nodeName || pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.Namespace == targetNS && pod.Labels[manifests.PassthroughPodLabelKey] == manifests.PassthroughPodLabelValue {
			continue
		}
		if manifests.IsNvidiaPassthroughPod(pod, manifests.PassthroughPodLabelKey, manifests.PassthroughPodLabelValue) {
			if extDesc == "" {
				extDesc = fmt.Sprintf("pod %s/%s", pod.Namespace, pod.Name)
			}
			if pod.Status.Phase == corev1.PodRunning && isPodReady(pod) {
				readyExtPodOnNode = fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
				break
			}
		}
	}

	return extDesc, readyExtPodOnNode, nil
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
	reason, message, configWarn string,
) []metav1.Condition {
	toStatus := func(v bool) metav1.ConditionStatus {
		if v {
			return metav1.ConditionTrue
		}
		return metav1.ConditionFalse
	}
	conds := []metav1.Condition{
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
	if configWarn != "" {
		conds = append(conds, metav1.Condition{
			Type:               "ConfigValid",
			Status:             metav1.ConditionFalse,
			Reason:             "InvalidConfigFallback",
			Message:            configWarn,
			LastTransitionTime: now,
		})
	} else {
		conds = append(conds, metav1.Condition{
			Type:               "ConfigValid",
			Status:             metav1.ConditionTrue,
			Reason:             "ConfigParsed",
			Message:            "device stack ConfigMap is valid",
			LastTransitionTime: now,
		})
	}
	return conds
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
