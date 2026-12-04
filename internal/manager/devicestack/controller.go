package devicestack

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	"github.com/sangfor/maas/pkg/deviceplugin"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

// StateChangeCallback is invoked after a node's DeviceStackState is successfully reconciled.
type StateChangeCallback func(ctx context.Context, status api.NodeDeviceStackStatus)

// Controller manages the maas-device-stack-config ConfigMap watch, hydrates existing
// DeviceStackState CRDs on startup, and drives per-node reconciliation on a workqueue.
type Controller struct {
	kube            kubernetes.Interface
	reconciler      *Reconciler
	configNamespace string
	configMapName   string
	informerFactory informers.SharedInformerFactory
	onStateChange   StateChangeCallback
	logger          deviceplugin.Logger

	queue   workqueue.TypedRateLimitingInterface[string]
	runDone chan struct{}
	ready   atomic.Bool

	mu      sync.RWMutex
	reports map[string]api.NodeHardwareReport
	states  map[string]*v1alpha1.DeviceStackState
}

// NewController constructs a device-stack Controller.
func NewController(kube kubernetes.Interface, reconciler *Reconciler) *Controller {
	return &Controller{
		kube:            kube,
		reconciler:      reconciler,
		configNamespace: reconciler.cfg.ConfigNamespace,
		configMapName:   reconciler.cfg.ConfigMapName,
		logger:          deviceplugin.NewStdLogger("[maas-manager]"),
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
		runDone: make(chan struct{}),
		reports: make(map[string]api.NodeHardwareReport),
		states:  make(map[string]*v1alpha1.DeviceStackState),
	}
}

// SetLogger configures a custom logger for controller output.
func (c *Controller) SetLogger(l deviceplugin.Logger) {
	if l != nil {
		c.logger = l
	}
}

// SetInformerFactory injects a shared SharedInformerFactory scoped to configNamespace.
func (c *Controller) SetInformerFactory(factory informers.SharedInformerFactory) {
	c.informerFactory = factory
}

// SetOnStateChange registers a callback triggered whenever a node's device stack state is reconciled.
func (c *Controller) SetOnStateChange(fn StateChangeCallback) {
	c.onStateChange = fn
}

// SyncConfig validates and writes an externally pulled DeviceStackConfig (e.g., from PG)
// into the cluster ConfigMap and triggers reconciliation across all known nodes when changed.
func (c *Controller) SyncConfig(ctx context.Context, cfg DeviceStackConfig) error {
	changed, err := c.reconciler.SyncConfig(ctx, cfg)
	if err != nil {
		return err
	}
	if changed {
		c.requeueAllNodes()
	}
	return nil
}

// Ready reports whether initial ConfigMap sync and Informer cache sync have completed (M9).
func (c *Controller) Ready() bool {
	return c.ready.Load()
}

// RecordHardwareReport validates and stores the latest hardware report from maas-agent,
// ignoring stale out-of-order reports (M5), and schedules immediate reconciliation.
func (c *Controller) RecordHardwareReport(report api.NodeHardwareReport) error {
	if err := report.Validate(); err != nil {
		return err
	}
	if report.ReportedAt.IsZero() {
		report.ReportedAt = time.Now().UTC()
	}

	c.mu.Lock()
	if prev, ok := c.reports[report.NodeName]; ok && isStaleReport(prev, report) {
		c.mu.Unlock()
		return nil
	}
	c.reports[report.NodeName] = report
	c.mu.Unlock()

	c.queue.Add(report.NodeName)
	return nil
}

// GetState returns the authoritative DeviceStackState for nodeName, propagating
// non-NotFound backend/RBAC errors instead of masking them as 404 (M8).
func (c *Controller) GetState(ctx context.Context, nodeName string) (*v1alpha1.DeviceStackState, error) {
	if c.reconciler.state != nil {
		return c.reconciler.state.Get(ctx, nodeName)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	st, ok := c.states[nodeName]
	if !ok || st == nil {
		return nil, apierrors.NewNotFound(v1alpha1.DeviceStackStateGVR.GroupResource(), nodeName)
	}
	cp := *st
	return &cp, nil
}

// ListStates returns the authoritative list of DeviceStackState objects without falling
// back to stale in-memory cache on an empty backend result (M8).
func (c *Controller) ListStates(ctx context.Context) ([]v1alpha1.DeviceStackState, error) {
	if c.reconciler.state != nil {
		return c.reconciler.state.List(ctx)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]v1alpha1.DeviceStackState, 0, len(c.states))
	for _, st := range c.states {
		if st != nil {
			out = append(out, *st)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Run ensures the default device-stack ConfigMap exists, hydrates existing DeviceStackState
// CRDs across restarts (M4), starts the ConfigMap Informer for hot-reload reconciliation,
// and processes per-node work items until ctx cancels.
func (c *Controller) Run(ctx context.Context) {
	defer close(c.runDone)

	if _, err := c.reconciler.EnsureConfigMap(ctx); err != nil {
		c.logger.Warnf("failed to ensure %s/%s configmap on startup: %v",
			c.configNamespace, c.configMapName, err)
	}

	c.hydrateFromExistingStates(ctx)

	factory := c.informerFactory
	if factory == nil {
		factory = informers.NewSharedInformerFactoryWithOptions(
			c.kube,
			60*time.Second,
			informers.WithNamespace(c.configNamespace),
		)
	}
	cmInformer := factory.Core().V1().ConfigMaps().Informer()
	_, _ = cmInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == c.configMapName {
				c.requeueAllNodes()
			}
		},
		UpdateFunc: func(_, newObj any) {
			if cm, ok := newObj.(*corev1.ConfigMap); ok && cm.Name == c.configMapName {
				c.requeueAllNodes()
			}
		},
	})

	factory.Start(ctx.Done())
	if cache.WaitForCacheSync(ctx.Done(), cmInformer.HasSynced) {
		c.ready.Store(true)
	}

	go func() {
		<-ctx.Done()
		c.queue.ShutDown()
	}()

	for c.processNextItem(ctx) {
	}
}

// Wait blocks until Run exits cleanly.
func (c *Controller) Wait() {
	<-c.runDone
}

// hydrateFromExistingStates reloads previously persisted DeviceStackState.Status.Hardware
// on startup so ConfigMap hot-reloads still reconcile existing nodes after a manager restart (M4).
func (c *Controller) hydrateFromExistingStates(ctx context.Context) {
	if c.reconciler.state == nil {
		return
	}
	states, err := c.reconciler.state.List(ctx)
	if err != nil {
		c.logger.Warnf("failed to hydrate DeviceStackState CRDs on startup: %v", err)
		return
	}
	for i := range states {
		st := &states[i]
		if st.Status.Hardware == nil {
			continue
		}
		hw := *st.Status.Hardware
		if err := hw.Validate(); err != nil {
			continue
		}
		// Verify node still exists and UID matches (skip stale CRDs from recreated/deleted nodes).
		node, err := c.kube.CoreV1().Nodes().Get(ctx, hw.NodeName, metav1.GetOptions{})
		if err != nil {
			continue
		}
		if hw.NodeUID != "" && node.UID != "" && hw.NodeUID != string(node.UID) {
			continue
		}
		if hw.NodeUID == "" && node.UID != "" {
			hw.NodeUID = string(node.UID)
		}

		c.mu.Lock()
		if existing, ok := c.reports[hw.NodeName]; !ok || !isStaleReport(existing, hw) {
			c.reports[hw.NodeName] = hw
			cp := *st
			c.states[hw.NodeName] = &cp
			c.mu.Unlock()
			c.queue.Add(hw.NodeName)
			continue
		}
		c.mu.Unlock()
	}
}

func (c *Controller) requeueAllNodes() {
	c.mu.RLock()
	names := make([]string, 0, len(c.reports))
	for name := range c.reports {
		names = append(names, name)
	}
	c.mu.RUnlock()

	for _, name := range names {
		c.queue.Add(name)
	}
}

func (c *Controller) processNextItem(ctx context.Context) bool {
	nodeName, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(nodeName)

	c.mu.RLock()
	report, ok := c.reports[nodeName]
	c.mu.RUnlock()
	if !ok {
		c.queue.Forget(nodeName)
		return true
	}

	res, err := c.reconciler.ReconcileNode(ctx, report)
	if err != nil {
		if errors.Is(err, ErrNodeDeleted) {
			c.mu.Lock()
			delete(c.reports, nodeName)
			delete(c.states, nodeName)
			c.mu.Unlock()
			c.queue.Forget(nodeName)
			return true
		}
		c.logger.Warnf("device-stack reconcile error for node %q: %v", nodeName, err)
		c.queue.AddRateLimited(nodeName)
		return true
	}

	// Only cache state after persistence succeeds (M8).
	if res.State != nil {
		c.mu.Lock()
		c.states[nodeName] = res.State
		c.mu.Unlock()
		if c.onStateChange != nil {
			c.onStateChange(ctx, res.State.ToNodeDeviceStackStatus())
		}
	}

	if res.RequeueAfter > 0 {
		c.queue.Forget(nodeName)
		c.queue.AddAfter(nodeName, res.RequeueAfter)
		return true
	}

	c.queue.Forget(nodeName)
	return true
}

func isStaleReport(prev, next api.NodeHardwareReport) bool {
	// Same node UID with monotonic ReportSeq: reject strictly older sequences.
	if prev.NodeUID != "" && next.NodeUID != "" && prev.NodeUID == next.NodeUID &&
		prev.ReportSeq > 0 && next.ReportSeq > 0 && next.ReportSeq < prev.ReportSeq {
		return true
	}
	if !prev.ReportedAt.IsZero() && !next.ReportedAt.IsZero() && next.ReportedAt.Before(prev.ReportedAt) {
		return true
	}
	return false
}
