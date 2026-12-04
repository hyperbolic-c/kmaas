package upgrader

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const upgradeQueueKey = "volcano-device-plugin"

// StatusCallback is invoked asynchronously whenever plugin upgrade status changes.
type StatusCallback func(ctx context.Context, status api.PluginUpgradeStatus)

// Controller watches volcano-device-plugin resources via client-go Informers and
// reconciles drift or new plugin versions automatically without disrupting vLLM pods.
type Controller struct {
	client          kubernetes.Interface
	upgrader        *Upgrader
	namespace       string
	onStatus        StatusCallback
	logger          deviceplugin.Logger
	informerFactory informers.SharedInformerFactory

	queue      workqueue.TypedRateLimitingInterface[string]
	notifyCh   chan api.PluginUpgradeStatus
	notifyDone chan struct{}
	runDone    chan struct{}
	ready      atomic.Bool

	mu        sync.RWMutex
	spec      api.PluginUpgradeSpec
	status    api.PluginUpgradeStatus
	hasStatus bool
}

// NewController constructs an Informer-backed plugin upgrade Controller.
func NewController(
	client kubernetes.Interface,
	upgrader *Upgrader,
	namespace string,
	initialSpec api.PluginUpgradeSpec,
	onStatus StatusCallback,
) *Controller {
	if namespace == "" {
		namespace = manifests.DefaultPluginNamespace
	}
	return &Controller{
		client:    client,
		upgrader:  upgrader,
		namespace: namespace,
		onStatus:  onStatus,
		logger:    deviceplugin.NewStdLogger("[maas-manager]"),
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
		notifyCh:   make(chan api.PluginUpgradeStatus, 64),
		notifyDone: make(chan struct{}),
		runDone:    make(chan struct{}),
		spec:       initialSpec,
	}
}

// SetLogger configures a custom logger for the upgrader controller.
func (c *Controller) SetLogger(l deviceplugin.Logger) {
	if l != nil {
		c.logger = l
	}
}

// SetInformerFactory injects a shared SharedInformerFactory scoped to c.namespace.
func (c *Controller) SetInformerFactory(factory informers.SharedInformerFactory) {
	c.informerFactory = factory
}

// Ready reports whether initial Informer caches have synced.
func (c *Controller) Ready() bool {
	return c.ready.Load()
}

// GetSpec returns the currently desired PluginUpgradeSpec.
func (c *Controller) GetSpec() api.PluginUpgradeSpec {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.spec
}

// ApplySpec updates the desired plugin version/strategy and schedules immediate reconciliation.
func (c *Controller) ApplySpec(spec api.PluginUpgradeSpec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	c.mu.Lock()
	c.spec = spec
	c.mu.Unlock()

	c.queue.Add(upgradeQueueKey)
	return nil
}

// GetStatus returns the latest recorded PluginUpgradeStatus.
func (c *Controller) GetStatus() (api.PluginUpgradeStatus, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status, c.hasStatus
}

// Run starts the Informer watches, triggers startup reconciliation, and processes the queue until ctx cancels.
func (c *Controller) Run(ctx context.Context) {
	defer close(c.runDone)

	go func() {
		defer close(c.notifyDone)
		for st := range c.notifyCh {
			if c.onStatus == nil {
				continue
			}
			cbCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			c.onStatus(cbCtx, st)
			cancel()
		}
	}()

	factory := c.informerFactory
	if factory == nil {
		factory = informers.NewSharedInformerFactoryWithOptions(
			c.client,
			30*time.Second,
			informers.WithNamespace(c.namespace),
		)
	}

	dsInformer := factory.Apps().V1().DaemonSets().Informer()
	_, _ = dsInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if ds, ok := obj.(*appsv1.DaemonSet); ok && ds.Name == manifests.VolcanoDaemonSetName {
				c.queue.Add(upgradeQueueKey)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if ds, ok := newObj.(*appsv1.DaemonSet); ok && ds.Name == manifests.VolcanoDaemonSetName {
				c.queue.Add(upgradeQueueKey)
			}
		},
	})

	cmInformer := factory.Core().V1().ConfigMaps().Informer()
	_, _ = cmInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(_, newObj any) {
			if cm, ok := newObj.(*corev1.ConfigMap); ok && cm.Name == manifests.VolcanoDeviceConfigMapName {
				c.queue.Add(upgradeQueueKey)
			}
		},
	})

	factory.Start(ctx.Done())
	if cache.WaitForCacheSync(ctx.Done(), dsInformer.HasSynced, cmInformer.HasSynced) {
		c.ready.Store(true)
	}

	// Trigger startup reconciliation immediately so upgrading maas-manager rolls out any new plugin version.
	c.queue.Add(upgradeQueueKey)

	go func() {
		<-ctx.Done()
		c.queue.ShutDown()
	}()

	for c.processNextItem(ctx) {
	}

	close(c.notifyCh)
	<-c.notifyDone
}

// Wait blocks until Run has finished draining the workqueue and callbacks.
func (c *Controller) Wait() {
	<-c.runDone
}

func (c *Controller) processNextItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)

	c.mu.RLock()
	spec := c.spec
	c.mu.RUnlock()

	if spec.Image == "" {
		c.queue.Forget(key)
		return true
	}

	res, err := c.upgrader.Reconcile(ctx, spec)
	if err != nil {
		c.logger.Warnf("plugin upgrade reconcile error: %v", err)
		c.queue.AddRateLimited(key)
		return true
	}

	c.recordAndNotify(res.Status)

	if res.RequeueAfter > 0 {
		c.queue.Forget(key)
		c.queue.AddAfter(key, res.RequeueAfter)
		return true
	}

	c.queue.Forget(key)
	return true
}

func (c *Controller) recordAndNotify(st api.PluginUpgradeStatus) {
	c.mu.Lock()
	prev := c.status
	hadPrev := c.hasStatus
	c.status = st
	c.hasStatus = true
	c.mu.Unlock()

	if c.onStatus == nil {
		return
	}
	if !hadPrev ||
		prev.Phase != st.Phase ||
		prev.DesiredImage != st.DesiredImage ||
		prev.UpdatedNodes != st.UpdatedNodes ||
		prev.ReadyNodes != st.ReadyNodes ||
		!reflect.DeepEqual(prev.DeferredBusyNodes, st.DeferredBusyNodes) {
		select {
		case c.notifyCh <- st:
		default:
			c.logger.Warnf("plugin upgrade callback queue full; dropping update (%s)", st.Phase)
		}
	}
}
