package devicestack

import (
	"context"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

// Controller manages the maas-device-stack-config ConfigMap watch and drives per-node
// hardware reconciliation on a rate-limited client-go workqueue.
type Controller struct {
	kube            kubernetes.Interface
	reconciler      *Reconciler
	configNamespace string
	configMapName   string

	queue   workqueue.TypedRateLimitingInterface[string]
	runDone chan struct{}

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
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
		runDone: make(chan struct{}),
		reports: make(map[string]api.NodeHardwareReport),
		states:  make(map[string]*v1alpha1.DeviceStackState),
	}
}

// RecordHardwareReport validates and stores the latest hardware report from maas-agent
// and schedules immediate reconciliation for report.NodeName.
func (c *Controller) RecordHardwareReport(report api.NodeHardwareReport) error {
	if err := report.Validate(); err != nil {
		return err
	}
	if report.ReportedAt.IsZero() {
		report.ReportedAt = time.Now().UTC()
	}

	c.mu.Lock()
	c.reports[report.NodeName] = report
	c.mu.Unlock()

	c.queue.Add(report.NodeName)
	return nil
}

// GetState returns the latest DeviceStackState for nodeName, preferring live CRD state
// and falling back to the controller's in-memory cache.
func (c *Controller) GetState(ctx context.Context, nodeName string) (*v1alpha1.DeviceStackState, bool) {
	if c.reconciler.state != nil {
		if st, err := c.reconciler.state.Get(ctx, nodeName); err == nil && st != nil {
			return st, true
		}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	st, ok := c.states[nodeName]
	if !ok || st == nil {
		return nil, false
	}
	cp := *st
	return &cp, true
}

// ListStates returns all known DeviceStackState objects sorted by node name.
func (c *Controller) ListStates(ctx context.Context) []v1alpha1.DeviceStackState {
	if c.reconciler.state != nil {
		if list, err := c.reconciler.state.List(ctx); err == nil && len(list) > 0 {
			return list
		}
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
	return out
}

// Run ensures the default device-stack ConfigMap exists, starts the ConfigMap Informer
// for hot-reload reconciliation, and processes per-node work items until ctx cancels.
func (c *Controller) Run(ctx context.Context) {
	defer close(c.runDone)

	if _, err := c.reconciler.EnsureConfigMap(ctx); err != nil {
		log.Printf("[maas-manager] warning: failed to ensure %s/%s configmap on startup: %v",
			c.configNamespace, c.configMapName, err)
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		c.kube,
		60*time.Second,
		informers.WithNamespace(c.configNamespace),
	)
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
	cache.WaitForCacheSync(ctx.Done(), cmInformer.HasSynced)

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
	if res.State != nil {
		c.mu.Lock()
		c.states[nodeName] = res.State
		c.mu.Unlock()
	}
	if err != nil {
		log.Printf("[maas-manager] device-stack reconcile error for node %q: %v", nodeName, err)
		c.queue.AddRateLimited(nodeName)
		return true
	}

	if res.RequeueAfter > 0 {
		c.queue.Forget(nodeName)
		c.queue.AddAfter(nodeName, res.RequeueAfter)
		return true
	}

	c.queue.Forget(nodeName)
	return true
}
