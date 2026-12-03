package devicestack

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/sangfor/maas/internal/manager/manifests"
	"github.com/sangfor/maas/pkg/apis/maas/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/util/retry"
)

// StateClient persists and queries DeviceStackState CRD objects.
type StateClient interface {
	Get(ctx context.Context, name string) (*v1alpha1.DeviceStackState, error)
	List(ctx context.Context) ([]v1alpha1.DeviceStackState, error)
	Upsert(ctx context.Context, desired *v1alpha1.DeviceStackState) (*v1alpha1.DeviceStackState, error)
}

// DynamicStateClient implements StateClient using client-go's dynamic.Interface
// without pulling in heavy controller-runtime dependencies.
type DynamicStateClient struct {
	dyn       dynamic.Interface
	namespace string
}

// NewDynamicStateClient constructs a DynamicStateClient scoped to namespace.
func NewDynamicStateClient(dyn dynamic.Interface, namespace string) *DynamicStateClient {
	if strings.TrimSpace(namespace) == "" {
		namespace = v1alpha1.DefaultCRDNamespace
	}
	return &DynamicStateClient{
		dyn:       dyn,
		namespace: namespace,
	}
}

func (c *DynamicStateClient) resource() dynamic.ResourceInterface {
	return c.dyn.Resource(v1alpha1.DeviceStackStateGVR).Namespace(c.namespace)
}

func (c *DynamicStateClient) Get(ctx context.Context, name string) (*v1alpha1.DeviceStackState, error) {
	u, err := c.resource().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return v1alpha1.FromUnstructured(u)
}

func (c *DynamicStateClient) List(ctx context.Context) ([]v1alpha1.DeviceStackState, error) {
	uList, err := c.resource().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]v1alpha1.DeviceStackState, 0, len(uList.Items))
	for i := range uList.Items {
		item, err := v1alpha1.FromUnstructured(&uList.Items[i])
		if err != nil {
			return nil, err
		}
		out = append(out, *item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Upsert idempotently creates or updates both Spec and /status subresource of a DeviceStackState CRD.
func (c *DynamicStateClient) Upsert(ctx context.Context, desired *v1alpha1.DeviceStackState) (*v1alpha1.DeviceStackState, error) {
	if desired == nil {
		return nil, fmt.Errorf("desired DeviceStackState is nil")
	}

	var saved *v1alpha1.DeviceStackState
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existingU, err := c.resource().Get(ctx, desired.Name, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			toCreate := *desired
			toCreate.Namespace = c.namespace
			if toCreate.Labels == nil {
				toCreate.Labels = map[string]string{}
			}
			toCreate.Labels[manifests.LabelManagedBy] = manifests.ManagedByMaasManager
			u, convErr := v1alpha1.ToUnstructured(&toCreate)
			if convErr != nil {
				return convErr
			}
			createdU, createErr := c.resource().Create(ctx, u, metav1.CreateOptions{})
			if apierrors.IsAlreadyExists(createErr) {
				return apierrors.NewConflict(
					schema.GroupResource{Group: v1alpha1.GroupName, Resource: v1alpha1.DeviceStackStatePlur},
					desired.Name,
					createErr,
				)
			}
			if createErr != nil {
				return createErr
			}
			existingU = createdU
		}

		cur, err := v1alpha1.FromUnstructured(existingU)
		if err != nil {
			return err
		}

		// 1. Update Spec only when it actually differs (avoids unnecessary Generation churn).
		if !reflect.DeepEqual(cur.Spec, desired.Spec) {
			cur.Spec = desired.Spec
			u, convErr := v1alpha1.ToUnstructured(cur)
			if convErr != nil {
				return convErr
			}
			updatedU, updErr := c.resource().Update(ctx, u, metav1.UpdateOptions{})
			if updErr != nil {
				return updErr
			}
			cur, err = v1alpha1.FromUnstructured(updatedU)
			if err != nil {
				return err
			}
		}

		// 2. Update /status subresource.
		nextStatus := desired.Status
		nextStatus.ObservedGeneration = cur.Generation
		if !reflect.DeepEqual(cur.Status, nextStatus) {
			cur.Status = nextStatus
			u, convErr := v1alpha1.ToUnstructured(cur)
			if convErr != nil {
				return convErr
			}
			statusU, stErr := c.resource().UpdateStatus(ctx, u, metav1.UpdateOptions{})
			if stErr != nil {
				return stErr
			}
			cur, err = v1alpha1.FromUnstructured(statusU)
			if err != nil {
				return err
			}
		}

		saved = cur
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("upsert DeviceStackState %s/%s: %w", c.namespace, desired.Name, err)
	}
	return saved, nil
}
