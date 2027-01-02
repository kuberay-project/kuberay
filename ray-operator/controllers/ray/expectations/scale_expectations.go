package expectations

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const HeadGroup = ""

// UnobservedDelete tracks a successful delete of a worker missing from the
// cached list. A cache miss cannot confirm its removal in a later pass.
const UnobservedDelete ScaleAction = "unobserved-delete"

// ScaleAction is the action of scale, like create and delete.
type ScaleAction string

const (
	// Create action
	Create ScaleAction = "create"
	// Delete action
	Delete ScaleAction = "delete"
)

const (
	// GroupIndex indexes pods within the specified group in RayCluster
	GroupIndex = "group"
	// RayClusterIndex indexes pods within the RayCluster
	RayClusterIndex = "raycluster"
)

var ExpectationsTimeout = time.Second * 30

// RayClusterScaleExpectation is an interface that to set and wait on expectations of RayCluster groups scale.
type RayClusterScaleExpectation interface {
	ExpectScalePod(namespace, rayClusterName, group, podName string, action ScaleAction)
	UnobservedDeletes(namespace, rayClusterName, group string) sets.Set[string]
	ForgetPod(namespace, name string)
	IsSatisfied(ctx context.Context, namespace, rayClusterName, group string) bool
	Delete(rayClusterName, namespace string)
}

func NewRayClusterScaleExpectation(client client.Client) RayClusterScaleExpectation {
	return &rayClusterScaleExpectationImpl{
		Client:     client,
		itemsCache: cache.NewIndexer(rayPodKey, cache.Indexers{GroupIndex: groupIndexFunc, RayClusterIndex: rayClusterIndexFunc}),
	}
}

type rayClusterScaleExpectationImpl struct {
	client.Client
	// itemsCache is only used to cache rayPod.
	itemsCache cache.Indexer
}

func (r *rayClusterScaleExpectationImpl) ExpectScalePod(namespace, rayClusterName, group, name string, action ScaleAction) {
	// Strictly limit the data type stored in itemsCache to rayPod.
	// If an error occurs, it must be due to an issue with our usage. We should panic immediately instead of returning an error.
	if err := r.itemsCache.Add(&rayPod{
		name:            name,
		namespace:       namespace,
		group:           group,
		rayCluster:      rayClusterName,
		action:          action,
		recordTimestamp: time.Now(),
	}); err != nil {
		// If an error occurs, it indicates that there is an issue with our KeyFunc.
		// This is a fatal error, panic it.
		panic(err)
	}
}

func (r *rayClusterScaleExpectationImpl) isPodScaled(ctx context.Context, rp *rayPod) bool {
	pod := &corev1.Pod{}
	switch rp.action {
	case Create:
		if err := r.Get(ctx, types.NamespacedName{Name: rp.name, Namespace: rp.namespace}, pod); err == nil {
			return true
		}
		// Tolerating extreme case:
		//   The first reconciliation created a Pod. If the Pod was quickly deleted from etcd by another component
		//   before the second reconciliation. This would lead to never satisfying the expected condition.
		//   Avoid this by setting a timeout.
		return rp.recordTimestamp.Add(ExpectationsTimeout).Before(time.Now())
	case Delete:
		if err := r.Get(ctx, types.NamespacedName{Name: rp.name, Namespace: rp.namespace}, pod); err != nil {
			return errors.IsNotFound(err)
		}
	}
	return false
}

func (r *rayClusterScaleExpectationImpl) groupItems(namespace, rayClusterName, group string) []any {
	items, err := r.itemsCache.ByIndex(GroupIndex, fmt.Sprintf("%s/%s/%s", namespace, rayClusterName, group))
	if err != nil {
		// An error occurs when there is no corresponding IndexFunc for GroupIndex. This should be a fatal error.
		panic(err)
	}
	return items
}

func (r *rayClusterScaleExpectationImpl) UnobservedDeletes(namespace, rayClusterName, group string) sets.Set[string] {
	names := sets.New[string]()
	for _, item := range r.groupItems(namespace, rayClusterName, group) {
		if rp := item.(*rayPod); rp.action == UnobservedDelete {
			names.Insert(rp.name)
		}
	}
	return names
}

func (r *rayClusterScaleExpectationImpl) ForgetPod(namespace, name string) {
	if err := r.itemsCache.Delete(&rayPod{namespace: namespace, name: name}); err != nil {
		panic(err)
	}
}

func (r *rayClusterScaleExpectationImpl) IsSatisfied(ctx context.Context, namespace, rayClusterName, group string) (isSatisfied bool) {
	items := r.groupItems(namespace, rayClusterName, group)
	for i := range items {
		rp := items[i].(*rayPod)
		// These workers reserve individual slots without blocking the group.
		if rp.action == UnobservedDelete {
			continue
		}
		if !r.isPodScaled(ctx, rp) {
			return false
		}

		r.ForgetPod(rp.namespace, rp.name)
	}
	return true
}

func (r *rayClusterScaleExpectationImpl) Delete(rayClusterName, namespace string) {
	items, err := r.itemsCache.ByIndex(RayClusterIndex, fmt.Sprintf("%s/%s", namespace, rayClusterName))
	if err != nil {
		// An error occurs when there is no corresponding IndexFunc for RayClusterIndex. This should be a fatal error.
		panic(err)
	}
	for _, item := range items {
		if err := r.itemsCache.Delete(item); err != nil {
			// Fatal error in KeyFunc.
			panic(err)
		}
	}
}

type rayPod struct {
	recordTimestamp time.Time
	action          ScaleAction
	name            string
	namespace       string
	rayCluster      string
	group           string
}

func (p *rayPod) Key() string {
	return fmt.Sprintf("%s/%s", p.namespace, p.name)
}

func (p *rayPod) GroupKey() string {
	return fmt.Sprintf("%s/%s/%s", p.namespace, p.rayCluster, p.group)
}

func (p *rayPod) ClusterKey() string {
	return fmt.Sprintf("%s/%s", p.namespace, p.rayCluster)
}

// rayPodKey is used only for getting rayPod.Key(). The type of obj must be rayPod.
func rayPodKey(obj any) (string, error) {
	return obj.(*rayPod).Key(), nil
}

// groupIndexFunc is used only for getting rayPod.GroupKey(). The type of obj must be rayPod.
func groupIndexFunc(obj any) ([]string, error) {
	return []string{obj.(*rayPod).GroupKey()}, nil
}

// rayClusterIndexFunc is used only for getting rayPod.ClusterKey(). The type of obj must be rayPod.
func rayClusterIndexFunc(obj any) ([]string, error) {
	return []string{obj.(*rayPod).ClusterKey()}, nil
}

func NewFakeRayClusterScaleExpectation() RayClusterScaleExpectation {
	return &fakeRayClusterScaleExpectation{}
}

type fakeRayClusterScaleExpectation struct{}

func (r *fakeRayClusterScaleExpectation) ExpectScalePod(_, _, _, _ string, _ ScaleAction) {
}

func (r *fakeRayClusterScaleExpectation) UnobservedDeletes(_, _, _ string) sets.Set[string] {
	return sets.New[string]()
}

func (r *fakeRayClusterScaleExpectation) ForgetPod(_, _ string) {}

func (r *fakeRayClusterScaleExpectation) IsSatisfied(_ context.Context, _, _, _ string) bool {
	return true
}

func (r *fakeRayClusterScaleExpectation) Delete(_, _ string) {}
