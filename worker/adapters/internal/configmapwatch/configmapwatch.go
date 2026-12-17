// Package configmapwatch watches one ConfigMap of the worker's namespace by
// name through the Kubernetes API (a list and a watch with a metadata.name
// field selector), so the worker reads a change within seconds with no
// restart: the kubelet refreshes a mounted ConfigMap only after a minute or
// more. A Role that lets the worker get, list and watch that one name allows
// it, and no other object.
package configmapwatch

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// ListWait is how long Watch waits for the first list of the ConfigMap: the
// API server answers it in a moment, so a list still missing then is one it
// refuses, most likely for a Role that does not allow it.
const ListWait = time.Minute

// Watch lists and watches the ConfigMap name in namespace until ctx ends,
// and calls read with the ConfigMap each time the watch delivers it, nil once
// it is deleted. It returns once read has handled the first list, so the
// reader answers from the ConfigMap from then on. It fails when ctx ends
// first, or when the first list is not read within listWait, naming the
// grants the worker's Role must give. called is what its errors call the
// ConfigMap, such as "policy ConfigMap".
func Watch(ctx context.Context, client kubernetes.Interface, namespace, name, called string, listWait time.Duration,
	read func(*corev1.ConfigMap)) error {
	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("metadata.name", name).String()
		}))
	informer := factory.Core().V1().ConfigMaps().Informer()
	handled, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { read(configMapOf(obj)) },
		UpdateFunc: func(_, obj any) { read(configMapOf(obj)) },
		DeleteFunc: func(any) { read(nil) },
	})
	if err != nil {
		return fmt.Errorf("watch the %s %s: %w", called, name, err)
	}
	factory.Start(ctx.Done())
	listed, cancel := context.WithTimeout(ctx, listWait)
	defer cancel()
	// The handler's own HasSynced, not the informer's: it is true once the
	// handler has read the first list, so the reader answers from it.
	if !cache.WaitForCacheSync(listed.Done(), handled.HasSynced) {
		if ctx.Err() != nil {
			return fmt.Errorf("the %s %s was never listed: %w", called, name, ctx.Err())
		}
		return fmt.Errorf("the %s %s in %s was not listed within %s: the worker's Role must allow get, list and watch on it",
			called, name, namespace, listWait)
	}
	return nil
}

// configMapOf is the ConfigMap obj holds, nil when it holds none.
func configMapOf(obj any) *corev1.ConfigMap {
	cm, _ := obj.(*corev1.ConfigMap)
	return cm
}
