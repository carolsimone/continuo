// Package k8saccess tells the worker's start-up checks what Kubernetes lets
// the worker do in its namespace, through a SelfSubjectAccessReview of each
// access, and the room the namespace's ResourceQuotas leave for its Jobs.
package k8saccess

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Access implements ports.KubernetesAccess in the worker's namespace.
type Access struct {
	clientset kubernetes.Interface
	namespace string
	workerID  string
}

var _ ports.KubernetesAccess = (*Access)(nil)

// New returns the adapter over clientset for the worker workerID in
// namespace.
func New(clientset kubernetes.Interface, namespace, workerID string) *Access {
	return &Access{clientset: clientset, namespace: namespace, workerID: workerID}
}

// Allowed implements ports.KubernetesAccess: one SelfSubjectAccessReview per
// access, which every account may ask (Kubernetes' system:basic-user).
func (a *Access) Allowed(ctx context.Context, accesses []checks.Access) ([]bool, error) {
	out := make([]bool, len(accesses))
	for i, x := range accesses {
		review, err := a.clientset.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorizationv1.SelfSubjectAccessReview{
			Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: a.namespace, Verb: x.Verb, Group: x.Group, Resource: x.Resource, Subresource: x.Subresource, Name: x.Name}},
		}, metav1.CreateOptions{})
		if err != nil {
			return nil, fmt.Errorf("ask whether the worker may %s: %w", x, err)
		}
		out[i] = review.Status.Allowed
	}
	return out, nil
}

// countedResources are the quota resources a Job of the worker adds to: its
// pod, or the Job itself.
var countedResources = map[corev1.ResourceName]bool{"pods": true, "count/pods": true, "count/jobs.batch": true}

// Quotas implements ports.KubernetesAccess: every limit on pods and Jobs of
// the namespace's ResourceQuotas, ordered by quota and resource, with
// Kubernetes' count of its use (none yet for a quota Kubernetes has not
// counted), and the worker's own share: its Jobs, those of its attempts
// (recipe.WorkerLabel) and its check Jobs (checks.JobLabel), and their
// pods that are not finished, which Kubernetes counts against a pods quota.
func (a *Access) Quotas(ctx context.Context) ([]checks.Quota, error) {
	quotas, err := a.clientset.CoreV1().ResourceQuotas(a.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list the ResourceQuotas: %w", err)
	}
	var out []checks.Quota
	for _, q := range quotas.Items {
		for name, hard := range q.Status.Hard {
			if !countedResources[name] {
				continue
			}
			used := q.Status.Used[name]
			out = append(out, checks.Quota{Name: q.Name, Resource: string(name), Hard: hard.Value(), Used: used.Value()})
		}
		if len(q.Status.Hard) == 0 {
			for name, hard := range q.Spec.Hard {
				if countedResources[name] {
					out = append(out, checks.Quota{Name: q.Name, Resource: string(name), Hard: hard.Value()})
				}
			}
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	slices.SortFunc(out, func(x, y checks.Quota) int {
		return cmp.Or(cmp.Compare(x.Name, y.Name), cmp.Compare(x.Resource, y.Resource))
	})
	ownJobs, ownPods := int64(0), int64(0)
	for _, label := range []string{recipe.WorkerLabel, checks.JobLabel} {
		own := metav1.ListOptions{LabelSelector: label + "=" + a.workerID}
		jobs, err := a.clientset.BatchV1().Jobs(a.namespace).List(ctx, own)
		if err != nil {
			return nil, fmt.Errorf("list the worker's Jobs: %w", err)
		}
		pods, err := a.clientset.CoreV1().Pods(a.namespace).List(ctx, own)
		if err != nil {
			return nil, fmt.Errorf("list the worker's pods: %w", err)
		}
		ownJobs += int64(len(jobs.Items))
		for _, p := range pods.Items {
			if p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
				ownPods++
			}
		}
	}
	for i := range out {
		out[i].Own = ownPods
		if out[i].Resource == "count/jobs.batch" {
			out[i].Own = ownJobs
		}
	}
	return out, nil
}
