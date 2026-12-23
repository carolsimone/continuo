package k8sjobs

import (
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
)

// machines keeps since when each pod the watch delivers has its machine, for
// as long as the pod exists. The watch's handler writes it and the reads of a
// Job read it, so it is safe for concurrent use.
type machines struct {
	mu    sync.Mutex
	since map[types.UID]time.Time
}

// saw takes a change of pod the watch delivered; old is the pod before it, nil
// when the watch shows the pod for the first time. A pod that got its machine
// by this change has it since now, on the worker's clock. One whose machine
// the watch did not see arrive, since it had it when the watch first showed it,
// has it since the time Kubernetes gives. The first time known stands.
func (m *machines) saw(old, pod *corev1.Pod) {
	now := time.Now()
	if pod.Spec.NodeName == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, known := m.since[pod.UID]; known {
		return
	}
	if old != nil && old.Spec.NodeName == "" {
		m.since[pod.UID] = now
	} else if at, ok := scheduledAt(pod); ok {
		m.since[pod.UID] = at
	}
}

// forget drops what is kept of the pod obj is, once it is gone.
func (m *machines) forget(obj any) {
	if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.since, pod.UID)
}

// of returns since when pod has its machine, false while the watch has not
// shown it.
func (m *machines) of(pod *corev1.Pod) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	at, ok := m.since[pod.UID]
	return at, ok
}

// scheduledAt is when Kubernetes gave pod its machine, the time of its
// PodScheduled condition, in whole seconds.
func scheduledAt(pod *corev1.Pod) (time.Time, bool) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue && !c.LastTransitionTime.IsZero() {
			return c.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}
