package k8sjobs

import (
	"cmp"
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
	} else if at := scheduledAt(pod); !at.IsZero() {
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

// of returns since when pod has its machine, zero while the watch has not shown
// it.
func (m *machines) of(pod *corev1.Pod) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.since[pod.UID]
}

// noMachineReason is why pod has no machine, as its PodScheduled condition
// says: its message, such as "0/3 nodes are available: 3 Insufficient memory.",
// or its one-word reason when it has none; empty while Kubernetes has said
// nothing and once the pod has its machine.
func noMachineReason(pod *corev1.Pod) string {
	if pod.Spec.NodeName != "" {
		return ""
	}
	c, _ := podScheduled(pod)
	return cmp.Or(c.Message, c.Reason)
}

// scheduledAt is when Kubernetes gave pod its machine, the time of its
// PodScheduled condition, in whole seconds; zero while it has none.
func scheduledAt(pod *corev1.Pod) time.Time {
	if c, scheduled := podScheduled(pod); scheduled {
		return c.LastTransitionTime.Time
	}
	return time.Time{}
}

// podScheduled returns pod's PodScheduled condition, which is empty while
// Kubernetes set none, and whether it says that pod has a machine.
func podScheduled(pod *corev1.Pod) (c corev1.PodCondition, scheduled bool) {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			return c, c.Status == corev1.ConditionTrue
		}
	}
	return corev1.PodCondition{}, false
}
