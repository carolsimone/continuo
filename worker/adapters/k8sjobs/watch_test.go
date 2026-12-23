package k8sjobs

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A worker whose Role does not let it list its Jobs, or their pods, stops at
// startup naming the grants it needs, instead of waiting for a list that
// never comes. This test reads client-go's fake clientset with a reaction
// that refuses the list: the real API server harness fails a test on any
// request the API server refuses, which is the case under test here.
func TestWatchFailsNamingTheRoleWhenTheJobsOrPodsCannotBeListed(t *testing.T) {
	for _, refused := range []string{"jobs", "pods"} {
		t.Run(refused, func(t *testing.T) {
			client := fake.NewClientset()
			client.PrependReactor("list", refused, func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: refused}, "", nil)
			})
			j := New(client, Settings{Namespace: "continuo", WorkerID: "w1"})
			j.listWait = 200 * time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			t.Cleanup(cancel)
			err := j.Watch(ctx)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "the worker's Jobs and their pods in continuo were not listed within 200ms")
			assert.Contains(t, err.Error(), "the worker's Role must allow list and watch on jobs and on pods")
			assert.NoError(t, ctx.Err(), "Watch waited for ctx to end instead of its bound")
		})
	}
}

// The watch keeps since when a pod has its machine only while the pod exists,
// so a worker that runs for weeks keeps none of the pods that are gone. No
// read of the adapter shows what it still keeps, so the test counts it here.
func TestTheWatchForgetsTheMachineOfAPodThatIsGone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	client := fake.NewClientset()
	pods := client.CoreV1().Pods("continuo")
	_, err := pods.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", UID: "uid-1", Labels: map[string]string{recipe.WorkerLabel: "w1", jobNameLabel: "job-1"}},
		Spec:       corev1.PodSpec{NodeName: "machine-1"},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	j := New(client, Settings{Namespace: "continuo", WorkerID: "w1"})
	require.NoError(t, j.Watch(ctx))
	kept := func() int {
		j.machines.mu.Lock()
		defer j.machines.mu.Unlock()
		return len(j.machines.since)
	}
	require.Equal(t, 1, kept())

	require.NoError(t, pods.Delete(ctx, "job-1-x", metav1.DeleteOptions{}))

	assert.Eventually(t, func() bool { return kept() == 0 }, 5*time.Second, 10*time.Millisecond)
}
