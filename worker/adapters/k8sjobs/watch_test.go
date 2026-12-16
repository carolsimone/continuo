package k8sjobs

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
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
