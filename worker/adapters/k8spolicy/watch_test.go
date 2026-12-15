package k8spolicy

import (
	"context"
	"log/slog"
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

// A worker whose Role does not let it list its policy ConfigMap stops at
// startup, naming the grants it needs, instead of waiting for a list that
// never comes. This test reads client-go's fake clientset with a reaction
// that refuses the list: the real API server harness fails a test on any
// request the API server refuses, which is the case under test here.
func TestWatchFailsNamingTheRoleWhenTheConfigMapCannotBeListed(t *testing.T) {
	client := fake.NewClientset()
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "continuo-worker-policy", nil)
	})
	w := New(client, "continuo", "continuo-worker-policy", slog.New(slog.DiscardHandler))
	w.listWait = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	err := w.Watch(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the policy ConfigMap continuo-worker-policy in continuo was not listed within 200ms")
	assert.Contains(t, err.Error(), "must allow get, list and watch on it")
}
