package configmapwatch_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/internal/configmapwatch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// A worker whose Role does not let it list a ConfigMap it watches stops at
// startup, naming the grants it needs, instead of waiting for a list that
// never comes. This test reads client-go's fake clientset with a reaction
// that refuses the list: the real API server harness fails a test on any
// request the API server refuses, which is the case under test here.
func TestWatchFailsNamingTheRoleWhenTheConfigMapCannotBeListed(t *testing.T) {
	client := fake.NewClientset()
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "continuo-worker-settings", nil)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	err := configmapwatch.Watch(ctx, client, "continuo", "continuo-worker-settings", "settings ConfigMap", 200*time.Millisecond,
		func(*corev1.ConfigMap) {})
	require.Error(t, err)
	assert.Equal(t, "the settings ConfigMap continuo-worker-settings in continuo was not listed within 200ms: "+
		"the worker's Role must allow get, list and watch on it", err.Error())
}
