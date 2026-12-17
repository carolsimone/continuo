package k8ssettings

import (
	"context"
	"log/slog"
	"testing"
	"time"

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

// A worker whose Role does not let it list its settings ConfigMap stops at
// startup, naming the grants it needs, instead of waiting for a list that
// never comes. This test reads client-go's fake clientset with a reaction
// that refuses the list: the real API server harness fails a test on any
// request the API server refuses, which is the case under test here.
func TestWatchFailsNamingTheRoleWhenTheConfigMapCannotBeListed(t *testing.T) {
	client := fake.NewClientset()
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "continuo-worker-settings", nil)
	})
	w := New(client, "continuo", "continuo-worker-settings", slog.New(slog.DiscardHandler))
	w.listWait = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	err := w.Watch(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the settings ConfigMap continuo-worker-settings in continuo was not listed within 200ms")
	assert.Contains(t, err.Error(), "must allow get, list and watch on it")
}

// Once Watch returns, Paused answers with the switch the ConfigMap held when
// the watch started, so a worker that starts paused never takes a Run before
// it read the pause.
func TestWatchReturnsOnceTheSwitchTheConfigMapHoldsIsRead(t *testing.T) {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "continuo-worker-settings", Namespace: "continuo"},
		Data: map[string]string{PausedKey: "false"}}
	for range 10 {
		w := New(fake.NewClientset(cm), "continuo", "continuo-worker-settings", slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		require.NoError(t, w.Watch(ctx))
		err := w.Paused()
		cancel()
		require.NoError(t, err, "Paused answered before the handler read the first list")
	}
}

// The switch reads as Kubernetes users write a boolean, with the spaces a
// value written from a file may carry, and names a value that is no boolean.
func TestTheSwitchReadsABooleanAndNamesAnythingElse(t *testing.T) {
	for value, paused := range map[string]bool{"true": true, "True": true, " true\n": true, "1": true, "false": false, "FALSE": false, "0": false} {
		got, err := pausedOf(map[string]string{PausedKey: value})
		require.NoError(t, err, "%q", value)
		assert.Equal(t, paused, got, "%q", value)
	}
	got, err := pausedOf(map[string]string{})
	require.NoError(t, err)
	assert.False(t, got, "a ConfigMap with no key paused is not paused")
	_, err = pausedOf(map[string]string{PausedKey: "yes"})
	assert.EqualError(t, err, `its value "yes" is no boolean (true or false)`)
}
