//go:build integration

package k8ssettings_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/k8ssettings"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/maxjobsizetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maxSource is the adapter's maximum Job size, with the settings ConfigMap the
// tests change, which keeps its key paused beside it.
type maxSource struct {
	ports.MaxJobSize
	settings source
}

func (s maxSource) Write(t testing.TB, cpu, memory, mlMemory string) {
	s.put(t, fmt.Sprintf(`{"default":{"cpu":%q,"memory":%q},"projects":{"ml":{"memory":%q}}}`, cpu, memory, mlMemory))
}

func (s maxSource) WriteUnreadable(t testing.TB) {
	s.put(t, `{"default":{"cpu":"4","memory":"lots"},"projects":{}}`)
}

func (s maxSource) put(t testing.TB, maximum string) {
	s.settings.put(t, map[string]string{k8ssettings.PausedKey: "false", k8ssettings.MaxJobSizeKey: maximum})
}

func (s maxSource) DropKey(t testing.TB) { s.settings.Unpause(t) }
func (s maxSource) Delete(t testing.TB)  { s.settings.Delete(t) }

// ChangeAnotherKey pauses the worker, and returns once the adapter read it, so
// it read the maximum of the same change too.
func (s maxSource) ChangeAnotherKey(t testing.TB) {
	cm := s.settings.get(t)
	cm.Data[k8ssettings.PausedKey] = "true"
	s.settings.put(t, cm.Data)
	require.Eventually(t, func() bool {
		err := s.settings.Paused()
		return err != nil && strings.HasPrefix(err.Error(), "paused by the customer")
	}, 10*time.Second, 20*time.Millisecond, "the change of the other key never arrived")
}

func newMaxSource(t *testing.T) maxSource {
	settings := newSource(t).(source)
	return maxSource{MaxJobSize: settings.MaxJobSize(), settings: settings}
}

// The adapter keeps the contract of ports.MaxJobSize against a real API server,
// as the worker's ServiceAccount under the chart's Role: a changed ConfigMap
// changes the maximum with no restart.
func TestTheAdapterKeepsTheMaximumJobSizeContract(t *testing.T) {
	maxjobsizetest.RunContract(t, func(t *testing.T) maxjobsizetest.Source { return newMaxSource(t) })
}

// A worker that starts reads the maximum before Watch returns, so it judges no
// Run before it knows it.
func TestAWorkerThatStartsReadsTheMaximumBeforeWatchReturns(t *testing.T) {
	first := newMaxSource(t)
	first.Write(t, "2", "2Gi", "64Gi")
	client := first.settings.client
	w := k8ssettings.New(client, first.settings.ns, configMap, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, w.Watch(ctx))

	most, err := w.MaxJobSize().Current()
	require.NoError(t, err)
	assert.Equal(t, pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 2000, MemoryBytes: 2 << 30},
		Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}, most)
	require.NoError(t, w.Paused())
}

// A maximum that cannot be read leaves the pause switch as it is: the worker is
// not paused, and says which key is wrong.
func TestAnUnreadableMaximumIsNoPause(t *testing.T) {
	s := newMaxSource(t)
	s.WriteUnreadable(t)
	require.Eventually(t, func() bool {
		_, err := s.Current()
		return err != nil && !strings.Contains(err.Error(), "is missing")
	}, 10*time.Second, 20*time.Millisecond, "the unreadable maximum never arrived")
	_, err := s.Current()
	require.EqualError(t, err, `the worker cannot tell the maximum Job size (the key maxJobSize of ConfigMap worker-settings): `+
		`default.memory "lots" is no whole number of Ki, Mi, Gi, Ti, k, M, G or T up to 64Ti, such as 512Mi`)
	require.Eventually(t, func() bool { return s.settings.Paused() == nil }, 10*time.Second, 20*time.Millisecond, "the pause switch reads off")
}
