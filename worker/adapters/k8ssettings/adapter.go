// Package k8ssettings reads the worker's settings ConfigMap, which the
// worker watches by name (configmapwatch), so a change applies within seconds
// with no restart. Its key paused is the customer's pause switch and its key
// maxJobSize the maximum Job size. The worker's Role lets it get, list and watch
// that one ConfigMap.
package k8ssettings

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/internal/configmapwatch"
	"github.com/carolsimone/continuo/worker/service/ports"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
)

// PausedKey is the key of the ConfigMap that holds the pause switch.
const PausedKey = "paused"

// noRunMessage is what the worker logs when a key of its settings ConfigMap
// starts to keep it from new Runs, and again when the reason changes.
const noRunMessage = "The worker takes no new Run; the Jobs already running finish"

// maxQuoted is how many bytes of a value that is no boolean the problem
// quotes: a ConfigMap may hold up to 1 MiB.
const maxQuoted = 64

// errMissing is why the worker can tell nothing its settings ConfigMap holds
// while the ConfigMap is missing.
var errMissing = errors.New("the ConfigMap is missing")

// Watcher watches the settings ConfigMap, and holds what the version it last read
// says.
type Watcher struct {
	client    kubernetes.Interface
	namespace string
	name      string
	logger    *slog.Logger

	// listWait is how long Watch waits for the first list of the ConfigMap.
	listWait time.Duration

	mu  sync.Mutex
	now ports.CurrentSettings
	// seen is true once the watch delivered the ConfigMap, or its absence.
	seen    bool
	changed chan struct{}
}

var _ ports.Settings = (*Watcher)(nil)

// New returns the watcher of the ConfigMap of the name in the namespace,
// which can tell neither whether the worker is paused nor the maximum Job size
// until Watch has read it.
func New(client kubernetes.Interface, namespace, name string, logger *slog.Logger) *Watcher {
	return &Watcher{client: client, namespace: namespace, name: name, logger: logger, listWait: configmapwatch.ListWait,
		changed: make(chan struct{}, 1), now: settingsOf(nil, name)}
}

// Watch lists and watches the ConfigMap until ctx ends, and returns once its
// handler has read the first list, so both settings answer from it from then on. It
// fails when ctx ends first, or when the first list is not read within
// listWait, naming the grants the worker's Role must give. A ConfigMap the
// first list does not hold reaches no handler, so Watch logs it here.
func (w *Watcher) Watch(ctx context.Context) error {
	if err := configmapwatch.Watch(ctx, w.client, w.namespace, w.name, "settings ConfigMap", w.listWait, w.read); err != nil {
		return err
	}
	w.mu.Lock()
	missing := !w.seen
	w.seen = true
	pause := w.now.PauseProblem
	w.mu.Unlock()
	if missing {
		w.logger.Warn(noRunMessage, "problem", pause.Error())
	}
	return nil
}

// read takes what cm, the ConfigMap as the watch delivers it, holds; nil is a
// deleted ConfigMap. It logs each change of a setting, and signals Changed.
func (w *Watcher) read(cm *corev1.ConfigMap) {
	now := settingsOf(cm, w.name)
	w.mu.Lock()
	was, first := w.now, !w.seen
	w.now, w.seen = now, true
	w.mu.Unlock()
	w.logPause(was.PauseProblem, now.PauseProblem, first)
	w.logMaxJobSize(was, now)
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// settingsOf is what cm, the ConfigMap of the name, holds; nil cm is a missing
// ConfigMap.
func settingsOf(cm *corev1.ConfigMap, name string) ports.CurrentSettings {
	most, problem := maxJobSizesOf(cm, name)
	return ports.CurrentSettings{PauseProblem: pauseOf(cm, name), MaxJobSizes: most, MaxJobSizeProblem: problem}
}

// logPause writes a change of the pause switch from was to now; first tells
// that the watcher read no ConfigMap before.
func (w *Watcher) logPause(was, now error, first bool) {
	switch {
	case now != nil && (first || was == nil || was.Error() != now.Error()):
		w.logger.Warn(noRunMessage, "problem", now.Error())
	case now == nil && was != nil && !first:
		w.logger.Info("The worker is not paused; it takes Runs again", "config_map", w.name)
	}
}

// pauseOf is the state of the switch cm holds: nil while the worker is not
// paused, a *ports.PauseError otherwise.
func pauseOf(cm *corev1.ConfigMap, name string) error {
	if cm == nil {
		return &ports.PauseError{Source: source(PausedKey, name), Err: errMissing}
	}
	paused, err := pausedOf(cm.Data, cm.BinaryData)
	switch {
	case err != nil:
		return &ports.PauseError{Source: source(PausedKey, name), Err: err}
	case paused:
		return &ports.PauseError{Source: source(PausedKey, name)}
	}
	return nil
}

// pausedOf reads the pause switch of the ConfigMap's data and binaryData,
// which Kubernetes keeps from holding the same key: the key paused, in
// either, holds a boolean as strconv.ParseBool reads one (true, false, t, f,
// 1, 0, and their capitalised forms), with any spaces around it left out; a
// ConfigMap with no such key is not paused, the chart's default.
func pausedOf(data map[string]string, binary map[string][]byte) (bool, error) {
	value, ok := valueOf(data, binary, PausedKey)
	if !ok {
		return false, nil
	}
	paused, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		shown := value
		if len(shown) > maxQuoted {
			shown = shown[:maxQuoted] + "…"
		}
		return false, fmt.Errorf("its value %q is no boolean (true or false)", shown)
	}
	return paused, nil
}

// valueOf is what the ConfigMap's data or binaryData holds under key, and whether
// either holds it.
func valueOf(data map[string]string, binary map[string][]byte, key string) (string, bool) {
	if value, ok := data[key]; ok {
		return value, true
	}
	raw, ok := binary[key]
	return string(raw), ok
}

// source names the key of the ConfigMap of the name, as the errors of a setting
// name it.
func source(key, name string) string { return "the key " + key + " of ConfigMap " + name }

// Current returns what the version of the ConfigMap the watcher last read holds.
func (w *Watcher) Current() ports.CurrentSettings {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.now
}

// Changed receives a value after Current changes, at most one waiting.
func (w *Watcher) Changed() <-chan struct{} { return w.changed }
