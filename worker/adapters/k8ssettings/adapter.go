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

// Watcher watches the settings ConfigMap. It is the pause switch as the worker
// last read it, and MaxJobSize the maximum Job size.
type Watcher struct {
	client    kubernetes.Interface
	namespace string
	name      string
	logger    *slog.Logger

	// listWait is how long Watch waits for the first list of the ConfigMap.
	listWait time.Duration

	mu  sync.Mutex
	err error
	// seen is true once the watch delivered the ConfigMap, or its absence.
	seen    bool
	changed chan struct{}

	maxJobSize *maxJobSize
}

var _ ports.Pause = (*Watcher)(nil)

// New returns the watcher of the ConfigMap of the name in the namespace,
// which can tell neither whether the worker is paused nor the maximum Job size
// until Watch has read it.
func New(client kubernetes.Interface, namespace, name string, logger *slog.Logger) *Watcher {
	return &Watcher{client: client, namespace: namespace, name: name, logger: logger, listWait: configmapwatch.ListWait,
		changed: make(chan struct{}, 1), err: &ports.PauseError{Source: source(PausedKey, name), Err: errMissing},
		maxJobSize: newMaxJobSize(name, logger)}
}

// MaxJobSize is the maximum Job size the watcher reads from the ConfigMap.
func (w *Watcher) MaxJobSize() ports.MaxJobSize { return w.maxJobSize }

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
	err := w.err
	w.mu.Unlock()
	if missing {
		w.logger.Warn(noRunMessage, "problem", err.Error())
	}
	return nil
}

// read takes the settings cm, the ConfigMap as the watch delivers it, holds;
// nil is a deleted ConfigMap. It logs each change of the pause switch, and
// signals Changed.
func (w *Watcher) read(cm *corev1.ConfigMap) {
	w.maxJobSize.read(cm)
	err := w.pauseOf(cm)
	w.mu.Lock()
	was, first := w.err, !w.seen
	w.err, w.seen = err, true
	w.mu.Unlock()
	switch {
	case err != nil && (first || was == nil || was.Error() != err.Error()):
		w.logger.Warn(noRunMessage, "problem", err.Error())
	case err == nil && was != nil && !first:
		w.logger.Info("The worker is not paused; it takes Runs again", "config_map", w.name)
	}
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// pauseOf is the state of the switch cm holds: nil while the worker is not
// paused, a *ports.PauseError otherwise; nil cm is a deleted ConfigMap.
func (w *Watcher) pauseOf(cm *corev1.ConfigMap) error {
	if cm == nil {
		return &ports.PauseError{Source: source(PausedKey, w.name), Err: errMissing}
	}
	paused, err := pausedOf(cm.Data, cm.BinaryData)
	switch {
	case err != nil:
		return &ports.PauseError{Source: source(PausedKey, w.name), Err: err}
	case paused:
		return &ports.PauseError{Source: source(PausedKey, w.name)}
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

// Paused returns nil while the worker is not paused, and otherwise a
// *ports.PauseError that says why it takes no new Run.
func (w *Watcher) Paused() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Changed receives a value after Paused changes, at most one waiting.
func (w *Watcher) Changed() <-chan struct{} { return w.changed }
