package k8ssettings

import (
	"errors"
	"log/slog"
	"strings"
	"sync"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/service/ports"
	corev1 "k8s.io/api/core/v1"
)

// MaxJobSizeKey is the key of the ConfigMap that holds the maximum Job size, in
// the form config.ParseMaxJobSize reads.
const MaxJobSizeKey = "maxJobSize"

// maxProblem is how many bytes of what is wrong with a value the problem keeps,
// less a character that would be cut in two: a ConfigMap may hold up to 1 MiB.
const maxProblem = 500

// maxJobSize is the maximum Job size as the worker last read it from its settings
// ConfigMap.
type maxJobSize struct {
	source string
	logger *slog.Logger

	mu      sync.Mutex
	most    pkgmodel.MaxJobSizes
	err     error
	changed chan struct{}
}

var _ ports.MaxJobSize = (*maxJobSize)(nil)

// newMaxJobSize is the maximum the ConfigMap of the name holds, unknown until
// read has it.
func newMaxJobSize(name string, logger *slog.Logger) *maxJobSize {
	from := source(MaxJobSizeKey, name)
	return &maxJobSize{source: from, logger: logger, changed: make(chan struct{}, 1),
		err: &ports.MaxJobSizeError{Source: from, Err: errMissing}}
}

// read takes the maximum cm, the ConfigMap as the watch delivers it, holds; nil
// is a deleted ConfigMap. A change is logged and signalled on Changed; a change
// of another key of the ConfigMap is neither.
func (m *maxJobSize) read(cm *corev1.ConfigMap) {
	most, err := m.maxOf(cm)
	m.mu.Lock()
	was, wasErr := m.most, m.err
	m.most, m.err = most, err
	m.mu.Unlock()
	switch {
	case err != nil:
		if wasErr != nil && wasErr.Error() == err.Error() {
			return
		}
		m.logger.Warn(noRunMessage, "problem", err.Error())
	case wasErr == nil && was.Equal(most):
		return
	default:
		m.logger.Info("The maximum Job size changed", "default_memory", pkgmodel.MemoryText(most.Default.MemoryBytes),
			"default_cpu", pkgmodel.CPUText(most.Default.CPUMillicores), "projects", len(most.Projects))
	}
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

// maxOf is the maximum cm holds under its key, in data or binaryData. A
// ConfigMap with no such key, which a chart that knows no maximum writes, holds
// the chart's default.
func (m *maxJobSize) maxOf(cm *corev1.ConfigMap) (pkgmodel.MaxJobSizes, error) {
	if cm == nil {
		return pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: m.source, Err: errMissing}
	}
	value, ok := valueOf(cm.Data, cm.BinaryData, MaxJobSizeKey)
	if !ok {
		return jobsize.DefaultMax(), nil
	}
	most, err := config.ParseMaxJobSize([]byte(value))
	if err != nil {
		if text := err.Error(); len(text) > maxProblem {
			err = errors.New(strings.ToValidUTF8(text[:maxProblem], "") + "…")
		}
		return pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: m.source, Err: err}
	}
	return most, nil
}

// Current returns the maximum as last read, or a *ports.MaxJobSizeError that
// says why the worker knows none.
func (m *maxJobSize) Current() (pkgmodel.MaxJobSizes, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.most, m.err
}

// Changed receives a value after Current changes, at most one waiting.
func (m *maxJobSize) Changed() <-chan struct{} { return m.changed }
