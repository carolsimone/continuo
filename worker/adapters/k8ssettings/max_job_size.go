package k8ssettings

import (
	"errors"
	"strings"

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

// maxJobSizesOf is the maximum Job size cm, the ConfigMap of the name, holds
// under its key, in data or binaryData, or a *ports.MaxJobSizeError that says why
// it tells none; nil cm is a missing ConfigMap. A ConfigMap with no such key,
// which a chart that knows no maximum writes, holds the chart's default.
func maxJobSizesOf(cm *corev1.ConfigMap, name string) (pkgmodel.MaxJobSizes, error) {
	if cm == nil {
		return pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: source(MaxJobSizeKey, name), Err: errMissing}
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
		return pkgmodel.MaxJobSizes{}, &ports.MaxJobSizeError{Source: source(MaxJobSizeKey, name), Err: err}
	}
	return most, nil
}

// logMaxJobSize writes a change of the maximum Job size from was to now.
func (w *Watcher) logMaxJobSize(was, now ports.CurrentSettings) {
	switch problem := now.MaxJobSizeProblem; {
	case problem != nil && (was.MaxJobSizeProblem == nil || was.MaxJobSizeProblem.Error() != problem.Error()):
		w.logger.Warn(noRunMessage, "problem", problem.Error())
	case problem == nil && (was.MaxJobSizeProblem != nil || !was.MaxJobSizes.Equal(now.MaxJobSizes)):
		w.logger.Info("The maximum Job size changed", "default_memory", pkgmodel.MemoryText(now.MaxJobSizes.Default.MemoryBytes),
			"default_cpu", pkgmodel.CPUText(now.MaxJobSizes.Default.CPUMillicores), "projects", len(now.MaxJobSizes.Projects))
	}
}
