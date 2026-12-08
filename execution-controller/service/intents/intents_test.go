package intents_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/stretchr/testify/assert"
)

type notifier struct {
	told []workerconn.Identity
	err  error
}

func (n *notifier) Notify(_ context.Context, id workerconn.Identity) error {
	n.told = append(n.told, id)
	return n.err
}

// Notify tells the instances of the worker's new intent; a failure is only
// logged, and no notifier tells nobody.
func TestNotifyTellsTheInstancesAndLogsAFailure(t *testing.T) {
	id := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))

	ok := &notifier{}
	intents.Notify(ok, logger, id, "stop_run")
	assert.Equal(t, []workerconn.Identity{id}, ok.told)
	assert.Empty(t, logs.String())

	intents.Notify(&notifier{err: errors.New("database down")}, logger, id, "claim")
	assert.Contains(t, logs.String(), "database down")

	intents.Notify(nil, logger, id, "run")
}
