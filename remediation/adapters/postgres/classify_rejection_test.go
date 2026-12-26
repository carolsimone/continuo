//go:build integration

package postgres

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/remediation/adapters/s3"
	"github.com/carolsimone/continuo/remediation/domain/event"
	"github.com/carolsimone/continuo/remediation/domain/failure"
	"github.com/carolsimone/continuo/remediation/service/handlers"
	"github.com/carolsimone/continuo/remediation/service/ports"
	"github.com/carolsimone/continuo/remediation/service/uow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A failing node's result block and its log may hold a zero byte, which Postgres
// cannot store. The heal trigger is written to the outbox all the same, with � in
// its place in the node's failure line.
func TestARejectionWhoseFailureHoldsAZeroByteWritesItsHealTrigger(t *testing.T) {
	db := newTestDB(t)
	const logURI, resultURI = "s3://continuo/node/dbt.log", "s3://continuo/node/result.json"
	for name, tc := range map[string]struct {
		objects     map[string]string // the stored objects, by URI
		failureLine string
	}{
		"in the message of the result block": {
			objects: map[string]string{
				logURI:    "a log that tells nothing",
				resultURI: `{"schema_version":1,"status":"error","message":"syntax error at a\u0000b in C:\\u0000"}`,
			},
			failureLine: `syntax error at a�b in C:\u0000`,
		},
		"in the log of a node with no result block": {
			objects:     map[string]string{logURI: "Running with dbt\nDatabase Error: syntax error at a\x00b\n"},
			failureLine: "Database Error: syntax error at a�b",
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			objects := objectstoretest.NewMemory("continuo")
			for uri, body := range tc.objects {
				ref, err := objectstore.ParseRef(uri)
				require.NoError(t, err)
				require.NoError(t, objects.Put(ctx, ref, []byte(body), "text/plain"))
			}
			releaseID := "release-" + uuid.NewString()
			t.Cleanup(func() {
				_, err := db.Exec(`DELETE FROM classification_decision WHERE release_id = $1`, releaseID)
				assert.NoError(t, err)
				_, err = db.Exec(`DELETE FROM remediation_outbox WHERE aggregate_id = $1`, event.AggregateIDForRelease(releaseID))
				assert.NoError(t, err)
			})
			deps := handlers.Deps{
				NewUoW:    func() uow.UnitOfWork { return NewUnitOfWork(db, slog.Default()) },
				LogReader: s3.NewLogReader(objects), Clock: ports.SystemClock{}, Logger: slog.Default(),
			}

			err := handlers.ClassifyRejection(ctx, deps, "acme", []failure.FailureEvidence{{
				Source: pkg_model.RemediationSourceValidation, ReleaseID: releaseID, NodeID: "sales.orders",
				DBTLogURI: logURI, RunResultsURI: resultURI,
			}})

			require.NoError(t, err)
			var stored [][]byte
			require.NoError(t, db.Select(&stored, `SELECT payload FROM remediation_outbox WHERE aggregate_id = $1`, event.AggregateIDForRelease(releaseID)))
			require.Len(t, stored, 1)
			_, payload, err := outbox.UnwrapTenant(stored[0])
			require.NoError(t, err)
			var trigger pkgevents.HealTriggered
			require.NoError(t, json.Unmarshal(payload, &trigger))
			require.Len(t, trigger.Nodes, 1)
			assert.Equal(t, tc.failureLine, trigger.Nodes[0].ErrorExcerpt)
			assert.Equal(t, "logic:syntax_error", trigger.Nodes[0].Reason)
		})
	}
}
