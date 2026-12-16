package failedlogerasure_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure/failedlogerasuretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	acme   = "acme"
	globex = "globex"
	line   = "null value in column email: jane@example.com"
	uri    = "s3://continuo/failed-logs/rel-1/analytics.orders.log"
)

var (
	now     = time.Date(2026, time.December, 16, 9, 30, 0, 0, time.UTC)
	orders  = casebase.PrecedentRef{ReleaseID: "rel-1", NodeID: "analytics.orders"}
	revenue = casebase.PrecedentRef{ReleaseID: "rel-1", NodeID: "analytics.revenue"}
)

// harness is a Service on a Memory holding acme's orders and revenue failure
// precedents and globex's orders, each with a failure line and a log
// address, and a buffer of the Service's JSON log lines.
type harness struct {
	svc   *failedlogerasure.Service
	store *failedlogerasuretest.Memory
	logs  *bytes.Buffer
}

func newHarness(t *testing.T) harness {
	t.Helper()
	store := failedlogerasuretest.NewMemory()
	for _, p := range []struct {
		tenant string
		ref    casebase.PrecedentRef
	}{{acme, orders}, {acme, revenue}, {globex, orders}} {
		store.Plant(t, p.tenant, casebase.FailurePrecedent{
			ReleaseID: p.ref.ReleaseID, NodeID: p.ref.NodeID, Signature: "sig",
			ErrorExcerpt: line, DBTLogURI: uri,
		})
	}
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	return harness{svc: failedlogerasure.NewService(store, func() time.Time { return now }, logger), store: store, logs: logs}
}

// lines returns the failed-log erasure log lines the Service wrote.
func (h harness) lines(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(h.logs.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(l), &m))
		out = append(out, m)
	}
	return out
}

func (h harness) assertWhole(t *testing.T, tenant string, ref casebase.PrecedentRef) {
	t.Helper()
	p, ok := h.store.Find(t, tenant, ref)
	require.True(t, ok)
	assert.Equal(t, line, p.ErrorExcerpt, "%s %v keeps its failure line", tenant, ref)
	assert.Equal(t, uri, p.DBTLogURI, "%s %v keeps its log address", tenant, ref)
	assert.True(t, p.ErasedAt.IsZero(), "%s %v is not erased", tenant, ref)
}

func (h harness) assertErased(t *testing.T, tenant string, ref casebase.PrecedentRef) {
	t.Helper()
	p, ok := h.store.Find(t, tenant, ref)
	require.True(t, ok)
	assert.Empty(t, p.ErrorExcerpt)
	assert.Empty(t, p.DBTLogURI)
	assert.True(t, p.ErasedAt.Equal(now), "%s %v erased at %v, got %v", tenant, ref, now, p.ErasedAt)
	assert.Equal(t, "sig", p.Signature)
}

func request(dryRun bool) failedlogerasure.Request {
	return failedlogerasure.Request{TenantID: acme, UserID: "admin-1", Reason: "ticket ER-12", DryRun: dryRun}
}

func TestEraseTenantErasesTheCallersTenantOnlyAndLogsOnce(t *testing.T) {
	h := newHarness(t)

	got, err := h.svc.EraseTenant(context.Background(), request(false), acme)
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 2, Erased: 2}, got)
	h.assertErased(t, acme, orders)
	h.assertErased(t, acme, revenue)
	h.assertWhole(t, globex, orders)

	again, err := h.svc.EraseTenant(context.Background(), request(false), acme)
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasureCounts{}, again)

	lines := h.lines(t)
	require.Len(t, lines, 1, "one line for the failed-log erasure that changed something, none for the second")
	assert.Equal(t, "failed-log erasure", lines[0]["msg"])
	assert.Equal(t, acme, lines[0]["tenant_id"])
	assert.Equal(t, []any{"tenant acme"}, lines[0]["named"])
	assert.EqualValues(t, 2, lines[0]["failure_lines"])
	assert.Equal(t, "ticket ER-12", lines[0]["reason"])
	assert.Equal(t, "admin-1", lines[0]["user_id"])
}

func TestErasePrecedentsErasesOnlyTheNamedOnes(t *testing.T) {
	h := newHarness(t)
	unknown := casebase.PrecedentRef{ReleaseID: "rel-9", NodeID: "analytics.nothing"}

	got, err := h.svc.ErasePrecedents(context.Background(), request(false), []casebase.PrecedentRef{orders, unknown, orders})
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 1, Erased: 1}, got)
	h.assertErased(t, acme, orders)
	h.assertWhole(t, acme, revenue)
	h.assertWhole(t, globex, orders)

	lines := h.lines(t)
	require.Len(t, lines, 1)
	assert.Equal(t, []any{"rel-1/analytics.orders", "rel-9/analytics.nothing"}, lines[0]["named"])
}

func TestDryRunCountsAndChangesNothing(t *testing.T) {
	h := newHarness(t)

	got, err := h.svc.EraseTenant(context.Background(), request(true), acme)
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 2, Erased: 2}, got)
	got, err = h.svc.ErasePrecedents(context.Background(), request(true), []casebase.PrecedentRef{revenue})
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasureCounts{FailureLines: 1, Erased: 1}, got)

	h.assertWhole(t, acme, orders)
	h.assertWhole(t, acme, revenue)
	assert.Empty(t, h.lines(t), "a dry run logs no failed-log erasure")
}

func TestInvalidRequestsEraseNothing(t *testing.T) {
	cases := map[string]func(svc *failedlogerasure.Service) error{
		"an empty reason": func(svc *failedlogerasure.Service) error {
			r := request(false)
			r.Reason = "  "
			_, err := svc.EraseTenant(context.Background(), r, acme)
			return err
		},
		"another tenant than the caller's": func(svc *failedlogerasure.Service) error {
			_, err := svc.EraseTenant(context.Background(), request(false), globex)
			return err
		},
		"no tenant named": func(svc *failedlogerasure.Service) error {
			_, err := svc.EraseTenant(context.Background(), request(false), "")
			return err
		},
		"no failure precedent named": func(svc *failedlogerasure.Service) error {
			_, err := svc.ErasePrecedents(context.Background(), request(false), nil)
			return err
		},
		"a failure precedent with no node": func(svc *failedlogerasure.Service) error {
			_, err := svc.ErasePrecedents(context.Background(), request(false),
				[]casebase.PrecedentRef{orders, {ReleaseID: "rel-1"}})
			return err
		},
		"a failure precedent with no release": func(svc *failedlogerasure.Service) error {
			_, err := svc.ErasePrecedents(context.Background(), request(false),
				[]casebase.PrecedentRef{{NodeID: "analytics.orders"}})
			return err
		},
		"a named failed-log erasure with an empty reason": func(svc *failedlogerasure.Service) error {
			r := request(false)
			r.Reason = ""
			_, err := svc.ErasePrecedents(context.Background(), r, []casebase.PrecedentRef{orders})
			return err
		},
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			err := call(h.svc)
			assert.True(t, errors.Is(err, failedlogerasure.ErrInvalidRequest), "got %v", err)
			h.assertWhole(t, acme, orders)
			h.assertWhole(t, acme, revenue)
			assert.Empty(t, h.lines(t))
		})
	}
}
