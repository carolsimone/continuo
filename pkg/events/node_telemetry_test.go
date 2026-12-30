package events_test

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

// measured is what an attempt's node telemetry adds up to, as the entry of
// task_status_updated_v1_node_telemetry.json carries it.
func measured() *model.NodeTelemetry {
	return &model.NodeTelemetry{
		CPUTime: new(6412345 * time.Microsecond), MemoryPeakBytes: new(int64(412876800)),
		RuntimeStart: new(8086488 * time.Microsecond), WarehouseTime: new(16300512 * time.Microsecond), RuntimeWork: new(3197 * time.Millisecond),
		QueryTotals: []model.QueryTotals{
			{Kind: "SELECT", Count: 2, Time: 300512 * time.Microsecond, Rows: new(int64(14))},
			{Kind: "CREATE", Count: 1, Time: 16 * time.Second},
		},
		Queries: []model.ListedQuery{
			{Position: 1, Kind: "SELECT", Table: "information_schema.tables", SentAfter: 5500 * time.Millisecond, Time: 250512 * time.Microsecond,
				Rows: new(int64(14)), BeforeCodeStart: true},
			{Position: 2, Kind: "CREATE", Table: "e2e_schema.ftable_e", SentAfter: 9125 * time.Millisecond, Time: 16 * time.Second},
			{Position: 3, Kind: "SELECT", SentAfter: 25750 * time.Millisecond, Time: 50 * time.Millisecond, Failed: true},
		},
	}
}

// The final report of an attempt carries its moments and what the rest of its
// node telemetry adds up to; the report of a failed one carries what there is.
func TestTaskStatusReport_CarriesTheNodeTelemetry(t *testing.T) {
	at := func(s string) *time.Time {
		moment, err := time.Parse(time.RFC3339Nano, s)
		require.NoError(t, err)
		return &moment
	}
	_, p, err := events.DecodeTaskStatusReport(fixtureFields(t, loadTaskStatusReportFixture(t, "testdata/task_status_updated_v1_node_telemetry.json").Fields))
	require.NoError(t, err)

	assert.Equal(t, at("2026-10-20T23:01:24.318Z"), p.MainContainerStartedAt)
	assert.Equal(t, at("2026-10-20T23:01:32.655Z"), p.CodeStartedAt)
	assert.Equal(t, at("2026-10-20T23:01:51.902Z"), p.RuntimeExitedAt)
	assert.Equal(t, int64(1<<30), p.MemoryLimitBytes)
	assert.Equal(t, measured(), p.NodeTelemetry.ToDomain())
	assert.Equal(t, p.NodeTelemetry, events.NodeTelemetryOf(measured()))

	_, failed, err := events.DecodeTaskStatusReport(fixtureFields(t, loadTaskStatusReportFixture(t, "testdata/task_status_updated_v1_failed.json").Fields))
	require.NoError(t, err)
	assert.Equal(t, at("2026-10-20T23:01:24.318Z"), failed.MainContainerStartedAt)
	assert.Nil(t, failed.RuntimeExitedAt)
	assert.Zero(t, failed.MemoryLimitBytes, "a report that names no limit")
	assert.Nil(t, failed.NodeTelemetry.ToDomain())
	assert.Nil(t, events.NodeTelemetryOf(nil))
}

// A number nobody measured is left out, so nobody takes it for 0, and a 0 is
// written.
func TestNodeTelemetry_WhatIsMissingIsLeftOutAndAZeroIsNot(t *testing.T) {
	nothing, err := json.Marshal(events.NodeTelemetryOf(&model.NodeTelemetry{}))
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(nothing))

	none := &model.NodeTelemetry{WarehouseTime: new(time.Duration(0)), QueryTotals: []model.QueryTotals{{Kind: "BEGIN", Count: 1, Rows: new(int64(0))}},
		Queries: []model.ListedQuery{{Position: 1, Kind: "BEGIN", Rows: new(int64(0))}}}
	raw, err := json.Marshal(events.NodeTelemetryOf(none))
	require.NoError(t, err)
	assert.JSONEq(t, `{"warehouse_time_seconds":0,"query_totals":[{"kind":"BEGIN","count":1,"time_seconds":0,"rows":0}],
		"queries":[{"position":1,"kind":"BEGIN","sent_after_seconds":0,"time_seconds":0,"rows":0}]}`, string(raw))

	var back events.NodeTelemetry
	require.NoError(t, json.Unmarshal(raw, &back))
	assert.Equal(t, none, back.ToDomain())
}

// The longest time there is stays the longest, whatever a node's pod told.
func TestNodeTelemetry_TheLongestTimeStaysOne(t *testing.T) {
	longest := time.Duration(math.MaxInt64)

	back := events.NodeTelemetryOf(&model.NodeTelemetry{CPUTime: &longest}).ToDomain()

	assert.InDelta(t, longest.Seconds(), back.CPUTime.Seconds(), 1)
}
