package model

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// Report is what execution-controller reported of one production attempt:
// its status and every fact known of it when the report was written. Status
// is a value of the attempt_status vocabulary: queued once the attempt was
// accepted and waits for Job capacity or its Job, running once its main container
// started, succeeded, failed or stopped once it ended and no pod of it can run
// again; stopped is an attempt that was asked to stop and did not succeed
// first, and carries no failure. Telemetry is the attempt's moments, where its pod
// runs and how much memory it may use, and NodeTelemetry what the rest of its node
// telemetry adds up to, nil until the attempt ended. A report is cumulative, so the
// last one stands for all before it.
type Report struct {
	Status           pkgmodel.AttemptStatus
	QueuedAt         *time.Time
	Telemetry        workerconn.Telemetry
	NodeTelemetry    *pkgmodel.NodeTelemetry
	StartedAt        *time.Time
	FinishedAt       *time.Time
	ExecutionSeconds *float64
	ExitCode         *int32
	FailureReason    pkgmodel.FailureReason
	ErrorMessage     string
	LogKey           string
	RunResultsKey    string
	ParseCache       string
	ParseCacheReason string
	// DependentsCheck is what the seed's dependents check found in the warehouse; nil
	// when the attempt ran none.
	DependentsCheck *seedreload.Findings
}

// InterimStatus is the status of a report written while the attempt goes on:
// queued until its main container started, running after that. It reports
// false for an attempt no such report is written of: one that is not handed
// to its worker yet, that was asked to stop (its next report tells how it
// ended) or that ended, and one that is no task's.
func (d *Deployment) InterimStatus() (pkgmodel.AttemptStatus, bool) {
	if d.mode != ModeProduction {
		return "", false
	}
	switch d.status {
	case StatusStarting:
		return pkgmodel.AttemptStatusQueued, true
	case StatusRunning:
		return pkgmodel.AttemptStatusRunning, true
	default:
		return "", false
	}
}

// ReportOf builds the report of d's attempt with status from everything
// observed of it: queued when the deployment was accepted, its node telemetry, the
// main container's start and end and the time between them, its exit code, the
// log and result keys, the parse cache and the dependents check's findings, and, for a failure, its reason
// and errorMessage. A stopped report carries errorMessage as its note, such
// as since when an offline worker stayed away, and no reason.
func (d *Deployment) ReportOf(status pkgmodel.AttemptStatus, errorMessage string) Report {
	f := d.facts
	queued := d.createdAt
	r := Report{
		Status: status, QueuedAt: &queued, Telemetry: f.Telemetry, NodeTelemetry: f.NodeTelemetry,
		StartedAt: f.StartedAt, FinishedAt: f.FinishedAt, ExitCode: f.ExitCode,
		LogKey: f.LogKey, RunResultsKey: f.RunResultsKey, ParseCache: f.ParseCache, ParseCacheReason: f.ParseCacheReason,
		DependentsCheck: f.DependentsCheck,
	}
	if f.StartedAt != nil && f.FinishedAt != nil {
		secs := f.FinishedAt.Sub(*f.StartedAt).Seconds()
		r.ExecutionSeconds = &secs
	}
	switch status {
	case pkgmodel.AttemptStatusFailed:
		r.FailureReason, r.ErrorMessage = f.Reason, errorMessage
	case pkgmodel.AttemptStatusStopped:
		r.ErrorMessage = errorMessage
	}
	return r
}

// RecordReport keeps r as the report last emitted for the attempt, which a
// repeated dispatch of the attempt is answered with. d keeps no copy of the
// query list that r told, neither in the report nor in its facts: the list names
// the tenant's tables, and execution-controller has no use for it.
func (d *Deployment) RecordReport(r Report) {
	if r.NodeTelemetry != nil {
		kept := *r.NodeTelemetry
		kept.Queries = nil
		r.NodeTelemetry, d.facts.NodeTelemetry = &kept, &kept
	}
	d.lastReport = &r
}

// LastReport is the report last emitted for the attempt; nil before any.
func (d *Deployment) LastReport() *Report { return d.lastReport }

// HydrateLastReport restores the report last emitted for the attempt.
// Adapter-only: domain code records a report through RecordReport.
func (d *Deployment) HydrateLastReport(r *Report) { d.lastReport = r }
