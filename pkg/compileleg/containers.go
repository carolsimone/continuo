// Package compileleg names the containers of a release's compile Job.
// execution-controller writes the Job's recipe, which the worker follows, and
// reports the first container of it that failed as the compile leg's
// failed_container (compile.completed:v1); release-controller reads that name
// back to tell why the compile leg failed, so both components take the names
// from here.
package compileleg

import (
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// ParseContext is the connection context one parse of the parse-export leg
// runs in: prod, as a production run reads the project, or candidate, with the
// release's candidate schema as DBT_TARGET_SCHEMA.
type ParseContext string

const (
	Prod      ParseContext = "prod"
	Candidate ParseContext = "candidate"
)

const (
	// OverlayContainer lays a fix's overlay, which the worker staged in, out
	// beside the project, only in the compile Job of a fix's release check.
	OverlayContainer = "overlay"
	// ExtrasScriptContainer copies the compile extras script out of
	// continuo's s3-sidecar image.
	ExtrasScriptContainer = "extras-script"
	// CompileContainer runs the project's compile command through
	// continuo-dbt, which then writes each node's compiled code into the
	// archive the worker stages out with the Job's other outputs.
	CompileContainer = "compile"
	// ExtrasContainer writes the compile extras: what the manifest does not
	// carry about the project's seeds and its dbt install.
	ExtrasContainer = "compile-extras"
	// ContinuoDbtSetupContainer copies continuo's continuo-dbt program into the
	// pod, first, for the compile container and, in a fix's release check,
	// every team-image container, which run their commands through it.
	ContinuoDbtSetupContainer = "continuo-dbt-setup"
	// StageInContainer and StageOutContainer are the worker's own steps of the
	// pod: the first stages a fix's overlay in, the second stages every output
	// out.
	StageInContainer  = recipe.StageInContainer
	StageOutContainer = recipe.StageOutContainer
	// UploadContainer is the main container of a compile Job an
	// execution-controller of an earlier version created itself, which the
	// worker adopts after the upgrade: it uploads the Job's outputs itself.
	UploadContainer = "upload"
)

// IsFileStep reports whether name is a step that moves the compile Job's
// files, continuo's own: the worker's stage-in or stage-out, the copy of
// continuo-dbt into the pod, or the upload container. Its failure says nothing
// about the project.
func IsFileStep(name string) bool {
	switch name {
	case StageInContainer, StageOutContainer, ContinuoDbtSetupContainer, UploadContainer:
		return true
	}
	return false
}

// parsePrefix starts the name of every container of the parse-export leg.
const parsePrefix = "parse-"

// ParseContainer is the container that exports the project's parse cache in
// ctx: the first run of the project's parse command.
func ParseContainer(ctx ParseContext) string { return parsePrefix + string(ctx) }

// RehearsalContainer is the container that runs the parse command again in
// ctx, as a run pod would with the exported cache.
func RehearsalContainer(ctx ParseContext) string { return ParseContainer(ctx) + "-rehearsal" }

// CheckContainer is the container that reads the rehearsal's log and the
// exported cache in ctx and fails when a run pod could not use the cache.
func CheckContainer(ctx ParseContext) string { return ParseContainer(ctx) + "-check" }

// IsParseContainer reports whether name is a container of the parse-export
// leg, in either context.
func IsParseContainer(name string) bool { return strings.HasPrefix(name, parsePrefix) }
