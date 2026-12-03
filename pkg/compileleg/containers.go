// Package compileleg names the containers of a release's compile Job.
// execution-controller builds the Job and reports the first container of it
// that failed as the compile leg's failed_container (compile.completed:v1);
// release-controller reads that name back to tell why the compile leg failed,
// so both components take the names from here.
package compileleg

import "strings"

// ParseContext is the connection context one parse of the parse-export leg
// runs in: prod, as a production run reads the project, or candidate, with the
// release's candidate schema as DBT_TARGET_SCHEMA.
type ParseContext string

const (
	Prod      ParseContext = "prod"
	Candidate ParseContext = "candidate"
)

const (
	// OverlayContainer fetches a fix's overlay, only in the compile Job of a
	// fix's release check.
	OverlayContainer = "overlay"
	// ExtrasScriptContainer copies the compile extras script out of
	// continuo's s3-sidecar image.
	ExtrasScriptContainer = "extras-script"
	// CompileContainer runs the project's compile command.
	CompileContainer = "compile"
	// ExtrasContainer writes the compile extras: what the manifest does not
	// carry about the project's seeds and its dbt install.
	ExtrasContainer = "compile-extras"
	// UploadContainer stores what the Job produced.
	UploadContainer = "upload"
)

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
