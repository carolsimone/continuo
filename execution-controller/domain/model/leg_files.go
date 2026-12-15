package model

// The ids the recipes of a release check's legs give their files, as the
// worker's stage steps and its file streams name them.
const (
	// CandidateInput is a validation's one input: the node's compiled SQL as
	// its project's compile Job stored it, or a Python node's validation spec,
	// which the runtime reads.
	CandidateInput = "candidate"
	// OverlayInput is the overlay of a fix's release check, which the compile
	// and the seed build lay over a copy of the project.
	OverlayInput = "overlay"
	// The outputs of a compile: the manifest dbt wrote, the archive of each
	// node's compiled code, the compile extras, the archive of each seed's
	// check file and the parse cache exported in each context.
	ManifestOutput            = "manifest"
	CompiledCodeOutput        = "compiled-code"
	CompileExtrasOutput       = "compile-extras"
	SeedChecksOutput          = "seed-checks"
	ParseCacheProdOutput      = "parse-cache-prod"
	ParseCacheCandidateOutput = "parse-cache-candidate"
)
