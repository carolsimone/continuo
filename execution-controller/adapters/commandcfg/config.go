// Package commandcfg resolves the container argv for every dbt operation the
// execution-controller dispatches, from an optional deploy-time dbt-commands.yaml. A
// missing file yields the built-in plain-dbt commands. A field this build
// doesn't recognize is logged as a warning and ignored (so a config that has
// grown a new key a rolling-deploy binary doesn't know about yet, or vice
// versa, doesn't crash-loop); any other invalid file — malformed YAML, an
// unrecognised placeholder, an incomplete command block, and so on — is a
// startup error.
package commandcfg

import "regexp"

// compileSpec is a compile override: the team's compile argv plus the
// absolute path where the project's dbt writes manifest.json in its own target
// directory. The compile Job gives dbt a target path of its own
// (DBT_TARGET_PATH), so it reads neither; the manifest path's directory names
// the project's target directory, where a run pod finds the parse cache when
// PartialParsePath is empty.
type compileSpec struct {
	Command      []string `yaml:"command"`
	ManifestPath string   `yaml:"manifest_path"`
	// PartialParsePath is the absolute path where the team's dbt writes
	// partial_parse.msgpack. Empty defaults to
	// dirname(ManifestPath)/partial_parse.msgpack. When set, it must live in
	// the same directory as ManifestPath: execution-controller mounts the parse-cache
	// volume at dirname(PartialParsePath) in every run/seed/build pod for this
	// team's image, and a directory that differs from the --target-path
	// dbt writes both artifacts into would shadow the team's actual project
	// files instead of just the disposable target dir.
	PartialParsePath string `yaml:"partial_parse_path"`
}

// opSet is one command set covering the operations continuo can dispatch.
// Nil slices mean "not overridden at this level".
type opSet struct {
	Run       []string     `yaml:"run"`
	Seed      []string     `yaml:"seed"`
	Snapshot  []string     `yaml:"snapshot"`
	SeedBuild []string     `yaml:"seed_build"`
	Test      []string     `yaml:"test"`
	Build     []string     `yaml:"build"`
	Compile   *compileSpec `yaml:"compile"`
	Parse     []string     `yaml:"parse"`
	// FullRefresh rebuilds one dbt model from scratch. Optional in every block:
	// a block without it cannot full-refresh models, and every other operation
	// is unaffected.
	FullRefresh []string `yaml:"full_refresh"`
	// SeedFullRefresh rebuilds one dbt seed from scratch. Optional in every
	// block, same as FullRefresh: it backs an operator's full refresh of a dbt
	// seed and the automatic full refresh of a seed whose columns change, never
	// the plain Seed load.
	SeedFullRefresh []string `yaml:"seed_full_refresh"`
}

// fileConfig is the root dbt-commands.yaml document.
type fileConfig struct {
	Default  *opSet            `yaml:"default"`
	Projects map[string]*opSet `yaml:"projects"`
}

// placeholderRe matches {{ name }} tokens inside argv elements, tolerating
// inner whitespace ({{node}} and {{ node }} are equivalent).
var placeholderRe = regexp.MustCompile(`\{\{\s*([a-zA-Z_]+)\s*\}\}`)

// missingKeys returns the required command keys this opSet does not define.
// An empty result means the opSet is complete. Every configured block (the
// default and each project override) must be complete so no dispatched job can
// fall through to a command the team's image cannot run. full_refresh and
// seed_full_refresh are both optional and never reported.
func (o *opSet) missingKeys() []string {
	var missing []string
	if o.Run == nil {
		missing = append(missing, "run")
	}
	if o.Seed == nil {
		missing = append(missing, "seed")
	}
	if o.Snapshot == nil {
		missing = append(missing, "snapshot")
	}
	if o.Test == nil {
		missing = append(missing, "test")
	}
	if o.Build == nil {
		missing = append(missing, "build")
	}
	if o.SeedBuild == nil {
		missing = append(missing, "seed_build")
	}
	if o.Compile == nil {
		missing = append(missing, "compile")
	}
	if o.Parse == nil {
		missing = append(missing, "parse")
	}
	return missing
}
