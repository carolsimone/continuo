package main

import (
	"regexp"
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// options are the program's arguments: the options before the first "--", and
// the command after it.
type options struct {
	workdir string
	// workdirSet is true when --workdir is given, with a value or with none.
	workdirSet   bool
	overlay      string
	deleteList   string
	fullRefresh  string
	seedLoad     string
	emptySeed    string
	emptyRun     string
	node         string
	nodeFile     string
	projectDir   string
	manifest     string
	compiledCode string
	command      []string
}

// fields maps each option the program knows to the field of o it sets.
func (o *options) fields() map[string]*string {
	return map[string]*string{
		"--workdir": &o.workdir, "--overlay": &o.overlay, "--delete-list": &o.deleteList,
		"--full-refresh": &o.fullRefresh, "--seed-load": &o.seedLoad, "--empty-seed": &o.emptySeed,
		"--empty-run": &o.emptyRun, "--node": &o.node, "--node-file": &o.nodeFile,
		"--project-dir": &o.projectDir, "--manifest": &o.manifest, "--compiled-code": &o.compiledCode,
	}
}

// changesWhatDbtLoads reports whether o ask for a step that changes the
// project dbt loads.
func (o *options) changesWhatDbtLoads() bool {
	return o.fullRefresh != "" || o.seedLoad != "" || o.emptySeed != "" || o.emptyRun != ""
}

// parseArgs reads argv, without the program's name. Each option takes a value,
// as --option=value or --option value (where a value that looksLikeAnOption is
// no value); an option given twice keeps its last value, and --workdir= with
// no value is given, empty. Anything else before the first "--" (an unknown option, an
// abbreviation of a known one, an option without its value, a bare word) and
// an empty command are a usageError, as are --delete-list without --overlay,
// --project-dir without a step that changes what dbt loads
// (changesWhatDbtLoads), a --seed-load engine other than seedLoadEngine, an
// --empty-seed engine pkg/warehouse does not support (emptySeedByMacro),
// --overlay or a step that changes what dbt loads without --workdir (each
// writes into the project, and only the copy --workdir makes may be written),
// one of --empty-run, --node and --node-file without the others, --empty-run
// with a step for a seed, and --manifest or --compiled-code without the
// other. No abbreviation is read as
// an option: an option a newer continuo adds must never be taken for a
// shortening of one this program knows.
func parseArgs(argv []string) (options, error) {
	opts, command, ok := recipe.WrappedCommand(argv)
	if !ok {
		return options{}, usageError{"no -- before the command"}
	}
	var o options
	fields := o.fields()
	for i := 0; i < len(opts); i++ {
		name, value, inline := strings.Cut(opts[i], "=")
		field, known := fields[name]
		if !known {
			return options{}, usageError{"unrecognized argument: " + opts[i]}
		}
		if !inline {
			rest := opts[i+1:]
			if len(rest) == 0 || looksLikeAnOption(rest[0]) {
				return options{}, usageError{name + " expects a value"}
			}
			value = rest[0]
			i++
		}
		*field = value
		o.workdirSet = o.workdirSet || field == &o.workdir
	}
	o.command = command
	switch {
	case len(o.command) == 0:
		return options{}, usageError{"no command after --"}
	case o.deleteList != "" && o.overlay == "":
		return options{}, usageError{"--delete-list without --overlay"}
	case o.projectDir != "" && !o.changesWhatDbtLoads():
		return options{}, usageError{"--project-dir without --full-refresh, --seed-load, --empty-seed or --empty-run"}
	case (o.emptyRun == "") != (o.node == "") || (o.emptyRun == "") != (o.nodeFile == ""):
		return options{}, usageError{"--empty-run, --node and --node-file go together"}
	case o.emptyRun != "" && (o.fullRefresh != "" || o.seedLoad != "" || o.emptySeed != ""):
		return options{}, usageError{"--empty-run runs a model or a snapshot, and --full-refresh, --seed-load and --empty-seed load a seed"}
	case o.seedLoad != "" && o.seedLoad != seedLoadEngine:
		return options{}, usageError{"--seed-load names an engine this continuo-dbt has no seed load for: " + o.seedLoad}
	case !o.workdirSet && (o.overlay != "" || o.changesWhatDbtLoads()):
		return options{}, usageError{"--overlay, --full-refresh, --seed-load, --empty-seed and --empty-run write into the project, which is never changed without --workdir"}
	case (o.manifest == "") != (o.compiledCode == ""):
		return options{}, usageError{"--manifest and --compiled-code go together"}
	}
	if _, known := emptySeedByMacro(o.emptySeed); o.emptySeed != "" && !known {
		return options{}, usageError{"--empty-seed names an engine this continuo-dbt has no empty seed load for: " + o.emptySeed}
	}
	return o, nil
}

// negativeNumber is a word that writes a negative number, in the digits of any
// script, with or without a final newline.
var negativeNumber = regexp.MustCompile(`^-\p{Nd}+\n?$|^-\p{Nd}*\.\p{Nd}+\n?$`)

// looksLikeAnOption reports whether arg, given after an option in the
// --option value form, is an option rather than its value: an option the
// program knows, alone or with "=value", or else a word that starts with "-",
// other than "-" alone, a negative number or a word with a space.
func looksLikeAnOption(arg string) bool {
	if !strings.HasPrefix(arg, "-") || arg == "-" {
		return false
	}
	name, _, _ := strings.Cut(arg, "=")
	if _, known := (&options{}).fields()[name]; known {
		return true
	}
	return !negativeNumber.MatchString(arg) && !strings.Contains(arg, " ")
}
