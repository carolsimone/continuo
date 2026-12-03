package main

import "strings"

// options are the program's arguments: the options before the first "--", and
// the command after it.
type options struct {
	workdir     string
	overlay     string
	deleteList  string
	fullRefresh string
	projectDir  string
	command     []string
}

// parseArgs reads argv, without the program's name. Each option takes a value,
// as --option=value or --option value; an option given twice keeps its last
// value. Anything else before the first "--" (an unknown option, an
// abbreviation of a known one, an option without its value, a bare word) and
// an empty command are a usageError, as are --delete-list without --overlay,
// --project-dir without --full-refresh and no --workdir. No abbreviation is
// read as an option: an option a newer continuo adds must never be taken for
// a shortening of one this program knows.
func parseArgs(argv []string) (options, error) {
	split := -1
	for i, a := range argv {
		if a == "--" {
			split = i
			break
		}
	}
	if split < 0 {
		return options{}, usageError{"no -- before the command"}
	}
	var o options
	fields := map[string]*string{
		"--workdir": &o.workdir, "--overlay": &o.overlay, "--delete-list": &o.deleteList,
		"--full-refresh": &o.fullRefresh, "--project-dir": &o.projectDir,
	}
	opts := argv[:split]
	for i := 0; i < len(opts); i++ {
		name, value, inline := strings.Cut(opts[i], "=")
		field, known := fields[name]
		if !known {
			return options{}, usageError{"unrecognized argument: " + opts[i]}
		}
		if !inline {
			if i+1 >= len(opts) {
				return options{}, usageError{name + " expects a value"}
			}
			i++
			value = opts[i]
		}
		*field = value
	}
	o.command = argv[split+1:]
	switch {
	case o.workdir == "":
		return options{}, usageError{"--workdir is required"}
	case len(o.command) == 0:
		return options{}, usageError{"no command after --"}
	case o.deleteList != "" && o.overlay == "":
		return options{}, usageError{"--delete-list without --overlay"}
	case o.projectDir != "" && o.fullRefresh == "":
		return options{}, usageError{"--project-dir without --full-refresh"}
	}
	return o, nil
}
