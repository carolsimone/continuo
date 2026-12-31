package main

import (
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// seedLoadEngine is the one engine --seed-load knows: the seed load macro is a
// seed materialization for the trino adapter.
const seedLoadEngine = "trino"

// trinoSeedLoadMacro is continuo's seed load macro, which --seed-load=trino
// adds to a copy of the project: a seed materialization for the trino adapter
// that replaces the seed's table in one commit and never drops it (see the
// file's comment).
//
//go:embed trino_seed_load.sql
var trinoSeedLoadMacro string

const seedLoadMacroFileStem = "continuo_seed_load"

// The failure_reason values the seed load names on the termination message.
const (
	seedLoadMacroConflict       = pkgmodel.FailureReasonSeedLoadMacroConflict
	seedTableReplaceUnsupported = pkgmodel.FailureReasonSeedTableReplaceUnsupported
	seedLoadMacroUnused         = pkgmodel.FailureReasonSeedLoadMacroUnused
	seedLoadRefused             = pkgmodel.FailureReasonSeedLoadRefused
)

const (
	// seedLoadMark is the text the seed load macro adds to the adapter message
	// of every load it makes, which tells the check that the macro reached dbt.
	seedLoadMark = "(continuo seed load)"
	// seedLoadRefusal starts every error the seed load macro raises on
	// purpose, before it changes the table.
	seedLoadRefusal = "continuo seed load: "
	// replaceUnsupported is Trino's message for a CREATE OR REPLACE TABLE on a
	// connector that cannot replace a table.
	replaceUnsupported = "does not support replacing tables"
)

// trinoErrorEnd is the end of the text dbt-trino gives a failed statement's
// error, TrinoUserError(type=..., name=..., message="<message>", query_id=<id>).
var trinoErrorEnd = regexp.MustCompile(`",\s*query_id=[^)]*\)\s*$`)

// unloadable is a check before dbt that found dbt would not load the copy of
// the project as continuo changed it: dbt-trino's own load would drop the
// table, an override would keep it, and a model would run its own SQL. run
// refuses a run that changes what dbt loads for it (asRefusal), and fails any
// other run.
type unloadable struct{ message string }

func (u unloadable) Error() string { return u.message }

// checkWorkdir stops the program when workdir is inside the project directory
// source (a project directory of /), which a copy would copy into itself.
func checkWorkdir(source, workdir string) error {
	if isWithin(source, workdir) {
		return unloadable{"the workdir " + workdir + " is inside the image's working directory (" + source +
			"), so continuo cannot copy the project into it; set the image's WORKDIR to the dbt project's directory"}
	}
	return nil
}

// isWithin reports whether target, an absolute path, is base or below it; a
// base of / holds every path.
func isWithin(base, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(base), filepath.Clean(target))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// relativeTo is target relative to base, or target itself when it has none.
func relativeTo(base, target string) string {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return target
	}
	return rel
}

// projectDBTLoads is the directory in the copy of the project dbt loads:
// projectDir, the relative --project-dir the command names; else the place in
// the copy of the project declared, the image's DBT_PROJECT_DIR, names; else
// the copy itself.
func projectDBTLoads(source, projectCopy, projectDir, declared string) (string, error) {
	if projectDir != "" {
		project, ok := pathWithin(projectCopy, projectDir)
		if !ok {
			return "", fmt.Errorf("the project directory %s is outside the image's working directory", projectDir)
		}
		return project, nil
	}
	if declared == "" {
		return projectCopy, nil
	}
	resolved := declared
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(source, resolved)
	}
	resolved = filepath.Clean(resolved)
	if info, err := os.Stat(resolved); err != nil || !info.IsDir() { //nolint:gosec // G703: DBT_PROJECT_DIR is the team's own image setting, and the stat reads no file: it only tells whether a directory is there.
		return "", unloadable{"DBT_PROJECT_DIR (" + declared + ") names no directory, so dbt would have no project to load;" +
			" point it at the dbt project's directory or unset it"}
	}
	if !isWithin(source, resolved) {
		return "", unloadable{"DBT_PROJECT_DIR (" + declared + ") names a project outside the image's working directory (" +
			source + "), the only directory copied with continuo's macros, so dbt would run without them;" +
			" point DBT_PROJECT_DIR inside that directory or unset it"}
	}
	return filepath.Join(projectCopy, relativeTo(source, resolved)), nil
}

// checkedMacroPaths are project's macro paths, once each is one dbt reads as
// written and the copy holds.
func checkedMacroPaths(project, projectCopy string) ([]string, error) {
	paths, err := macroPaths(project)
	if err != nil {
		return nil, unloadable{err.Error() + ", so continuo cannot tell where the project keeps its macros"}
	}
	var templated, outside []string
	realCopy := realPath(projectCopy)
	for _, p := range paths {
		if strings.Contains(p, "{{") || strings.Contains(p, "{%") {
			templated = append(templated, p)
			continue
		}
		dir := p
		if !filepath.IsAbs(dir) {
			dir = filepath.Join(project, dir)
		}
		if !isWithin(realCopy, realPath(dir)) {
			outside = append(outside, p)
		}
	}
	if len(templated) > 0 {
		return nil, unloadable{"macro-paths names " + strings.Join(templated, ", ") + ", which dbt renders as Jinja, so" +
			" continuo cannot tell which directory dbt reads its macros from; write the project's macro-paths as plain paths"}
	}
	if len(outside) > 0 {
		return nil, unloadable{"macro-paths names " + strings.Join(outside, ", ") + ", outside the image's working" +
			" directory, the only directory continuo copies to add its macros; keep the project's macros inside it"}
	}
	return paths, nil
}

// realPath is p with every symlink resolved, as far as p exists: the part of p
// that does not exist yet is joined to the resolved part as written.
func realPath(p string) string {
	p = filepath.Clean(p)
	var rest []string
	for {
		if resolved, err := filepath.EvalSymlinks(p); err == nil {
			return filepath.Join(append([]string{resolved}, rest...)...)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return filepath.Join(append([]string{p}, rest...)...)
		}
		rest = append([]string{filepath.Base(p)}, rest...)
		p = parent
	}
}

// checkSeedLoadMacroUsed requires every seed dbt loaded to carry the seed load
// macro's mark, since a seed loaded without it ran dbt-trino's own load.
func checkSeedLoadMacroUsed(project string) error {
	results, _, err := checkedRunResults(project, seedLoadMacroUnused, "whether its seed load macro loaded the seed", "")
	if err != nil {
		return err
	}
	if unmarked := unmarkedSeedLoad(results); unmarked != "" {
		return unmarkedRefusal(unmarked)
	}
	return nil
}

// explainFailedSeedLoad names why a seed load dbt failed, when its run results
// tell: a seed that loaded without the macro's mark, a seed whose catalog
// cannot replace a table, or a load the macro refused before it changed the
// table. It returns nil otherwise, and the program keeps dbt's exit status.
func explainFailedSeedLoad(project string) error {
	results, relations, err := loadRunResults(project)
	if errors.Is(err, errNoRunResults) {
		return nil
	}
	if err != nil {
		logger.Warn("cannot read dbt's run results to explain the failed load", "error", err)
		return nil
	}
	if unmarked := unmarkedSeedLoad(results); unmarked != "" {
		return unmarkedRefusal(unmarked)
	}
	for _, r := range seedResults(results) {
		if strings.Contains(strings.ToLower(r.Message), replaceUnsupported) {
			relation := r.relation(relations)
			if relation == "" {
				relation = r.UniqueID
			}
			return refusal{seedTableReplaceUnsupported, "the catalog of " + relation + " cannot replace a table (the" +
				" connector answered: " + replaceUnsupported + "), which continuo's seed load needs to load the seed" +
				" without dropping its table, so the table was not changed; keep the seed in a catalog whose connector" +
				" replaces tables, such as Iceberg or Delta Lake"}
		}
		if strings.Contains(r.Message, seedLoadRefusal) {
			return refusal{seedLoadRefused, refusalText(r.Message)}
		}
	}
	return nil
}

// unmarkedSeedLoad is the unique_id of the first seed that loaded without the
// seed load macro's mark, or "".
func unmarkedSeedLoad(results []runResult) string {
	for _, r := range seedResults(results) {
		if r.Status == "success" && !strings.Contains(r.adapterMessage(), seedLoadMark) {
			return r.UniqueID
		}
	}
	return ""
}

func unmarkedRefusal(uniqueID string) error {
	return refusal{seedLoadMacroUnused, "dbt loaded the seed " + uniqueID + " without continuo's seed load macro, so" +
		" dbt-trino's own load ran, which drops the table and creates it again: the seed command ran dbt on another" +
		" copy of the project; make it run dbt on the project in the directory it starts in, with no --project-dir or" +
		" DBT_PROJECT_DIR that names a project outside it"}
}

// refusalText is the seed load macro's own refusal in a run result's message:
// the text after seedLoadRefusal, on its line, without the end of the error
// that carries it (dbt-trino's `", query_id=...)` after a failed statement,
// dbt's "> in macro ..." lines after a compilation error).
func refusalText(message string) string {
	text := message[strings.Index(message, seedLoadRefusal)+len(seedLoadRefusal):]
	text, _, _ = strings.Cut(text, "\n")
	return strings.TrimSpace(trinoErrorEnd.ReplaceAllString(text, ""))
}

// asRefusal is err as run reports it for opts: an unloadable check is refused
// for the reason of the step that changes what dbt loads (empty_run_refused
// for an empty run, seed_load_refused for a seed's), since no retry clears it,
// and stays a plain failure for a run with no such step.
func asRefusal(err error, opts options) error {
	var u unloadable
	switch {
	case !errors.As(err, &u) || !opts.changesWhatDbtLoads():
		return err
	case opts.emptyRun != "":
		return refusal{emptyRunRefused, u.message}
	default:
		return refusal{seedLoadRefused, u.message}
	}
}
