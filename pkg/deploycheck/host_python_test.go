package deploycheck

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	// commandBreak ends one command and starts the next in a shell line, a
	// workflow `run:` line, a Makefile recipe or a line of a Markdown code
	// block. A backtick opens and closes an inline code span in Markdown.
	commandBreak = regexp.MustCompile("\\s*(?:&&|\\|\\||\\$\\(|[;|&(){`])\\s*")
	// commandPrefix is what may stand before a command's name: a list or
	// prompt marker, `run:`, a keyword that takes a command, and variable
	// assignments.
	commandPrefix = regexp.MustCompile(`^(?:(?:[-*>]|\$|run:)\s+|(?:if|elif|while|until|then|do|else|exec|time|command|sudo|!)\s+|[A-Za-z_][A-Za-z0-9_]*=\S*\s+)*`)
	// pythonCommand is a python command with an argument: the machine's own
	// interpreter, whatever version it is.
	pythonCommand = regexp.MustCompile(`^python3?(?:\.[0-9]+)?\s+\S`)
	// uvScript is `uv run` of a file under scripts/. Its first group is what
	// stands between `uv run` and the file: the options uv reads.
	uvScript = regexp.MustCompile(`\buv run\b(.*?)\b(?:\./)?scripts/\S*\.py\b`)
	// scriptsProject is the --project option that selects the folder of
	// scripts/pyproject.toml: scripts, ./scripts or a shell variable's value
	// followed by /scripts, or a shell variable that holds the folder (a script
	// beside it names its own folder). Without it uv finds no project, or
	// another one, and runs the file with a Python the repository does not name.
	scriptsProject = regexp.MustCompile(`--project(?:=|\s+)(?:"?(?:\./|\$\{?\w+\}?/)?scripts/?"?|"?\$\{?\w+\}?/?"?)(?:\s|$)`)
	// uvInProcessSubstitution is `uv run` inside <( ): bash ignores the exit
	// status of a process substitution, so a uv that cannot start leaves its
	// reader with nothing and the script goes on.
	uvInProcessSubstitution = regexp.MustCompile(`<\([^)]*\buv run\b`)
	// pythonShebang is a first line that starts a Python script with the
	// machine's interpreter.
	pythonShebang = regexp.MustCompile(`^#!.*\bpython`)
)

// bareHostPython reports whether a line starts a command with python or
// python3. The machine's python is whatever it has installed: Xcode's Python
// 3.9 on a Mac, another on a CI runner. A command that names the interpreter
// after `uv run`, `--entrypoint`, `exec` into a container or `--` is not at the
// start of a command and is not matched. With scriptsOnly, only a command that
// names a path under scripts/ counts: Markdown shows commands of containers
// and of the programs it describes beside the host's, and a prose fragment can
// start with the word python.
func bareHostPython(line string, scriptsOnly bool) bool {
	if isCommentLine(line) {
		return false
	}
	for _, segment := range commandBreak.Split(strings.TrimSpace(line), -1) {
		segment = commandPrefix.ReplaceAllString(strings.TrimSpace(segment), "")
		if pythonCommand.MatchString(segment) && (!scriptsOnly || strings.Contains(segment, "scripts/")) {
			return true
		}
	}
	return false
}

// isCommentLine reports whether a line is a comment of a shell script, a workflow
// or a Makefile, or a heading of a Markdown file: it runs nothing.
func isCommentLine(line string) bool {
	return strings.HasPrefix(strings.TrimSpace(line), "#")
}

// unprojectedScript reports whether a line runs a file under scripts/ with
// `uv run` and without a --project option, before the file and in the same
// uv run, that selects the scripts project.
func unprojectedScript(line string) bool {
	if isCommentLine(line) {
		return false
	}
	for _, m := range uvScript.FindAllStringSubmatch(line, -1) {
		if !scriptsProject.MatchString(m[1]) {
			return true
		}
	}
	return false
}

// runsUvInProcessSubstitution reports whether a line reads the output of
// `uv run` through <( ).
func runsUvInProcessSubstitution(line string) bool {
	return !isCommentLine(line) && uvInProcessSubstitution.MatchString(line)
}

// hostRunFile reports whether a tracked file holds commands a person or a CI
// runner runs on the host: shell scripts, workflows, Makefiles and the
// Markdown that shows them. A Dockerfile, a chart template and a source file
// hold commands of a container or of the program itself.
func hostRunFile(file string) bool {
	base := path.Base(file)
	switch {
	case base == "Makefile", strings.HasSuffix(base, ".mk"), strings.HasSuffix(base, ".sh"), strings.HasSuffix(base, ".md"):
		return true
	case strings.HasPrefix(file, ".github/") && (strings.HasSuffix(base, ".yml") || strings.HasSuffix(base, ".yaml")):
		return true
	}
	return false
}

// checkHostPython returns one message per line of a tracked file under root
// that runs Python without the repository's version, as file:line: reason, in
// file and line order:
//   - a command that starts with python or python3 (in Markdown, one that
//     names a path under scripts/);
//   - `uv run` of a script under scripts/ with no --project;
//   - a script under scripts/ whose first line is a Python shebang.
func checkHostPython(root string) ([]string, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	var found []string
	for _, f := range files {
		host := hostRunFile(f)
		script := strings.HasPrefix(f, "scripts/") && strings.HasSuffix(f, ".py")
		if !host && !script {
			continue
		}
		content, ok, err := readTrackedFile(root, f)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		markdown := strings.HasSuffix(f, ".md")
		for i, line := range strings.Split(string(content), "\n") {
			text := strings.TrimSpace(line)
			switch {
			case script && i == 0 && pythonShebang.MatchString(line):
				found = append(found, fmt.Sprintf("%s:1: the shebang %q starts the script with the machine's Python; remove it and run the script with `uv run --project scripts`", f, text))
			case host && bareHostPython(line, markdown):
				found = append(found, fmt.Sprintf("%s:%d: runs the machine's Python (%s); run it with `uv run --project scripts` so scripts/pyproject.toml names its version", f, i+1, text))
			case host && runsUvInProcessSubstitution(line):
				found = append(found, fmt.Sprintf("%s:%d: a process substitution runs `uv run`, and bash ignores its exit status, so a uv that cannot start leaves the loop with no input and the script goes on (%s); capture the output first, as in rows=\"$(uv run ...)\"", f, i+1, text))
			case host && unprojectedScript(line):
				found = append(found, fmt.Sprintf("%s:%d: `uv run` of a script under scripts/ names no --project that selects the scripts project before the script, so uv does not use scripts/pyproject.toml (%s); add `--project scripts`", f, i+1, text))
			}
		}
	}
	return found, nil
}

// No tracked file runs Python with the machine's own interpreter. A script
// under scripts/ runs with `uv run --project scripts`, which takes its Python
// from scripts/pyproject.toml, so a laptop and a CI runner run the same one.
func TestNoTrackedFileRunsPythonWithTheMachinesVersion(t *testing.T) {
	found, err := checkHostPython(repoRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range found {
		t.Error(f)
	}
}

func TestBareHostPythonMatchesACommandThatStartsWithPython(t *testing.T) {
	for line, want := range map[string]bool{
		`        run: python3 scripts/e2e-shards.py plan`:                            true,
		`          matrix="$(python3 scripts/e2e-shards.py plan \`:                   true,
		`          python3 scripts/e2e-shards.py time --name x`:                      true,
		`python3 "$S" durations < /dev/null`:                                         true,
		`got="$(python3 -I -c 'import json' <<<"$x")"`:                               true,
		`helm get values x | python3 -c 'import sys'`:                                true,
		`if python3 "$S" plan; then`:                                                 true,
		`  if ! python3 "$S" plan; then`:                                             true,
		`ok && python3 "$S" plan`:                                                    true,
		`PYTHONPATH=. python3 x.py`:                                                  true,
		`python3 - values.yaml out.yaml <<'PY'`:                                      true,
		`python scripts/foo.py`:                                                      true,
		`python3.9 scripts/foo.py`:                                                   true,
		"\tpython3 scripts/foo.py":                                                   true,
		`- python3 scripts/foo.py`:                                                   true,
		`$ python3 scripts/foo.py`:                                                   true,
		"Run `python3 scripts/foo.py` first.":                                        true,
		`then python3 x.py`:                                                          true,
		`time python3 x.py`:                                                          true,
		`uv run --project scripts scripts/foo.py`:                                    false,
		`uv run --project scripts python -I -c 'import sys'`:                         false,
		`uv run --project "${HERE}" python "$@"`:                                     false,
		`kubectl -n x exec deploy/a -- python3 -c 'print(1)'`:                        false,
		`docker run --rm --entrypoint python "$image" -c 'x'`:                        false,
		`docker exec topology-controller bash -c "cd /app && uv run python main.py"`: false,
		`# python3 scripts/foo.py`:                                                   false,
		`echo "python3 is the machine's"`:                                            false,
		"the machine's `python3` can differ":                                         false,
		`the machine's python3 can differ`:                                           false,
		`python3`:                                                                    false,
		`  python3_version="$(x)"`:                                                   false,
		`expect_fail "script x" 'python3 assert-foo.py'`:                             false,
	} {
		if got := bareHostPython(line, false); got != want {
			t.Errorf("bareHostPython(%q, false) = %v, want %v", line, got, want)
		}
	}
}

func TestBareHostPythonInMarkdownMatchesOnlyAScriptUnderScripts(t *testing.T) {
	for line, want := range map[string]bool{
		"Run `python3 scripts/install-test/foo.py a` first.":                 true,
		"python3 scripts/foo.py":                                             true,
		"runs `python3 /shared/compile_extras.py --manifest x` in the image": false,
		"`python -m bench.compare <file> --out <md>` prints the":             false,
		"python project, `svc-py`, of one node per ten models":               false,
		"python node built from its validation spec), `check_binds`":         false,
		"Run `uv run --project scripts scripts/foo.py` first.":               false,
	} {
		if got := bareHostPython(line, true); got != want {
			t.Errorf("bareHostPython(%q, true) = %v, want %v", line, got, want)
		}
	}
}

func TestUnprojectedScriptMatchesUvRunOfAScriptWithoutTheScriptsProject(t *testing.T) {
	for line, want := range map[string]bool{
		`uv run scripts/foo.py`:                                                          true,
		`uv run --with x scripts/install-test/foo.py a b`:                                true,
		`  uv run -q ./scripts/foo.py`:                                                   true,
		`uv run --project . scripts/foo.py`:                                              true,
		`uv run --project example scripts/foo.py`:                                        true,
		`uv run --project scripts/other scripts/foo.py`:                                  true,
		`uv run scripts/foo.py --project scripts`:                                        true,
		`uv run scripts/foo.py --project=scripts`:                                        true,
		`uv run --project other/scripts scripts/foo.py`:                                  true,
		`uv run --project tests/e2e/scripts scripts/foo.py`:                              true,
		`uv run --project scripts scripts/a.py | uv run scripts/b.py`:                    true,
		`uv run scripts/a.py && uv run --project scripts scripts/b.py`:                   true,
		`uv run --project scripts scripts/a.py && uv run --project scripts scripts/b.py`: false,
		`uv run --project scripts scripts/foo.py`:                                        false,
		`uv run --project=scripts scripts/foo.py`:                                        false,
		`uv run --project ./scripts scripts/foo.py`:                                      false,
		`uv run --project scripts/ scripts/foo.py`:                                       false,
		`uv run --quiet --project scripts scripts/foo.py`:                                false,
		`uv run --quiet --project "${HERE}" scripts/foo.py`:                              false,
		`uv run --project "${root}/scripts" "${root}/scripts/foo.py"`:                    false,
		`uv run python main.py`:                                                          false,
		`uv run pytest tests/ -v`:                                                        false,
		`# uv run scripts/foo.py`:                                                        false,
	} {
		if got := unprojectedScript(line); got != want {
			t.Errorf("unprojectedScript(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestUvInProcessSubstitutionMatchesAUvRunWhoseFailureIsLost(t *testing.T) {
	for line, want := range map[string]bool{
		`done < <(uv run --project scripts python -c 'print(1)')`:    true,
		`done < <( uv run --project scripts scripts/foo.py )`:        true,
		`done < <(cd dir && uv run --project scripts python -c 'x')`: true,
		`done < <(env A=1 uv run --project scripts python -c 'x')`:   true,
		`rows="$(uv run --project scripts python -c 'print(1)')"`:    false,
		`uv run --project scripts scripts/foo.py | sort`:             false,
		`done < <(sort rows.txt)`:                                    false,
		`# done < <(uv run --project scripts scripts/foo.py)`:        false,
	} {
		if got := runsUvInProcessSubstitution(line); got != want {
			t.Errorf("runsUvInProcessSubstitution(%q) = %v, want %v", line, got, want)
		}
	}
}

func TestHostPythonGuardNamesEachOffendingFileAndLine(t *testing.T) {
	found, err := checkHostPython(trackedRepo(t, map[string]string{
		".github/workflows/ci.yml": "jobs:\n  a:\n    steps:\n      - run: |\n          set -e\n          python3 scripts/x.py plan\n",
		"scripts/a_test.sh":        "#!/usr/bin/env bash\nset -e\nuv run --project scripts scripts/x.py\npython3 scripts/x.py --help\n",
		"scripts/b.sh":             "uv run scripts/y.py\n",
		"scripts/c.sh":             "while read -r x; do :; done < <(uv run --project scripts scripts/y.py)\n",
		"docs/guide.md":            "# Guide\n\nRun `python3 scripts/x.py`.\n",
		"Makefile":                 "t:\n\tpython3 scripts/x.py\n",
		"scripts/x.py":             "#!/usr/bin/env python3\nprint(1)\n",
		"scripts/sub/z.py":         "#!/usr/bin/python3\nprint(1)\n",
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		".github/workflows/ci.yml:6: runs the machine's Python",
		"scripts/a_test.sh:4: runs the machine's Python",
		"scripts/b.sh:1: `uv run` of a script under scripts/ names no --project",
		"scripts/c.sh:1: a process substitution",
		"docs/guide.md:3: runs the machine's Python",
		"Makefile:2: runs the machine's Python",
		"scripts/x.py:1: the shebang",
		"scripts/sub/z.py:1: the shebang",
	} {
		hit := false
		for _, f := range found {
			hit = hit || strings.HasPrefix(f, want)
		}
		if !hit {
			t.Errorf("no finding starts with %q; findings:\n%s", want, strings.Join(found, "\n"))
		}
	}
	if len(found) != 8 {
		t.Errorf("got %d findings, want 8:\n%s", len(found), strings.Join(found, "\n"))
	}
}

func TestHostPythonGuardPassesTheRepositoryWayToRunScripts(t *testing.T) {
	found, err := checkHostPython(trackedRepo(t, map[string]string{
		".github/workflows/ci.yml":  "jobs:\n  a:\n    steps:\n      - run: uv run --project scripts scripts/x.py plan\n",
		"scripts/a_test.sh":         "py() { uv run --project \"${HERE}\" python \"$@\"; }\npy -I -c 'import sys'\nkubectl exec deploy/a -- python3 -c 'print(1)'\n",
		"docs/guide.md":             "Run `uv run --project scripts scripts/x.py`.\nThe machine's python3 can differ.\nThe image runs `python3 /shared/x.py`.\n",
		"Dockerfile":                "FROM python:3.14-slim\nRUN a && python3 x.py\n",
		"scripts/x.py":              "\"\"\"Usage: x.py\"\"\"\nprint(1)\n",
		"topology-controller/m.py":  "#!/usr/bin/env python3\nprint(1)\n",
		"deploy/templates/job.yaml": "command: [\"python\", \"-c\", \"x\"]\n",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Errorf("findings = %v, want none", found)
	}
}

// A file git tracks can be deleted from the working tree before the deletion is
// staged: both Python guards read the files that are there.
func TestPythonGuardsSkipATrackedFileDeletedFromTheWorkingTree(t *testing.T) {
	root := trackedRepo(t, map[string]string{
		"svc/pyproject.toml": fmt.Sprintf(pyprojectFor, "==3.14.*"),
		"svc/Dockerfile":     pyFrom314,
		"docs/guide.md":      "Run `python3 scripts/x.py`.\n",
		"scripts/run.sh":     "python3 scripts/x.py\n",
		"scripts/x.py":       "#!/usr/bin/env python3\n",
	})
	for _, f := range []string{"svc/pyproject.toml", "svc/Dockerfile", "docs/guide.md", "scripts/run.sh", "scripts/x.py"} {
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(f))); err != nil {
			t.Fatal(err)
		}
	}
	if found, _, err := checkPythonVersions(root); err != nil || len(found) != 0 {
		t.Errorf("checkPythonVersions = %v, %v, want no findings and no error", found, err)
	}
	if found, err := checkHostPython(root); err != nil || len(found) != 0 {
		t.Errorf("checkHostPython = %v, %v, want no findings and no error", found, err)
	}
}
