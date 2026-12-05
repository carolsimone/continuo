package deploycheck

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// labelerRules is the part of .github/labeler.yml the docs check reads: each
// label's changed-files rules.
type labelerRules map[string][]struct {
	ChangedFiles []map[string][]string `yaml:"changed-files"`
}

// jobNeeds is a job's needs, written as one job name or a list of them.
type jobNeeds []string

func (n *jobNeeds) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		*n = jobNeeds{node.Value}
		return nil
	}
	return node.Decode((*[]string)(n))
}

// ciWorkflow is the part of a workflow the docs check reads: each job's needs
// and steps.
type ciWorkflow struct {
	Jobs map[string]struct {
		Needs jobNeeds `yaml:"needs"`
		Steps []struct {
			Uses string            `yaml:"uses"`
			With map[string]string `yaml:"with"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// docsLabelGlobs returns the globs of the area/docs label, a brace list split
// into its items: the files a pull request may change and still be docs-only.
func docsLabelGlobs(t *testing.T) []string {
	t.Helper()
	var rules labelerRules
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "labeler.yml")), &rules); err != nil {
		t.Fatalf("parse .github/labeler.yml: %v", err)
	}
	docs := rules["area/docs"]
	if len(docs) != 1 || len(docs[0].ChangedFiles) != 1 {
		t.Fatalf("area/docs in .github/labeler.yml has %d rules, want one changed-files rule", len(docs))
	}
	globs, ok := docs[0].ChangedFiles[0]["all-globs-to-all-files"]
	if !ok || len(globs) != 1 {
		t.Fatalf("area/docs in .github/labeler.yml is not one all-globs-to-all-files glob: %v", docs[0].ChangedFiles[0])
	}
	glob := globs[0]
	if !strings.HasPrefix(glob, "{") || !strings.HasSuffix(glob, "}") || strings.ContainsAny(glob[1:len(glob)-1], "{}") {
		t.Fatalf("area/docs glob %q is not one brace list with no nested braces", glob)
	}
	return strings.Split(glob[1:len(glob)-1], ",")
}

// ci-sharded's changes job marks a pull request docs-only when every file it
// changes is one the area/docs label counts as documentation. Its filter names
// those files as separate negated patterns rather than the label's brace list:
// dorny/paths-filter's picomatch does not let `**/` inside braces match no
// folder, so `{**/README.md}` would miss the root README.md, which the
// labeler's minimatch matches.
func TestDocsOnlyFilterMatchesTheDocsLabel(t *testing.T) {
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "ci-sharded.yml")), &wf); err != nil {
		t.Fatalf("parse ci-sharded.yml: %v", err)
	}
	changes, ok := wf.Jobs["changes"]
	if !ok {
		t.Fatal("ci-sharded.yml has no changes job")
	}
	var with map[string]string
	for _, step := range changes.Steps {
		if strings.HasPrefix(step.Uses, "dorny/paths-filter@") {
			with = step.With
		}
	}
	if with == nil {
		t.Fatal("ci-sharded.yml's changes job has no dorny/paths-filter step")
	}
	if got := with["predicate-quantifier"]; got != "every" {
		t.Errorf("the changes filter's predicate-quantifier is %q, want every: a file is code only when it matches ** and none of the docs patterns", got)
	}
	var filters map[string][]string
	if err := yaml.Unmarshal([]byte(with["filters"]), &filters); err != nil {
		t.Fatalf("parse the changes filter: %v", err)
	}
	want := []string{"**"}
	for _, g := range docsLabelGlobs(t) {
		want = append(want, "!"+g)
	}
	if got := filters["code"]; !slices.Equal(got, want) {
		t.Errorf("the changes filter's code patterns are %q, want %q, from area/docs in .github/labeler.yml", got, want)
	}
}

// The final ci-sharded job is the one required check, so it needs every other
// job: a job it does not need could fail and the pull request still merge.
func TestCIShardedFinalJobNeedsEveryJob(t *testing.T) {
	var wf ciWorkflow
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ".github", "workflows", "ci-sharded.yml")), &wf); err != nil {
		t.Fatalf("parse ci-sharded.yml: %v", err)
	}
	final, ok := wf.Jobs["ci-sharded"]
	if !ok {
		t.Fatal("ci-sharded.yml has no ci-sharded job")
	}
	for name := range wf.Jobs {
		if name != "ci-sharded" && !slices.Contains(final.Needs, name) {
			t.Errorf("the ci-sharded job does not need %s", name)
		}
	}
}
