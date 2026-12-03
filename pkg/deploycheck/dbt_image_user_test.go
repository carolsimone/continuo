package deploycheck

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// numericUser is a Dockerfile USER argument that names a user, and optionally
// its group, by number: the only form Kubernetes can check is not root.
var numericUser = regexp.MustCompile(`^[0-9]+(:[0-9]+)?$`)

// lastUser returns the argument of the last USER instruction of a Dockerfile,
// the user its image runs as, or "" when it has none.
func lastUser(dockerfile string) string {
	user := ""
	for line := range strings.SplitSeq(dockerfile, "\n") {
		if fields := strings.Fields(line); len(fields) == 2 && strings.EqualFold(fields[0], "USER") {
			user = fields[1]
		}
	}
	return user
}

// continuo's dbt base image names its user by number, and so does every image
// built on it in this repository (the e2e project images and the
// dbt-compile-and-load image), so a Job pod that runs one can require a user
// that is not root.
func TestTheDbtImagesNameTheirUserByNumber(t *testing.T) {
	files := []string{filepath.Join("dbt", "base", "Dockerfile"), filepath.Join("dbt", "Dockerfile.upload")}
	projects, err := filepath.Glob(filepath.Join(repoRoot(t), "dbt", "projects", "*", "Dockerfile*"))
	if err != nil || len(projects) == 0 {
		t.Fatalf("no Dockerfile under dbt/projects (%v)", err)
	}
	for _, p := range projects {
		rel, err := filepath.Rel(repoRoot(t), p)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, rel)
	}
	for _, f := range files {
		user := lastUser(readRepoFile(t, f))
		if !numericUser.MatchString(user) || strings.SplitN(user, ":", 2)[0] == "0" {
			t.Errorf("%s runs as USER %q; name a user other than root by number, as continuo's dbt base image does (USER 1000:1000)", f, user)
		}
	}
}

func TestLastUserReadsTheUserTheImageRunsAs(t *testing.T) {
	for dockerfile, want := range map[string]string{
		"FROM x\nUSER root\nRUN y\nUSER 1000:1000\n": "1000:1000",
		"FROM x\nUSER dbt\n":                         "dbt",
		"FROM x\nRUN useradd dbt\n":                  "",
		"FROM x\nuser 1000\n":                        "1000",
	} {
		if got := lastUser(dockerfile); got != want {
			t.Errorf("lastUser(%q) = %q, want %q", dockerfile, got, want)
		}
	}
}

// dbtBaseImageVersionConst finds the dbt base image version execution-controller
// names in the message of an image without continuo-dbt.
var dbtBaseImageVersionConst = regexp.MustCompile(`(?m)^const dbtBaseImageVersion = "(v[0-9]+\.[0-9]+\.[0-9]+)"$`)

// The dbt image contract and the chart's upgrade notes tell teams to build on
// the dbt base image version execution-controller names when a team image has
// no continuo-dbt, so a team reading any of them finds the same version.
func TestTheDbtImageContractNamesTheBaseImageVersionExecutionControllerNames(t *testing.T) {
	m := dbtBaseImageVersionConst.FindStringSubmatch(readRepoFile(t, "execution-controller", "domain", "model", "dbt_base_image.go"))
	if m == nil {
		t.Fatal("execution-controller/domain/model/dbt_base_image.go declares no dbtBaseImageVersion")
	}
	for _, doc := range [][]string{{"deploy", "dbt-image-contract.md"}, {"deploy", "continuo", "templates", "NOTES.txt"}} {
		if !strings.Contains(readRepoFile(t, doc...), "continuo-dbt-base:"+m[1]) {
			t.Errorf("%s does not name continuo-dbt-base:%s, the version execution-controller names", filepath.Join(doc...), m[1])
		}
	}
}
