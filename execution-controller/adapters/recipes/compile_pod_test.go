package recipes

import (
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compileParams is the compile Job of release rel-1 of the core project,
// without the parse-export leg and without a source overlay.
func compileParams() legParams {
	return legParams{
		JobName: "compile-core-rel-1", ReleaseID: "rel-1", NodeID: "core",
		ProjectName: "core", ImageTag: "abc123",
		ManifestS3URI: "s3://continuo/core/rel-1/manifest.json",
	}
}

// withParseLeg adds the parse-export leg to p.
func withParseLeg(p legParams) legParams {
	p.CandidateSchema = "_candidate_rel_1"
	p.ParseProdS3URI = "s3://continuo/core/parse-cache/abc123/partial_parse.msgpack"
	p.ParseCandidateS3URI = "s3://continuo/core/rel-1/partial_parse.candidate.msgpack"
	return p
}

// withOverlay makes p the compile Job of a fix's release check.
func withOverlay(p legParams) legParams {
	p.SourceOverlayURI = "s3://continuo/core/rel-1/source-overlay.tar.gz"
	return p
}

// compileRecipeOf is the recipe of the compile pod of p for the default
// compile and parse commands.
func compileRecipeOf(t *testing.T, p legParams) recipe.Recipe {
	t.Helper()
	r, err := compileRecipe(p, []string{"dbt", "compile", "--profiles-dir", "/project"}, []string{"dbt", "parse"})
	require.NoError(t, err)
	return r
}

// The compile container runs the project's compile command as its one plain
// command, with the warehouse login, and dbt writes the manifest straight into
// the compile-target scratch folder and its log into dbt-target, the only
// volumes the container mounts.
func TestCompilePod_TheCompileContainerRunsTheCompileCommandAsItIs(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := testBuilder()
	p := compileParams()
	spec := legRecipeOf(t, c, compileLeg, p)

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras"}, containerNames(initsOf(spec)))
	assert.Equal(t, "outputs", spec.Main().Name)
	assert.Equal(t, []string{"shared", "dbt-target", "compile-target"}, scratchNames(spec))

	compile := containerNamed(t, spec, "compile")
	assert.Equal(t, "carolsimone/core:abc123", compile.Image)
	assert.Equal(t, []string{"dbt", "compile", "--profiles-dir", "/project"}, compile.Command)
	assert.Equal(t, []recipe.EnvVar{
		{Name: "DBT_TARGET_PATH", Value: "/compile-target"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-target/compile-log"},
	}, compile.Env, "dbt writes its target and its log only into scratch folders")
	assert.Equal(t, wantLogin(), compile.Roles)
	assert.Equal(t, []string{"compile-target /compile-target", "dbt-target /dbt-target"}, mountsOf(compile),
		"without an overlay the compile container reads nothing another container wrote")
}

// The compile extras run in a team-image container of their own, after the
// compile, as one plain command and without the warehouse login: the script
// the extras-script container copied reads the manifest dbt wrote and the
// project in the image's working directory.
func TestCompilePod_TheCompileExtrasRunWithoutTheWarehouseLogin(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compileRecipeOf(t, compileParams())

	script := containerNamed(t, spec, "extras-script")
	assert.Equal(t, []string{"cp", "/compile_extras.py", "/shared/compile_extras.py"}, script.Command)
	assert.Equal(t, []string{"shared /shared"}, mountsOf(script))

	extras := containerNamed(t, spec, "compile-extras")
	assert.Equal(t, "carolsimone/core:abc123", extras.Image)
	assert.Equal(t, []string{"python3", "/shared/compile_extras.py",
		"--manifest", "/compile-target/manifest.json", "--project-dir", ".",
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json",
		"--seed-checks-out", "/shared/seed-checks.tar"}, extras.Command)
	assert.Empty(t, extras.Roles, "the compile extras read files only and get no warehouse login")
	assert.Empty(t, extras.Env)
	assert.Equal(t, []string{"shared /shared", "compile-target /compile-target ro"}, mountsOf(extras))
	assert.Equal(t, recipe.ProfileBase, extras.Profile)
}

// The extras read the project dbt compiled: the compile command's own
// --project-dir (the last one, in either form, as dbt reads it), which a
// relative path keeps relative to the working directory both containers start
// in, or the working directory itself.
func TestCompilePod_TheExtrasReadTheProjectTheCompileCommandNames(t *testing.T) {
	for _, tc := range []struct {
		argv []string
		want string
	}{
		{[]string{"dbt", "compile"}, "."},
		{[]string{"dbt", "compile", "--project-dir", "/srv/dbt"}, "/srv/dbt"},
		{[]string{"dbt", "compile", "--project-dir=/srv/dbt"}, "/srv/dbt"},
		{[]string{"dbt", "compile", "--project-dir", "/first", "--project-dir=/srv/dbt"}, "/srv/dbt"},
		{[]string{"dbt", "compile", "--project-dir", "sub dir/dbt"}, "sub dir/dbt"},
	} {
		spec, err := compileRecipe(compileParams(), tc.argv, []string{"dbt", "parse"})
		require.NoError(t, err)
		extras := containerNamed(t, spec, "compile-extras")
		i := slices.Index(extras.Command, "--project-dir")
		require.GreaterOrEqual(t, i, 0, "%v", tc.argv)
		assert.Equal(t, tc.want, extras.Command[i+1], "%v", tc.argv)
	}
}

// The outputs container, with no storage keys, reads the manifest from the
// compile's scratch folder and writes each node's compiled code into one
// archive in the shared folder; the plan names the manifest, the archive and
// the compile extras as the outputs the worker stages out, and no parse cache
// without a candidate schema.
func TestCompilePod_TheOutputsContainerWritesTheCompiledCodeArchive(t *testing.T) {
	plan, err := compilePod(compileParams(), []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)
	outputs := containerNamed(t, plan.pod.recipe(), "outputs")
	assert.Equal(t, []string{"python", "/compiled_code.py"}, outputs.Command)
	assert.Equal(t, []recipe.EnvVar{
		{Name: "COMPILE_MANIFEST_PATH", Value: "/compile-target/manifest.json"},
		{Name: "COMPILED_CODE_ARCHIVE", Value: "/shared/compiled-code.tar"},
	}, outputs.Env)
	assert.Equal(t, []string{"shared /shared", "compile-target /compile-target ro"}, mountsOf(outputs))
	assert.Empty(t, outputs.Roles, "the outputs container names no role")
	ids := []string{}
	for _, f := range plan.outputs {
		ids = append(ids, f.ID+" "+f.Scratch+"/"+f.Name)
	}
	assert.Equal(t, []string{"manifest compile-target/manifest.json", "compiled-code shared/compiled-code.tar",
		"compile-extras shared/compile-extras.json", "seed-checks shared/seed-checks.tar"}, ids)
	assert.Empty(t, plan.inputs)
}

func TestCompilePod_RespectsS3SidecarImageEnv(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("S3_SIDECAR_IMAGE", "ghcr.io/acme/s3-sidecar:v2")
	c := testBuilder()
	p := withParseLeg(compileParams())
	spec := legRecipeOf(t, c, compileLeg, p)
	// env override used verbatim, NOT DOCKERHUB_USERNAME-prefixed
	for _, name := range []string{"extras-script", "parse-prod-check", "parse-candidate-check", "outputs"} {
		assert.Equal(t, "ghcr.io/acme/s3-sidecar:v2", containerNamed(t, spec, name).Image, name)
	}
}

func TestCompilePod_EmptyImageTagErrors(t *testing.T) {
	c := testBuilder()
	p := legParams{JobName: "x", ProjectName: "core", NodeID: "core",
		ManifestS3URI: "s3://b/core/rel-1/manifest.json"}
	require.Error(t, legErr(c, compileLeg, p))
}

// With a candidate schema the pod exports and rehearses the project's parse
// cache in each context, prod and candidate: the parse command runs as it is
// twice, both times writing into the context's scratch folder, the second time
// with dbt's debug log in a file, and a check container of continuo's own
// image reads that log and the cache before the worker stages the cache out.
func TestCompilePod_ExportsRehearsesAndChecksTheParseCacheInEachContext(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compileRecipeOf(t, withParseLeg(compileParams()))

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(initsOf(spec)))
	assert.Equal(t, []string{"shared", "dbt-target", "compile-target", "parse-prod-target", "parse-candidate-target"}, scratchNames(spec))

	schema := []recipe.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"}}
	for _, ctx := range []struct {
		name   string
		schema []recipe.EnvVar
	}{{"prod", nil}, {"candidate", schema}} {
		target := []recipe.EnvVar{{Name: "DBT_TARGET_PATH", Value: "/parse-" + ctx.name + "-target"}}
		mounts := []string{"parse-" + ctx.name + "-target /parse-" + ctx.name + "-target", "dbt-target /dbt-target"}
		export := containerNamed(t, spec, "parse-"+ctx.name)
		assert.Equal(t, "carolsimone/core:abc123", export.Image)
		assert.Equal(t, []string{"dbt", "parse"}, export.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []recipe.EnvVar{
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-log"},
		}), export.Env, ctx.name)
		assert.Equal(t, wantLogin(), export.Roles, ctx.name)
		assert.Equal(t, mounts, mountsOf(export), ctx.name)

		rehearsal := containerNamed(t, spec, "parse-"+ctx.name+"-rehearsal")
		assert.Equal(t, "carolsimone/core:abc123", rehearsal.Image)
		assert.Equal(t, []string{"dbt", "parse"}, rehearsal.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []recipe.EnvVar{
			{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
			{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"},
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log"},
		}), rehearsal.Env, "%s: the whole debug log stays in one dbt.log, which dbt would otherwise roll over at 10 MB, in a folder no other container writes", ctx.name)
		assert.Equal(t, wantLogin(), rehearsal.Roles, ctx.name)
		assert.Equal(t, mounts, mountsOf(rehearsal), ctx.name)

		check := containerNamed(t, spec, "parse-"+ctx.name+"-check")
		assert.Equal(t, "carolsimone/s3-sidecar:latest", check.Image)
		assert.Equal(t, []string{"python", "/parse_rehearsal_check.py"}, check.Command)
		assert.Equal(t, []recipe.EnvVar{
			{Name: "PARSE_CONTEXT", Value: ctx.name},
			{Name: "PARSE_CACHE_PATH", Value: "/parse-" + ctx.name + "-target/partial_parse.msgpack"},
			{Name: "PARSE_REHEARSAL_LOG", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log/dbt.log"},
		}, check.Env, ctx.name)
		assert.Empty(t, check.Roles, ctx.name)
		assert.Equal(t, []string{"parse-" + ctx.name + "-target /parse-" + ctx.name + "-target ro", "dbt-target /dbt-target ro"},
			mountsOf(check), ctx.name)
		assert.Equal(t, recipe.ProfileNonroot, check.Profile, ctx.name)
	}

	plan, err := compilePod(withParseLeg(compileParams()), []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)
	for id, want := range map[string]string{
		"parse-cache-prod":      "parse-prod-target/partial_parse.msgpack s3://continuo/core/parse-cache/abc123/partial_parse.msgpack",
		"parse-cache-candidate": "parse-candidate-target/partial_parse.msgpack s3://continuo/core/rel-1/partial_parse.candidate.msgpack",
	} {
		i := slices.IndexFunc(plan.outputs, func(f recipe.File) bool { return f.ID == id })
		require.GreaterOrEqual(t, i, 0, id)
		assert.Equal(t, want, plan.outputs[i].Scratch+"/"+plan.outputs[i].Name+" "+plan.files[id].Location, id)
	}
}

// A fix's release check copies continuo-dbt from continuo's image and lays
// out the overlay the worker staged first, and every team-image container
// runs its command through continuo-dbt, which copies the project
// into the container's own workdir, lays the overlay over the copy, removes
// the paths the fix removes and runs the command there: dbt writes into the
// same scratch folders as without an overlay.
func TestCompilePod_UnderAnOverlayEveryTeamContainerRunsContinuoDbt(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compileRecipeOf(t, withOverlay(withParseLeg(compileParams())))

	team := []string{"compile", "compile-extras", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"}
	assert.Equal(t, []string{"continuo-dbt-setup", "overlay", "extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(initsOf(spec)))
	wantVolumes := []string{"shared", "dbt-target", "compile-target", "workdir-compile", "workdir-compile-extras",
		"parse-prod-target", "workdir-parse-prod", "workdir-parse-prod-rehearsal",
		"parse-candidate-target", "workdir-parse-candidate", "workdir-parse-candidate-rehearsal", "continuo-bin"}
	assert.Equal(t, wantVolumes, scratchNames(spec), "each team container stages the project in a workdir of its own")

	overlay := containerNamed(t, spec, "overlay")
	assert.Equal(t, "carolsimone/s3-sidecar:latest", overlay.Image)
	assert.Equal(t, []string{"python", "/overlay_unpacker.py"}, overlay.Command)
	assert.Equal(t, "/shared/overlay.tar.gz", envOf(overlay, "OVERLAY_ARCHIVE"))
	assert.Equal(t, "/shared/overlay", envOf(overlay, "OVERLAY_DEST"))
	assert.Equal(t, "/shared/overlay-delete-paths", envOf(overlay, "OVERLAY_DELETE_LIST"))
	assert.Equal(t, []string{"shared /shared"}, mountsOf(overlay))

	stage := []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay", "--delete-list=/shared/overlay-delete-paths", "--"}
	assert.Equal(t, slices.Concat(stage, []string{"dbt", "compile", "--profiles-dir", "/project"}),
		containerNamed(t, spec, "compile").Command)
	assert.Equal(t, slices.Concat(stage, []string{"python3", "/shared/compile_extras.py",
		"--manifest", "/compile-target/manifest.json", "--project-dir", ".",
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json",
		"--seed-checks-out", "/shared/seed-checks.tar"}),
		containerNamed(t, spec, "compile-extras").Command,
		"the extras read the seeds of the copy, with the overlay laid over it")
	for _, name := range []string{"parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		assert.Equal(t, slices.Concat(stage, []string{"dbt", "parse"}), containerNamed(t, spec, name).Command, name)
	}

	for _, name := range team {
		c := containerNamed(t, spec, name)
		target := map[string]string{"compile": "compile-target /compile-target",
			"parse-prod": "parse-prod-target /parse-prod-target", "parse-prod-rehearsal": "parse-prod-target /parse-prod-target",
			"parse-candidate":           "parse-candidate-target /parse-candidate-target",
			"parse-candidate-rehearsal": "parse-candidate-target /parse-candidate-target"}[name]
		want := []string{target, "dbt-target /dbt-target", "shared /shared ro", "workdir-" + name + " /work", "continuo-bin /continuo-bin ro"}
		if name == "compile-extras" {
			want = []string{"shared /shared", "compile-target /compile-target ro", "workdir-" + name + " /work", "continuo-bin /continuo-bin ro"}
		}
		assert.Equal(t, want, mountsOf(c), name)
	}
}

func TestBesideManifest_RefusesAURIThatNamesNoManifest(t *testing.T) {
	_, err := besideManifest("s3://continuo/core/rel-1/contract.yaml", "compile-extras.json")
	require.ErrorIs(t, err, events.ErrPermanent)
}

func TestBesideManifest_ReplacesTheLastSegment(t *testing.T) {
	got, err := besideManifest("s3://continuo/core/rel-1/manifest.json", "compile-extras.json")
	require.NoError(t, err)
	assert.Equal(t, "s3://continuo/core/rel-1/compile-extras.json", got)
}

// A manifest URI that does not end in /manifest.json gives the compiled code no
// place beside it, so no recipe is written.
func TestCompilePod_RefusesAManifestURIThatNamesNoManifest(t *testing.T) {
	p := compileParams()
	p.ManifestS3URI = "s3://continuo/core/rel-1/contract.yaml"
	_, err := compilePod(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.ErrorIs(t, err, events.ErrPermanent)
}

// The seed check files are kept in the bucket of the release's manifest, so a
// manifest URI that names no bucket gives them no place, and no recipe is
// written.
func TestCompilePod_RefusesAManifestURIThatNamesNoBucket(t *testing.T) {
	for _, uri := range []string{"core/rel-1/manifest.json", "s3:///core/rel-1/manifest.json"} {
		p := compileParams()
		p.ManifestS3URI = uri
		_, err := compilePod(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
		require.ErrorIs(t, err, events.ErrPermanent, uri)
		assert.Contains(t, err.Error(), "names no bucket", uri)
	}
}

// release-controller tells why a compile leg failed from the name of the first
// container that failed: every container of the parse-export leg must read as
// one (compileleg.IsParseContainer), and no other container may.
func TestCompilePod_NamesItsContainersAsReleaseControllerReadsThem(t *testing.T) {
	spec := compileRecipeOf(t, withOverlay(withParseLeg(compileParams())))
	parseExport := []string{"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}
	for _, c := range spec.Containers {
		assert.Equal(t, slices.Contains(parseExport, c.Name), compileleg.IsParseContainer(c.Name), c.Name)
	}
	assert.Equal(t, compileleg.OutputsContainer, spec.Main().Name)
}
