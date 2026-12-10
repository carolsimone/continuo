package k8s

import (
	"slices"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// compileParams is the compile Job of release rel-1 of the core project,
// without the parse-export leg and without a source overlay.
func compileParams() ValidationJobParams {
	return ValidationJobParams{
		JobName: "compile-core-rel-1", ReleaseID: "rel-1", NodeID: "core",
		ProjectName: "core", ImageTag: "abc123",
		ManifestS3URI: "s3://continuo/core/rel-1/manifest.json", Namespace: "default",
	}
}

// withParseLeg adds the parse-export leg to p.
func withParseLeg(p ValidationJobParams) ValidationJobParams {
	p.CandidateSchema = "_candidate_rel_1"
	p.ParseProdS3URI = "s3://continuo/core/parse-cache/abc123/partial_parse.msgpack"
	p.ParseCandidateS3URI = "s3://continuo/core/rel-1/partial_parse.candidate.msgpack"
	return p
}

// withOverlay makes p the compile Job of a fix's release check.
func withOverlay(p ValidationJobParams) ValidationJobParams {
	p.SourceOverlayURI = "s3://continuo/core/rel-1/source-overlay.tar.gz"
	return p
}

// compilePod builds the compile pod of p for the default compile and parse
// commands.
func compilePod(t *testing.T, p ValidationJobParams) corev1.PodSpec {
	t.Helper()
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	spec, err := compilePodOf(p, []string{"dbt", "compile", "--profiles-dir", "/project"}, []string{"dbt", "parse"})
	require.NoError(t, err)
	return spec
}

func containerNames(cs []corev1.Container) []string {
	names := make([]string, len(cs))
	for i, c := range cs {
		names[i] = c.Name
	}
	return names
}

func volumeNames(spec corev1.PodSpec) []string {
	names := []string{}
	for _, v := range spec.Volumes {
		if !isTmpVolume(v.Name) {
			names = append(names, v.Name)
		}
	}
	return names
}

// isTmpVolume reports whether volume is the /tmp of one container (withTmps).
// The layout tests leave these out of the volumes and mounts they list, since
// TestEveryReadOnlyContainerHasATmpOfItsOwn holds every container to its own.
func isTmpVolume(volume string) bool { return strings.HasPrefix(volume, "tmp-") }

// mountsOf lists c's mounts as "<volume> <path>", with " ro" for a read-only
// one, leaving out its /tmp.
func mountsOf(c corev1.Container) []string {
	out := []string{}
	for _, m := range c.VolumeMounts {
		if isTmpVolume(m.Name) {
			continue
		}
		mount := m.Name + " " + m.MountPath
		if m.ReadOnly {
			mount += " ro"
		}
		out = append(out, mount)
	}
	return out
}

func containerNamed(t *testing.T, spec corev1.PodSpec, name string) corev1.Container {
	t.Helper()
	for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no container %s in %v", name, containerNames(slices.Concat(spec.InitContainers, spec.Containers)))
	return corev1.Container{}
}

// envOf returns the value of the named env var on one container ("" when absent).
func envOf(c corev1.Container, name string) string {
	for _, e := range c.Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// The compile container runs the project's compile command as its one plain
// command, with the warehouse login, and dbt writes the manifest straight into
// the compile-target scratch folder and its log into dbt-target, the only
// volumes the container mounts.
func TestBuildCompilePodSpec_TheCompileContainerRunsTheCompileCommandAsItIs(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	c := newValidationTestClient()
	p := compileParams()
	spec := legJobOf(t, c, compileLeg, p).Spec.Template.Spec

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras"}, containerNames(spec.InitContainers))
	assert.Equal(t, []string{"outputs"}, containerNames(spec.Containers))
	assert.Equal(t, []string{"shared", "dbt-target", "compile-target"}, volumeNames(spec))

	compile := containerNamed(t, spec, "compile")
	assert.Equal(t, "carolsimone/core:abc123", compile.Image)
	assert.Equal(t, []string{"dbt", "compile", "--profiles-dir", "/project"}, compile.Command)
	assert.Empty(t, compile.Args)
	assert.Equal(t, []corev1.EnvVar{
		{Name: "DBT_TARGET_PATH", Value: "/compile-target"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-target/compile-log"},
	}, compile.Env, "dbt writes its target and its log only into scratch folders")
	assert.Equal(t, wantWarehouseEnvFrom(), compile.EnvFrom)
	assert.Equal(t, []string{"compile-target /compile-target", "dbt-target /dbt-target"}, mountsOf(compile),
		"without an overlay the compile container reads nothing another container wrote")
}

// The compile extras run in a team-image container of their own, after the
// compile, as one plain command and without the warehouse login: the script
// the extras-script container copied reads the manifest dbt wrote and the
// project in the image's working directory.
func TestBuildCompilePodSpec_TheCompileExtrasRunWithoutTheWarehouseLogin(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compilePod(t, compileParams())

	script := containerNamed(t, spec, "extras-script")
	assert.Equal(t, []string{"cp", "/compile_extras.py", "/shared/compile_extras.py"}, script.Command)
	assert.Equal(t, []string{"shared /shared"}, mountsOf(script))

	extras := containerNamed(t, spec, "compile-extras")
	assert.Equal(t, "carolsimone/core:abc123", extras.Image)
	assert.Equal(t, []string{"python3", "/shared/compile_extras.py",
		"--manifest", "/compile-target/manifest.json", "--project-dir", ".",
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json"}, extras.Command)
	assert.Empty(t, extras.EnvFrom, "the compile extras read files only and get no warehouse login")
	assert.Empty(t, extras.Env)
	assert.Equal(t, []string{"shared /shared", "compile-target /compile-target ro"}, mountsOf(extras))
	assert.Equal(t, baseProfile(), extras.SecurityContext)
}

// The extras read the project dbt compiled: the compile command's own
// --project-dir (the last one, in either form, as dbt reads it), which a
// relative path keeps relative to the working directory both containers start
// in, or the working directory itself.
func TestBuildCompilePodSpec_TheExtrasReadTheProjectTheCompileCommandNames(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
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
		spec, err := compilePodOf(compileParams(), tc.argv, []string{"dbt", "parse"})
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
func TestBuildCompilePodSpec_TheOutputsContainerWritesTheCompiledCodeArchive(t *testing.T) {
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	plan, err := buildCompilePodSpec(compileParams(), []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)
	outputs := containerNamed(t, plan.spec, "outputs")
	assert.Equal(t, []string{"python", "/compiled_code.py"}, outputs.Command)
	assert.Equal(t, []corev1.EnvVar{
		{Name: "COMPILE_MANIFEST_PATH", Value: "/compile-target/manifest.json"},
		{Name: "COMPILED_CODE_ARCHIVE", Value: "/shared/compiled-code.tar"},
	}, outputs.Env)
	assert.Equal(t, []string{"shared /shared", "compile-target /compile-target ro"}, mountsOf(outputs))
	ids := []string{}
	for _, f := range plan.outputs {
		ids = append(ids, f.ID+" "+f.Scratch+"/"+f.Name)
	}
	assert.Equal(t, []string{"manifest compile-target/manifest.json", "compiled-code shared/compiled-code.tar",
		"compile-extras shared/compile-extras.json"}, ids)
	assert.Empty(t, plan.inputs)
}

func TestBuildCompilePodSpec_RespectsS3SidecarImageEnv(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("S3_SIDECAR_IMAGE", "ghcr.io/acme/s3-sidecar:v2")
	c := newValidationTestClient()
	p := withParseLeg(compileParams())
	spec := legJobOf(t, c, compileLeg, p).Spec.Template.Spec
	// env override used verbatim, NOT DOCKERHUB_USERNAME-prefixed
	for _, name := range []string{"extras-script", "parse-prod-check", "parse-candidate-check", "outputs"} {
		assert.Equal(t, "ghcr.io/acme/s3-sidecar:v2", containerNamed(t, spec, name).Image, name)
	}
}

func TestBuildCompilePodSpec_EmptyImageTagErrors(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	c := newValidationTestClient()
	p := ValidationJobParams{JobName: "x", ProjectName: "core", NodeID: "core",
		ManifestS3URI: "s3://b/core/rel-1/manifest.json", Namespace: "default"}
	require.Error(t, legErr(c, compileLeg, p))
}

// With a candidate schema the pod exports and rehearses the project's parse
// cache in each context, prod and candidate: the parse command runs as it is
// twice, both times writing into the context's scratch folder, the second time
// with dbt's debug log in a file, and a check container of continuo's own
// image reads that log and the cache before the worker stages the cache out.
func TestBuildCompilePodSpec_ExportsRehearsesAndChecksTheParseCacheInEachContext(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compilePod(t, withParseLeg(compileParams()))

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(spec.InitContainers))
	assert.Equal(t, []string{"shared", "dbt-target", "compile-target", "parse-prod-target", "parse-candidate-target"}, volumeNames(spec))

	schema := []corev1.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"}}
	for _, ctx := range []struct {
		name   string
		schema []corev1.EnvVar
	}{{"prod", nil}, {"candidate", schema}} {
		target := []corev1.EnvVar{{Name: "DBT_TARGET_PATH", Value: "/parse-" + ctx.name + "-target"}}
		mounts := []string{"parse-" + ctx.name + "-target /parse-" + ctx.name + "-target", "dbt-target /dbt-target"}
		export := containerNamed(t, spec, "parse-"+ctx.name)
		assert.Equal(t, "carolsimone/core:abc123", export.Image)
		assert.Equal(t, []string{"dbt", "parse"}, export.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []corev1.EnvVar{
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-log"},
		}), export.Env, ctx.name)
		assert.Equal(t, wantWarehouseEnvFrom(), export.EnvFrom, ctx.name)
		assert.Equal(t, mounts, mountsOf(export), ctx.name)

		rehearsal := containerNamed(t, spec, "parse-"+ctx.name+"-rehearsal")
		assert.Equal(t, "carolsimone/core:abc123", rehearsal.Image)
		assert.Equal(t, []string{"dbt", "parse"}, rehearsal.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []corev1.EnvVar{
			{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
			{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"},
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log"},
		}), rehearsal.Env, "%s: the whole debug log stays in one dbt.log, which dbt would otherwise roll over at 10 MB, in a folder no other container writes", ctx.name)
		assert.Equal(t, wantWarehouseEnvFrom(), rehearsal.EnvFrom, ctx.name)
		assert.Equal(t, mounts, mountsOf(rehearsal), ctx.name)

		check := containerNamed(t, spec, "parse-"+ctx.name+"-check")
		assert.Equal(t, "carolsimone/s3-sidecar:latest", check.Image)
		assert.Equal(t, []string{"python", "/parse_rehearsal_check.py"}, check.Command)
		assert.Equal(t, []corev1.EnvVar{
			{Name: "PARSE_CONTEXT", Value: ctx.name},
			{Name: "PARSE_CACHE_PATH", Value: "/parse-" + ctx.name + "-target/partial_parse.msgpack"},
			{Name: "PARSE_REHEARSAL_LOG", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log/dbt.log"},
		}, check.Env, ctx.name)
		assert.Empty(t, check.EnvFrom, ctx.name)
		assert.Equal(t, []string{"parse-" + ctx.name + "-target /parse-" + ctx.name + "-target ro", "dbt-target /dbt-target ro"},
			mountsOf(check), ctx.name)
		assert.Equal(t, nonrootProfile(), check.SecurityContext, ctx.name)
	}

	plan, err := buildCompilePodSpec(withParseLeg(compileParams()), []string{"dbt", "compile"}, []string{"dbt", "parse"})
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
func TestBuildCompilePodSpec_UnderAnOverlayEveryTeamContainerRunsContinuoDbt(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compilePod(t, withOverlay(withParseLeg(compileParams())))

	team := []string{"compile", "compile-extras", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"}
	assert.Equal(t, []string{"continuo-dbt-setup", "overlay", "extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(spec.InitContainers))
	wantVolumes := []string{"shared", "dbt-target", "compile-target", "workdir-compile", "workdir-compile-extras",
		"parse-prod-target", "workdir-parse-prod", "workdir-parse-prod-rehearsal",
		"parse-candidate-target", "workdir-parse-candidate", "workdir-parse-candidate-rehearsal", "continuo-bin"}
	assert.Equal(t, wantVolumes, volumeNames(spec), "each team container stages the project in a workdir of its own")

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
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json"}),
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
// place beside it, so the Job is never built.
func TestBuildCompilePodSpec_RefusesAManifestURIThatNamesNoManifest(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	p := compileParams()
	p.ManifestS3URI = "s3://continuo/core/rel-1/contract.yaml"
	_, err := compilePodOf(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.ErrorIs(t, err, events.ErrPermanent)
}

// release-controller tells why a compile leg failed from the name of the first
// container that failed: every container of the parse-export leg must read as
// one (compileleg.IsParseContainer), and no other container may.
func TestBuildCompilePodSpec_NamesItsContainersAsReleaseControllerReadsThem(t *testing.T) {
	spec := compilePod(t, withOverlay(withParseLeg(compileParams())))
	parseExport := []string{"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}
	for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
		assert.Equal(t, slices.Contains(parseExport, c.Name), compileleg.IsParseContainer(c.Name), c.Name)
	}
	assert.Equal(t, compileleg.OutputsContainer, spec.Containers[0].Name)
}
