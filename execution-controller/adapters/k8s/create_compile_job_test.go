package k8s

import (
	"context"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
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
	spec, err := buildCompilePodSpec(p, []string{"dbt", "compile", "--profiles-dir", "/project"}, []string{"dbt", "parse"})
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
	names := make([]string, len(spec.Volumes))
	for i, v := range spec.Volumes {
		names[i] = v.Name
	}
	return names
}

// mountsOf lists c's mounts as "<volume> <path>", with " ro" for a read-only one.
func mountsOf(c corev1.Container) []string {
	out := make([]string, len(c.VolumeMounts))
	for i, m := range c.VolumeMounts {
		out[i] = m.Name + " " + m.MountPath
		if m.ReadOnly {
			out[i] += " ro"
		}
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
// the dbt-target scratch folder, the only volume the container mounts.
func TestCreateCompileJob_TheCompileContainerRunsTheCompileCommandAsItIs(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	c := newValidationTestClient()
	p := compileParams()
	require.NoError(t, c.CreateCompileJob(context.Background(), p))
	job := fetchJob(t, c, p.Namespace, p.JobName)
	assert.Equal(t, "compile", job.Spec.Template.Labels["mode"])
	spec := job.Spec.Template.Spec

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras"}, containerNames(spec.InitContainers))
	assert.Equal(t, []string{"upload"}, containerNames(spec.Containers))
	assert.Equal(t, []string{"shared", "dbt-target", "tmp-compile", "tmp-compile-extras"}, volumeNames(spec),
		"each team container gets a /tmp of its own")

	compile := containerNamed(t, spec, "compile")
	assert.Equal(t, "carolsimone/core:abc123", compile.Image)
	assert.Equal(t, []string{"dbt", "compile", "--profiles-dir", "/project"}, compile.Command)
	assert.Empty(t, compile.Args)
	assert.Equal(t, []corev1.EnvVar{
		{Name: "DBT_TARGET_PATH", Value: "/dbt-target/compile"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-target/compile-log"},
	}, compile.Env, "dbt writes its target and its log only into the scratch folder")
	assert.Equal(t, wantWarehouseEnvFrom(), compile.EnvFrom)
	assert.Equal(t, []string{"dbt-target /dbt-target", "tmp-compile /tmp"}, mountsOf(compile),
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
		"--manifest", "/dbt-target/compile/manifest.json", "--project-dir", ".",
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json"}, extras.Command)
	assert.Empty(t, extras.EnvFrom, "the compile extras read files only and get no warehouse login")
	assert.Empty(t, extras.Env)
	assert.Equal(t, []string{"shared /shared", "dbt-target /dbt-target ro", "tmp-compile-extras /tmp"}, mountsOf(extras))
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
		spec, err := buildCompilePodSpec(compileParams(), tc.argv, []string{"dbt", "parse"})
		require.NoError(t, err)
		extras := containerNamed(t, spec, "compile-extras")
		i := slices.Index(extras.Command, "--project-dir")
		require.GreaterOrEqual(t, i, 0, "%v", tc.argv)
		assert.Equal(t, tc.want, extras.Command[i+1], "%v", tc.argv)
	}
}

// The upload container reads the manifest from the scratch folder and stores
// each node's compiled code beside the manifest, under compiled/.
func TestBuildCompilePodSpec_TheUploadReadsTheScratchFolder(t *testing.T) {
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	spec := compilePod(t, compileParams())
	upload := containerNamed(t, spec, "upload")
	assert.Equal(t, []string{"python", "/compile_uploader.py"}, upload.Command)
	assert.Equal(t, "/dbt-target/compile/manifest.json", envOf(upload, "COMPILE_MANIFEST_PATH"))
	assert.Equal(t, "s3://continuo/core/rel-1/manifest.json", envOf(upload, "MANIFEST_S3_URI"))
	assert.Equal(t, "s3://continuo/core/rel-1/compiled/", envOf(upload, "COMPILED_CODE_S3_PREFIX"))
	assert.Equal(t, "/shared/compile-extras.json", envOf(upload, "COMPILE_EXTRAS_LOCAL_PATH"))
	assert.Equal(t, "s3://continuo/core/rel-1/compile-extras.json", envOf(upload, "COMPILE_EXTRAS_S3_URI"))
	for _, e := range upload.Env {
		assert.NotContains(t, e.Name, "PARSE_", "no parse-export leg without a candidate schema")
	}
	assert.Equal(t, []string{"shared /shared ro", "dbt-target /dbt-target ro"}, mountsOf(upload))
}

func TestCreateCompileJob_RespectsS3SidecarImageEnv(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("S3_SIDECAR_IMAGE", "ghcr.io/acme/s3-sidecar:v2")
	c := newValidationTestClient()
	p := withParseLeg(compileParams())
	require.NoError(t, c.CreateCompileJob(context.Background(), p))
	spec := fetchJob(t, c, p.Namespace, p.JobName).Spec.Template.Spec
	// env override used verbatim, NOT DOCKERHUB_USERNAME-prefixed
	for _, name := range []string{"extras-script", "parse-prod-check", "parse-candidate-check", "upload"} {
		assert.Equal(t, "ghcr.io/acme/s3-sidecar:v2", containerNamed(t, spec, name).Image, name)
	}
}

// TestCreateCompileJob_SetsTTLSecondsAfterFinished verifies that a compile Job
// carries the client's finished-Job TTL as its TTLSecondsAfterFinished, so
// Kubernetes deletes it (and its pod) that long after it finishes instead of
// leaving finished pods around.
func TestCreateCompileJob_SetsTTLSecondsAfterFinished(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	c := newValidationTestClient()
	p := compileParams()
	require.NoError(t, c.CreateCompileJob(context.Background(), p))
	job := fetchJob(t, c, p.Namespace, p.JobName)
	require.NotNil(t, job.Spec.TTLSecondsAfterFinished, "job must set TTLSecondsAfterFinished")
	assert.Equal(t, testJobTTLSeconds, *job.Spec.TTLSecondsAfterFinished)
}

func TestCreateCompileJob_EmptyImageTagErrors(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	c := newValidationTestClient()
	p := ValidationJobParams{JobName: "x", ProjectName: "core", NodeID: "core",
		ManifestS3URI: "s3://b/core/rel-1/manifest.json", Namespace: "default"}
	require.Error(t, c.CreateCompileJob(context.Background(), p))
}

// With a candidate schema the pod exports and rehearses the project's parse
// cache in each context, prod and candidate: the parse command runs as it is
// twice, both times writing into the context's scratch folder, the second time
// with dbt's debug log in a file, and a check container of continuo's own
// image reads that log and the cache before the upload ships the cache.
func TestBuildCompilePodSpec_ExportsRehearsesAndChecksTheParseCacheInEachContext(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compilePod(t, withParseLeg(compileParams()))

	assert.Equal(t, []string{"extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(spec.InitContainers))
	assert.Equal(t, []string{"shared", "dbt-target", "tmp-compile", "tmp-compile-extras", "tmp-parse-prod", "tmp-parse-prod-rehearsal",
		"tmp-parse-candidate", "tmp-parse-candidate-rehearsal"}, volumeNames(spec))

	schema := []corev1.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"}}
	for _, ctx := range []struct {
		name   string
		schema []corev1.EnvVar
	}{{"prod", nil}, {"candidate", schema}} {
		target := []corev1.EnvVar{{Name: "DBT_TARGET_PATH", Value: "/dbt-target/parse-" + ctx.name}}
		export := containerNamed(t, spec, "parse-"+ctx.name)
		assert.Equal(t, "carolsimone/core:abc123", export.Image)
		assert.Equal(t, []string{"dbt", "parse"}, export.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []corev1.EnvVar{
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-log"},
		}), export.Env, ctx.name)
		assert.Equal(t, wantWarehouseEnvFrom(), export.EnvFrom, ctx.name)
		assert.Equal(t, []string{"dbt-target /dbt-target", "tmp-parse-" + ctx.name + " /tmp"}, mountsOf(export), ctx.name)

		rehearsal := containerNamed(t, spec, "parse-"+ctx.name+"-rehearsal")
		assert.Equal(t, "carolsimone/core:abc123", rehearsal.Image)
		assert.Equal(t, []string{"dbt", "parse"}, rehearsal.Command)
		assert.Equal(t, slices.Concat(ctx.schema, target, []corev1.EnvVar{
			{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
			{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"},
			{Name: "DBT_LOG_PATH", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log"},
		}), rehearsal.Env, "%s: the whole debug log stays in one dbt.log, which dbt would otherwise roll over at 10 MB, in a folder no other container writes", ctx.name)
		assert.Equal(t, wantWarehouseEnvFrom(), rehearsal.EnvFrom, ctx.name)
		assert.Equal(t, []string{"dbt-target /dbt-target", "tmp-parse-" + ctx.name + "-rehearsal /tmp"}, mountsOf(rehearsal), ctx.name)

		check := containerNamed(t, spec, "parse-"+ctx.name+"-check")
		assert.Equal(t, "carolsimone/s3-sidecar:latest", check.Image)
		assert.Equal(t, []string{"python", "/parse_rehearsal_check.py"}, check.Command)
		assert.Equal(t, []corev1.EnvVar{
			{Name: "PARSE_CONTEXT", Value: ctx.name},
			{Name: "PARSE_CACHE_PATH", Value: "/dbt-target/parse-" + ctx.name + "/partial_parse.msgpack"},
			{Name: "PARSE_REHEARSAL_LOG", Value: "/dbt-target/parse-" + ctx.name + "-rehearsal-log/dbt.log"},
		}, check.Env, ctx.name)
		assert.Empty(t, check.EnvFrom, ctx.name)
		assert.Equal(t, []string{"dbt-target /dbt-target ro"}, mountsOf(check), ctx.name)
		assert.Equal(t, nonrootProfile(), check.SecurityContext, ctx.name)
	}

	upload := containerNamed(t, spec, "upload")
	assert.Equal(t, "/dbt-target/parse-prod/partial_parse.msgpack", envOf(upload, "PARSE_PROD_LOCAL_PATH"))
	assert.Equal(t, "s3://continuo/core/parse-cache/abc123/partial_parse.msgpack", envOf(upload, "PARSE_PROD_S3_URI"))
	assert.Equal(t, "/dbt-target/parse-candidate/partial_parse.msgpack", envOf(upload, "PARSE_CANDIDATE_LOCAL_PATH"))
	assert.Equal(t, "s3://continuo/core/rel-1/partial_parse.candidate.msgpack", envOf(upload, "PARSE_CANDIDATE_S3_URI"))
}

// A fix's release check copies continuo-dbt from continuo's image and fetches
// its overlay first, and every team-image container runs its command through
// continuo-dbt, which copies the project
// into the container's own workdir, lays the overlay over the copy, removes
// the paths the fix removes and runs the command there: dbt writes into the
// same scratch folder as without an overlay.
func TestBuildCompilePodSpec_UnderAnOverlayEveryTeamContainerRunsContinuoDbt(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	spec := compilePod(t, withOverlay(withParseLeg(compileParams())))

	team := []string{"compile", "compile-extras", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"}
	assert.Equal(t, []string{"continuo-dbt-setup", "overlay", "extras-script", "compile", "compile-extras",
		"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"}, containerNames(spec.InitContainers))
	wantVolumes := []string{"shared", "dbt-target"}
	for _, name := range team {
		wantVolumes = append(wantVolumes, "tmp-"+name, "workdir-"+name)
	}
	wantVolumes = append(wantVolumes, "continuo-bin")
	assert.Equal(t, wantVolumes, volumeNames(spec), "each team container stages the project in a workdir of its own, with a /tmp of its own")

	overlay := containerNamed(t, spec, "overlay")
	assert.Equal(t, "carolsimone/s3-sidecar:latest", overlay.Image)
	assert.Equal(t, []string{"python", "/overlay_fetcher.py"}, overlay.Command)
	assert.Equal(t, "s3://continuo/core/rel-1/source-overlay.tar.gz", envOf(overlay, "SOURCE_OVERLAY_URI"))
	assert.Equal(t, "/shared/overlay", envOf(overlay, "OVERLAY_DEST"))
	assert.Equal(t, "/shared/overlay-delete-paths", envOf(overlay, "OVERLAY_DELETE_LIST"))
	assert.Equal(t, []string{"shared /shared"}, mountsOf(overlay))

	stage := []string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--overlay=/shared/overlay", "--delete-list=/shared/overlay-delete-paths", "--"}
	assert.Equal(t, slices.Concat(stage, []string{"dbt", "compile", "--profiles-dir", "/project"}),
		containerNamed(t, spec, "compile").Command)
	assert.Equal(t, slices.Concat(stage, []string{"python3", "/shared/compile_extras.py",
		"--manifest", "/dbt-target/compile/manifest.json", "--project-dir", ".",
		"--project", "core", "--release-id", "rel-1", "--out", "/shared/compile-extras.json"}),
		containerNamed(t, spec, "compile-extras").Command,
		"the extras read the seeds of the copy, with the overlay laid over it")
	for _, name := range []string{"parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		assert.Equal(t, slices.Concat(stage, []string{"dbt", "parse"}), containerNamed(t, spec, name).Command, name)
	}

	for _, name := range team {
		c := containerNamed(t, spec, name)
		want := []string{"dbt-target /dbt-target", "tmp-" + name + " /tmp", "shared /shared ro", "workdir-" + name + " /work", "continuo-bin /continuo-bin ro"}
		if name == "compile-extras" {
			want = []string{"shared /shared", "dbt-target /dbt-target ro", "tmp-" + name + " /tmp", "workdir-" + name + " /work", "continuo-bin /continuo-bin ro"}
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
	_, err := buildCompilePodSpec(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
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
	assert.Equal(t, compileleg.UploadContainer, spec.Containers[0].Name)
}
