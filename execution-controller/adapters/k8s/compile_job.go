package k8s

import (
	"fmt"
	"slices"
	"strings"

	validationmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	corev1 "k8s.io/api/core/v1"
)

// The compile Job's scratch folders. Each dbt container writes its target
// path (DBT_TARGET_PATH) into a scratch folder of its own, so dbt writes its
// outputs straight there, whatever the image's project sets, each output at
// the root of a folder the worker's stage-out step reads, and no container
// needs a shell to copy them out: the compile's target folder compile-target,
// at /compile-target, which holds the manifest, and the target folder of each
// context's parse, parse-<ctx>-target at /parse-<ctx>-target, which holds its
// parse cache. Every dbt container writes its log into dbt-target, at
// /dbt-target.
const (
	dbtTargetVolume     = "dbt-target"
	dbtTargetDir        = "/dbt-target"
	compileTargetVolume = "compile-target"
	compileTargetDir    = "/compile-target"
	// manifestName is the manifest dbt writes in its target path.
	manifestName    = "manifest.json"
	compileManifest = compileTargetDir + "/" + manifestName
	// partialParseFile is the parse cache dbt writes in its target path after
	// every successful parse.
	partialParseFile = "partial_parse.msgpack"
	// dbtLogFile is the log dbt writes in its log path.
	dbtLogFile = "dbt.log"
)

// The compile extras and the compiled code archive: the extras-script
// container copies the extras script out of continuo's s3-sidecar image into
// the shared folder, the compile-extras container runs it with the team
// image's own Python, the one that runs dbt, which writes its output beside
// it, and the outputs container writes each node's compiled code into one
// archive there.
const (
	compileExtrasScript      = "/shared/compile_extras.py"
	compileExtrasName        = "compile-extras.json"
	compileExtrasOut         = "/shared/" + compileExtrasName
	compiledCodeArchiveName  = "compiled-code.tar"
	compiledCodeArchive      = "/shared/" + compiledCodeArchiveName
	compiledCodeFolderSuffix = "compiled/"
)

// parseTargetVolume is the scratch folder of dbt's target path for both
// parses of ctx, and parseTargetPath where it is mounted: the rehearsal reads
// the cache the export wrote there.
func parseTargetVolume(ctx compileleg.ParseContext) string { return "parse-" + string(ctx) + "-target" }
func parseTargetPath(ctx compileleg.ParseContext) string   { return "/" + parseTargetVolume(ctx) }

// dbtLogPath is the log path of the compile pod's dbt container named
// container: a folder of its own in the scratch folder, so dbt writes no log
// into the image and no two containers share one. The check container reads
// the rehearsal's.
func dbtLogPath(container string) string { return dbtTargetDir + "/" + container + "-log" }

// buildCompilePodSpec lays out the plan of a compile Job. Every container runs
// one plain command, never a shell. Its init containers run in this order:
//   - "overlay", only for a fix's release check (p.SourceOverlayURI set): the
//     worker stages the fix's overlay, the required input
//     model.OverlayInput, into the shared folder, and the s3-sidecar image,
//     with no storage keys, lays the proposed files out in /shared/overlay
//     and writes the paths the fix removes to /shared/overlay-delete-paths;
//   - "extras-script": the s3-sidecar image copies /compile_extras.py into
//     /shared;
//   - "compile": the team image runs compileArgv with the warehouse login and
//     DBT_TARGET_PATH=/compile-target;
//   - "compile-extras": the team image's Python runs the script against the
//     manifest dbt wrote and the project the compile command names (its
//     --project-dir, else the working directory), writing
//     /shared/compile-extras.json; it reads files only and carries no
//     warehouse login;
//   - when p.CandidateSchema is set, the parse-export leg, for prod and then
//     for candidate (with DBT_TARGET_SCHEMA=<candidate schema>): "parse-<ctx>"
//     runs parseArgv with the warehouse login and
//     DBT_TARGET_PATH=/parse-<ctx>-target, so dbt exports its parse cache
//     there; "parse-<ctx>-rehearsal" runs parseArgv again, reading that cache
//     as a run pod would, with its debug log in
//     /dbt-target/parse-<ctx>-rehearsal-log/dbt.log; and "parse-<ctx>-check"
//     (the s3-sidecar image) fails the pod when the cache is missing or the
//     rehearsal's log shows that a run pod could not use it.
//
// Every dbt container writes its log into a folder of its own in the scratch
// folder, /dbt-target/<container>-log (DBT_LOG_PATH), so each team-image
// container writes only into scratch folders and runs on a read-only root
// filesystem (baseProfile).
//
// Under a fix's overlay each team-image container runs its command through
// continuo-dbt (overlayCommand), in a workdir emptyDir of its own: the
// program copies the project there, lays the overlay over the copy and
// removes the paths the fix removes, so every container works on the source
// the fix proposes, never writing into the image's own project directory. The
// pod then gets the continuo-dbt-setup init container first (withContinuoDbt),
// which copies the program from continuo's own image, and each team-image
// container runs it from continuo-bin.
//
// The main container "outputs" (the s3-sidecar image, no storage keys) reads
// the manifest and writes each node's compiled code into one archive,
// /shared/compiled-code.tar. The worker stages out the plan's outputs once
// every container succeeded, each where execution-controller keeps it: the
// manifest (model.ManifestOutput) at p.ManifestS3URI, the archive
// (model.CompiledCodeOutput) as one object per member in the compiled/ folder
// beside the manifest, the compile extras (model.CompileExtrasOutput) beside
// the manifest and, when the parse-export leg ran and its request names
// where, each context's parse cache (model.ParseCacheProdOutput,
// model.ParseCacheCandidateOutput).
//
// dbt and the compile extras script create their files with the container
// runtime's umask (0022), so the outputs and check containers and the stage-out
// step, which run as another user, can read them.
func buildCompilePodSpec(p ValidationJobParams, compileArgv, parseArgv []string) (legPlan, error) {
	if p.ImageTag == "" {
		return legPlan{}, fmt.Errorf("%w: image_tag missing from compile job params for project %s",
			events.ErrPermanent, p.ProjectName)
	}
	teamImage, err := dbtTeamImage(p.ProjectName, p.ImageTag, p.ImageDigest)
	if err != nil {
		return legPlan{}, err
	}
	whFrom, err := warehouseSecretEnvFrom("compile job for project " + p.ProjectName)
	if err != nil {
		return legPlan{}, err
	}
	extrasURI, err := besideManifest(p.ManifestS3URI, compileExtrasName)
	if err != nil {
		return legPlan{}, err
	}
	compiledCodeFolder, err := besideManifest(p.ManifestS3URI, compiledCodeFolderSuffix)
	if err != nil {
		return legPlan{}, err
	}

	b := compilePodBuilder{
		teamImage: teamImage,
		whFrom:    whFrom,
		staged:    p.laysFixCode(),
		spec:      jobPodSpec(),
	}
	b.spec.Volumes = []corev1.Volume{sharedEmptyDirVolume(), emptyDirVolume(dbtTargetVolume), emptyDirVolume(compileTargetVolume)}

	if b.staged {
		b.spec.InitContainers = append(b.spec.InitContainers, overlayContainer())
		b.plan.input(overlayInput(p), p.SourceOverlayURI)
	}
	b.sidecar(corev1.Container{
		Name:         compileleg.ExtrasScriptContainer,
		Command:      []string{"cp", "/compile_extras.py", compileExtrasScript},
		VolumeMounts: []corev1.VolumeMount{sharedVolumeMount()},
	})
	b.dbt(compileleg.CompileContainer, argvTarget{argv: compileArgv, volume: compileTargetVolume, dir: compileTargetDir})
	b.team(corev1.Container{
		Name: compileleg.ExtrasContainer,
		Command: []string{"python3", compileExtrasScript,
			"--manifest", compileManifest,
			"--project-dir", extrasProjectDir(compileArgv),
			"--project", p.ProjectName,
			"--release-id", p.ReleaseID,
			"--out", compileExtrasOut},
		VolumeMounts: []corev1.VolumeMount{sharedVolumeMount(), scratchMount(compileTargetVolume, compileTargetDir, true)},
	})
	b.plan.output(recipe.File{ID: validationmodel.ManifestOutput, Scratch: compileTargetVolume, Name: manifestName,
		StampName: artifacts.ManifestStampName(p.ProjectName, p.ReleaseID)},
		workerconn.FilePlace{Location: p.ManifestS3URI})
	b.plan.output(recipe.File{ID: validationmodel.CompiledCodeOutput, Scratch: sharedVolumeName, Name: compiledCodeArchiveName,
		StampName: artifacts.CompiledCodeStampName(p.ProjectName, p.ReleaseID), Archive: true},
		workerconn.FilePlace{Location: compiledCodeFolder, Folder: true})
	b.plan.output(recipe.File{ID: validationmodel.CompileExtrasOutput, Scratch: sharedVolumeName, Name: compileExtrasName,
		StampName: artifacts.CompileExtrasStampName(p.ProjectName, p.ReleaseID)},
		workerconn.FilePlace{Location: extrasURI})

	if p.CandidateSchema != "" {
		for _, ctx := range []struct {
			name      compileleg.ParseContext
			env       []corev1.EnvVar
			output    string
			location  string
			stampName recipe.StampName
		}{
			{compileleg.Prod, nil, validationmodel.ParseCacheProdOutput, keptProdParseCache(p),
				artifacts.ParseCacheProdStampName(p.ProjectName, p.ImageTag, p.ImageDigest)},
			{compileleg.Candidate, []corev1.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema}},
				validationmodel.ParseCacheCandidateOutput, p.ParseCandidateS3URI, artifacts.ParseCacheCandidateStampName(p.ProjectName, p.ReleaseID)},
		} {
			b.spec.Volumes = append(b.spec.Volumes, emptyDirVolume(parseTargetVolume(ctx.name)))
			b.parseExport(ctx.name, parseArgv, ctx.env)
			if ctx.location != "" {
				b.plan.output(recipe.File{ID: ctx.output, Scratch: parseTargetVolume(ctx.name), Name: partialParseFile, StampName: ctx.stampName},
					workerconn.FilePlace{Location: ctx.location})
			}
		}
	}

	if b.staged {
		withContinuoDbt(&b.spec, b.teamContainers...)
	}

	b.spec.Containers = []corev1.Container{{
		Name:            compileleg.OutputsContainer,
		Image:           s3SidecarImage(),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{"python", "/compiled_code.py"},
		Env: []corev1.EnvVar{
			{Name: "COMPILE_MANIFEST_PATH", Value: compileManifest},
			{Name: "COMPILED_CODE_ARCHIVE", Value: compiledCodeArchive},
		},
		VolumeMounts:    []corev1.VolumeMount{sharedVolumeMount(), scratchMount(compileTargetVolume, compileTargetDir, true)},
		SecurityContext: nonrootProfile(),
	}}
	withTmps(&b.spec)
	b.plan.spec = b.spec
	return b.plan, nil
}

// keptProdParseCache is where the compile keeps the production parse cache of
// the project's image: where the request says, except for a fix's compile,
// which keeps none. dbt parses the fix's overlay, code no person has
// reviewed, and every dbt task of the image reads the production parse cache
// with the warehouse login, trusting the stamp the worker makes of it. Its
// parse containers still run, since the rehearsal gate judges whether the
// fixed project parses in a run pod.
func keptProdParseCache(p ValidationJobParams) string {
	if p.laysFixCode() {
		return ""
	}
	return p.ParseProdS3URI
}

// compilePodBuilder adds the init containers of one compile pod, in order,
// and the files its plan names.
type compilePodBuilder struct {
	spec      corev1.PodSpec
	plan      legPlan
	teamImage string
	whFrom    []corev1.EnvFromSource
	// staged is true for a fix's release check: each team-image container
	// works on a copy of the project with the fix's overlay laid over it.
	staged bool
	// teamContainers are the names of the team-image containers added so far.
	teamContainers []string
}

// argvTarget is what one dbt container of the compile pod runs, argv, the
// scratch folder volume, mounted at dir, that is its target path, and the
// environment values that come before DBT_TARGET_PATH (env) and after it
// (after).
type argvTarget struct {
	argv   []string
	volume string
	dir    string
	env    []corev1.EnvVar
	after  []corev1.EnvVar
}

// sidecar adds c as an init container of continuo's s3-sidecar image.
func (b *compilePodBuilder) sidecar(c corev1.Container) {
	c.Image = s3SidecarImage()
	c.ImagePullPolicy = validationImagePullPolicy()
	c.SecurityContext = nonrootProfile()
	b.spec.InitContainers = append(b.spec.InitContainers, c)
}

// team adds c as an init container of the team image. When the pod is staged,
// c runs its command through continuo-dbt in a workdir of its own, reading the
// overlay from the shared volume (read-only, unless c already mounts it).
func (b *compilePodBuilder) team(c corev1.Container) {
	c.Image = b.teamImage
	c.ImagePullPolicy = corev1.PullIfNotPresent
	c.SecurityContext = baseProfile()
	b.teamContainers = append(b.teamContainers, c.Name)
	if b.staged {
		c.Command = overlayCommand(overlayWorkDir, c.Command)
		if !mountsVolume(c, sharedVolumeName) {
			c.VolumeMounts = append(c.VolumeMounts, readOnly(sharedVolumeMount()))
		}
		c.VolumeMounts = append(c.VolumeMounts, workdirVolumeMount(c.Name))
		b.spec.Volumes = append(b.spec.Volumes, workdirVolume(c.Name))
	}
	b.spec.InitContainers = append(b.spec.InitContainers, c)
}

// dbt adds a team-image container named name that runs t.argv with the
// warehouse login and t's environment, writing only into scratch folders: its
// target path, the folder t.volume mounted at t.dir (DBT_TARGET_PATH), and its
// log path (DBT_LOG_PATH, a folder of its own, dbtLogPath).
func (b *compilePodBuilder) dbt(name string, t argvTarget) {
	env := slices.Concat(t.env, []corev1.EnvVar{{Name: "DBT_TARGET_PATH", Value: t.dir}}, t.after,
		[]corev1.EnvVar{{Name: "DBT_LOG_PATH", Value: dbtLogPath(name)}})
	b.team(corev1.Container{
		Name:         name,
		Command:      t.argv,
		Env:          env,
		EnvFrom:      b.whFrom,
		VolumeMounts: []corev1.VolumeMount{scratchMount(t.volume, t.dir, false), dbtTargetMount(false)},
	})
}

// parseExport adds the three containers of the parse-export leg in ctx: the
// export, which runs argv with dbt's target path in the context's scratch
// folder; the rehearsal, which runs argv again there with its whole debug log
// in one file; and the check, which reads that log and the cache. env
// (DBT_TARGET_SCHEMA for the candidate context) comes first on both dbt
// containers.
func (b *compilePodBuilder) parseExport(ctx compileleg.ParseContext, argv []string, env []corev1.EnvVar) {
	target := argvTarget{argv: argv, volume: parseTargetVolume(ctx), dir: parseTargetPath(ctx), env: env}
	b.dbt(compileleg.ParseContainer(ctx), target)
	rehearsal := target
	rehearsal.after = []corev1.EnvVar{
		{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
		// No rollover: dbt would otherwise move the start of a long log, which
		// holds the markers the check reads, into dbt.log.1 at 10 MB.
		{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"},
	}
	b.dbt(compileleg.RehearsalContainer(ctx), rehearsal)
	b.sidecar(corev1.Container{
		Name:    compileleg.CheckContainer(ctx),
		Command: []string{"python", "/parse_rehearsal_check.py"},
		Env: []corev1.EnvVar{
			{Name: "PARSE_CONTEXT", Value: string(ctx)},
			{Name: "PARSE_CACHE_PATH", Value: parseTargetPath(ctx) + "/" + partialParseFile},
			{Name: "PARSE_REHEARSAL_LOG", Value: dbtLogPath(compileleg.RehearsalContainer(ctx)) + "/" + dbtLogFile},
		},
		VolumeMounts: []corev1.VolumeMount{scratchMount(parseTargetVolume(ctx), parseTargetPath(ctx), true), dbtTargetMount(true)},
	})
}

// scratchMount mounts the scratch folder volume at dir, read-only when ro.
func scratchMount(volume, dir string, ro bool) corev1.VolumeMount {
	return corev1.VolumeMount{Name: volume, MountPath: dir, ReadOnly: ro}
}

// dbtTargetMount mounts the log scratch folder at /dbt-target, read-only when ro.
func dbtTargetMount(ro bool) corev1.VolumeMount {
	return scratchMount(dbtTargetVolume, dbtTargetDir, ro)
}

// readOnly returns m mounted read-only.
func readOnly(m corev1.VolumeMount) corev1.VolumeMount {
	m.ReadOnly = true
	return m
}

// mountsVolume reports whether c mounts the volume named volume.
func mountsVolume(c corev1.Container, volume string) bool {
	for _, m := range c.VolumeMounts {
		if m.Name == volume {
			return true
		}
	}
	return false
}

// extrasProjectDir is the project directory the compile extras read: the
// --project-dir the compile command names, as dbt reads it (see
// commandProjectDir), else ".", the working directory. The compile-extras
// container starts where the compile container starts (the image's working
// directory, or continuo-dbt's copy of it under an overlay), so a relative
// path names the same project in both.
func extrasProjectDir(compileArgv []string) string {
	if dir, set := commandProjectDir(compileArgv); set {
		return dir
	}
	return "."
}

// compileManifestSegment ends the URI of a release's manifest.
const compileManifestSegment = "/" + manifestName

// besideManifest returns the S3 URI of name in the folder of the manifest
// manifestURI names. A URI that does not end in /manifest.json is a permanent
// error, since nothing could be placed beside the manifest.
func besideManifest(manifestURI, name string) (string, error) {
	base, ok := strings.CutSuffix(manifestURI, compileManifestSegment)
	if !ok {
		return "", fmt.Errorf("%w: compile manifest URI %q does not end in %s",
			events.ErrPermanent, manifestURI, compileManifestSegment)
	}
	return base + "/" + name, nil
}
