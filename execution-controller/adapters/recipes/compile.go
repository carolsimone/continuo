package recipes

import (
	"fmt"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/recipe"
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
	dbtTargetScratch     = "dbt-target"
	dbtTargetDir         = "/dbt-target"
	compileTargetScratch = "compile-target"
	compileTargetDir     = "/compile-target"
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
// it, and continuo-dbt, in the compile container, writes each node's
// compiled code into one archive beside the manifest, in compile-target.
const (
	compileExtrasScript     = sharedDir + "/compile_extras.py"
	compileExtrasName       = "compile-extras.json"
	compileExtrasOut        = sharedDir + "/" + compileExtrasName
	compiledCodeArchiveName = "compiled-code.tar"
	compiledCodeArchive     = compileTargetDir + "/" + compiledCodeArchiveName
	seedChecksArchiveName   = "seed-checks.tar"
	seedChecksArchive       = sharedDir + "/" + seedChecksArchiveName
)

// archiveOptions are continuo-dbt's options that make the compile container
// write the compiled code archive from the manifest once dbt compiled the
// project.
var archiveOptions = []string{"--manifest=" + compileManifest, "--compiled-code=" + compiledCodeArchive}

// parseTargetScratch is the scratch folder of dbt's target path for both
// parses of ctx, and parseTargetPath where it is mounted: the rehearsal reads
// the cache the export wrote there.
func parseTargetScratch(ctx compileleg.ParseContext) string {
	return "parse-" + string(ctx) + "-target"
}
func parseTargetPath(ctx compileleg.ParseContext) string { return "/" + parseTargetScratch(ctx) }

// dbtLogPath is the log path of the compile pod's dbt container named
// container: a folder of its own in the scratch folder, so dbt writes no log
// into the image and no two containers share one. The check container reads
// the rehearsal's.
func dbtLogPath(container string) string { return dbtTargetDir + "/" + container + "-log" }

// compilePod lays out the plan of a compile Job. Every container runs one
// plain command, never a shell. Its init containers run in this order:
//   - "overlay", only for a fix's release check (p.SourceOverlayURI set): the
//     worker stages the fix's overlay, the required input
//     model.OverlayInput, into the shared folder, and the s3-sidecar image,
//     with no storage keys, lays the proposed files out in /shared/overlay
//     and writes the paths the fix removes to /shared/overlay-delete-paths;
//   - "extras-script": the s3-sidecar image copies /compile_extras.py into
//     /shared;
//   - "compile": the team image runs compileArgv through continuo-dbt with the
//     project's login (its verify login in a fix's release check, loginRole)
//     and DBT_TARGET_PATH=/compile-target, in the image's own project (no
//     --workdir, nothing copied) unless the pod lays a fix's overlay; once dbt
//     compiled the project, continuo-dbt writes each node's compiled code into
//     one archive beside the manifest, /compile-target/compiled-code.tar
//     (--manifest, --compiled-code), so only the container with the login
//     writes what the worker stamps;
//   - "compile-extras": the team image's Python runs the script against the
//     manifest dbt wrote and the project the compile command names (its
//     --project-dir, else the working directory), writing
//     /shared/compile-extras.json and, in one archive,
//     /shared/seed-checks.tar, the check file of each seed (its CSV text,
//     delimiter and declared column types) a release check's seed check
//     reads; it reads files only and carries no warehouse login;
//   - when p.CandidateSchema is set, the parse-export leg, for prod and then
//     for candidate (with DBT_TARGET_SCHEMA=<candidate schema>): "parse-<ctx>"
//     runs parseArgv with the same login and
//     DBT_TARGET_PATH=/parse-<ctx>-target, so dbt exports its parse cache
//     there; "parse-<ctx>-rehearsal" runs parseArgv again, reading that cache
//     as a task's dbt container would, with its debug log in
//     /dbt-target/parse-<ctx>-rehearsal-log/dbt.log; and "parse-<ctx>-check"
//     (the s3-sidecar image) fails the pod when the cache is missing or the
//     rehearsal's log shows that a task's dbt container could not use it.
//
// Every dbt container writes its log into a folder of its own in the scratch
// folder, /dbt-target/<container>-log (DBT_LOG_PATH), so each team-image
// container writes only into scratch folders and runs on a read-only root
// filesystem (the base profile).
//
// Under a fix's overlay each team-image container runs its command through
// continuo-dbt (overlayOptions), in a workdir scratch folder of its own: the
// program copies the project there, lays the overlay over the copy and
// removes the paths the fix removes, so every container works on the source
// the fix proposes, never writing into the image's own project directory.
// Every pod gets the continuo-dbt-setup init container first
// (withContinuoDbt), which copies the program from continuo's own image, and
// each team-image container that runs it does so from continuo-bin. The last
// of these containers is the pod's main container.
//
// The worker stages out the plan's outputs once every container succeeded,
// each where execution-controller keeps it: the manifest
// (model.ManifestOutput) at p.ManifestS3URI, the archive
// (model.CompiledCodeOutput) as one object per member in the compiled/ folder
// beside the manifest, the compile extras (model.CompileExtrasOutput) beside
// the manifest, the seed checks archive (model.SeedChecksOutput) as one object
// per member in the release's seed checks folder of the project
// (compileleg.SeedChecksFolder, which the release check's teardown deletes)
// and, when the parse-export leg ran and its request names where, each
// context's parse cache (model.ParseCacheProdOutput,
// model.ParseCacheCandidateOutput). The worker stamps every output but the
// compile extras and the seed checks, which the compile-extras container
// writes with no role, so they name no stamp name: the worker stamps only
// what it or a container with a secret role wrote (stamp_refused).
//
// dbt, continuo-dbt and the compile extras script create their files with the
// container runtime's umask (0022), and continuo-dbt writes the archive
// readable by every user, so the check containers and the stage-out step,
// which run as another user, can read them.
func compilePod(p legParams, compileArgv, parseArgv []string) (legPlan, error) {
	if p.ImageTag == "" {
		return legPlan{}, fmt.Errorf("%w: image_tag missing from compile job params for project %s",
			events.ErrPermanent, p.ProjectName)
	}
	teamImage, err := dbtTeamImage(p.ProjectName, p.ImageTag, p.ImageDigest)
	if err != nil {
		return legPlan{}, err
	}
	extrasURI, err := besideManifest(p.ManifestS3URI, compileExtrasName)
	if err != nil {
		return legPlan{}, err
	}
	compiledCodeFolder, err := besideManifest(p.ManifestS3URI, artifacts.CompiledFolder+"/")
	if err != nil {
		return legPlan{}, err
	}
	bucket, err := manifestBucket(p.ManifestS3URI)
	if err != nil {
		return legPlan{}, err
	}

	b := compilePodBuilder{
		teamImage: teamImage,
		login:     loginRole(p.Fix),
		staged:    p.laysFixCode(),
	}
	b.plan.pod.scratch = []string{sharedScratch, dbtTargetScratch, compileTargetScratch}

	if b.staged {
		b.plan.pod.inits = append(b.plan.pod.inits, overlayContainer())
		b.plan.input(overlayInput(p), p.SourceOverlayURI)
	}
	b.sidecar(recipe.Container{
		Name:    compileleg.ExtrasScriptContainer,
		Command: []string{"cp", "/compile_extras.py", compileExtrasScript},
		Mounts:  []recipe.Mount{sharedMount()},
	})
	b.dbt(compileleg.CompileContainer, argvTarget{argv: compileArgv, scratch: compileTargetScratch, dir: compileTargetDir,
		steps: archiveOptions})
	b.team(recipe.Container{
		Name: compileleg.ExtrasContainer,
		Command: []string{"python3", compileExtrasScript,
			"--manifest", compileManifest,
			"--project-dir", extrasProjectDir(compileArgv),
			"--project", p.ProjectName,
			"--release-id", p.ReleaseID,
			"--out", compileExtrasOut,
			"--seed-checks-out", seedChecksArchive},
		Mounts: []recipe.Mount{sharedMount(), scratchMount(compileTargetScratch, compileTargetDir, true)},
	})
	b.plan.output(recipe.File{ID: model.ManifestOutput, Scratch: compileTargetScratch, Name: manifestName,
		StampName: artifacts.ManifestStampName(p.ProjectName, p.ReleaseID)},
		workerconn.FilePlace{Location: p.ManifestS3URI})
	b.plan.output(recipe.File{ID: model.CompiledCodeOutput, Scratch: compileTargetScratch, Name: compiledCodeArchiveName,
		StampName: artifacts.CompiledCodeStampName(p.ProjectName, p.ReleaseID), Archive: true},
		workerconn.FilePlace{Location: compiledCodeFolder, Folder: true})
	b.plan.output(recipe.File{ID: model.CompileExtrasOutput, Scratch: sharedScratch, Name: compileExtrasName},
		workerconn.FilePlace{Location: extrasURI})
	b.plan.output(recipe.File{ID: model.SeedChecksOutput, Scratch: sharedScratch, Name: seedChecksArchiveName, Archive: true},
		workerconn.FilePlace{Location: compileleg.SeedChecksFolder(bucket, p.ReleaseID, p.ProjectName), Folder: true})

	if p.CandidateSchema != "" {
		for _, ctx := range []struct {
			name      compileleg.ParseContext
			env       []recipe.EnvVar
			output    string
			location  string
			stampName recipe.StampName
		}{
			{compileleg.Prod, nil, model.ParseCacheProdOutput, keptProdParseCache(p),
				artifacts.ParseCacheProdStampName(p.ProjectName, p.ImageTag, p.ImageDigest)},
			{compileleg.Candidate, []recipe.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema}},
				model.ParseCacheCandidateOutput, p.ParseCandidateS3URI, artifacts.ParseCacheCandidateStampName(p.ProjectName, p.ReleaseID)},
		} {
			b.plan.pod.scratch = append(b.plan.pod.scratch, parseTargetScratch(ctx.name))
			b.parseExport(ctx.name, parseArgv, ctx.env)
			if ctx.location != "" {
				b.plan.output(recipe.File{ID: ctx.output, Scratch: parseTargetScratch(ctx.name), Name: partialParseFile, StampName: ctx.stampName},
					workerconn.FilePlace{Location: ctx.location})
			}
		}
	}

	last := len(b.plan.pod.inits) - 1
	b.plan.pod.main, b.plan.pod.inits = b.plan.pod.inits[last], b.plan.pod.inits[:last]
	withContinuoDbt(&b.plan.pod, b.continuoDbtContainers...)
	withTmps(&b.plan.pod)
	return b.plan, nil
}

// keptProdParseCache is where the compile keeps the production parse cache of
// the project's image: where the request says, except for a fix's compile,
// which keeps none. dbt parses the fix's overlay, code no person has
// reviewed, and every dbt task of the image reads the production parse cache
// with the warehouse login, trusting the stamp the worker makes of it. Its
// parse containers still run, since the rehearsal gate judges whether the
// fixed project parses in a task's dbt container.
func keptProdParseCache(p legParams) string {
	if p.laysFixCode() {
		return ""
	}
	return p.ParseProdS3URI
}

// compilePodBuilder adds the init containers of one compile pod, in order,
// and the files its plan names.
type compilePodBuilder struct {
	plan      legPlan
	teamImage string
	// login is the role of every dbt container: the verify login in a fix's
	// release check, whose dbt runs the fix's code.
	login recipe.Role
	// staged is true for a fix's release check: each team-image container
	// works on a copy of the project with the fix's overlay laid over it.
	staged bool
	// continuoDbtContainers are the names of the team-image containers added
	// so far that run their command through continuo-dbt.
	continuoDbtContainers []string
}

// argvTarget is what one dbt container of the compile pod runs, argv, the
// scratch folder, mounted at dir, that is its target path, the environment
// values that come before DBT_TARGET_PATH (env) and after it (after), and the
// options of continuo-dbt's own steps it runs argv through (steps).
type argvTarget struct {
	argv    []string
	scratch string
	dir     string
	env     []recipe.EnvVar
	after   []recipe.EnvVar
	steps   []string
}

// sidecar adds c as an init container of continuo's s3-sidecar image.
func (b *compilePodBuilder) sidecar(c recipe.Container) {
	c.Image = s3SidecarImage()
	c.Profile = recipe.ProfileNonroot
	b.plan.pod.inits = append(b.plan.pod.inits, c)
}

// team adds c as an init container of the team image. c runs its command
// through continuo-dbt when the pod is staged or steps names options of
// continuo-dbt's own steps: in a staged pod in a workdir of its own, reading
// the overlay from the shared folder (read-only, unless c already mounts it),
// and with steps after the overlay's options.
func (b *compilePodBuilder) team(c recipe.Container, steps ...string) {
	c.Image = b.teamImage
	c.Profile = recipe.ProfileBase
	var options []string
	if b.staged {
		options = overlayOptions(overlayWorkDir)
		if !mountsScratch(c, sharedScratch) {
			shared := sharedMount()
			shared.ReadOnly = true
			c.Mounts = append(c.Mounts, shared)
		}
		c.Mounts = append(c.Mounts, workdirMount(c.Name))
		b.plan.pod.scratch = append(b.plan.pod.scratch, workdirScratch(c.Name))
	}
	if options = append(options, steps...); len(options) > 0 {
		c.Command = continuoDbtCommand(options, c.Command)
		b.continuoDbtContainers = append(b.continuoDbtContainers, c.Name)
	}
	b.plan.pod.inits = append(b.plan.pod.inits, c)
}

// dbt adds a team-image container named name that runs t.argv, through
// continuo-dbt's t.steps when it names any, with the project's login (b.login)
// and t's environment, writing only into scratch folders: its target path,
// the folder t.scratch mounted at t.dir (DBT_TARGET_PATH), and its log path
// (DBT_LOG_PATH, a folder of its own, dbtLogPath).
func (b *compilePodBuilder) dbt(name string, t argvTarget) {
	env := slices.Concat(t.env, []recipe.EnvVar{{Name: "DBT_TARGET_PATH", Value: t.dir}}, t.after,
		[]recipe.EnvVar{{Name: "DBT_LOG_PATH", Value: dbtLogPath(name)}})
	b.team(recipe.Container{
		Name:    name,
		Command: t.argv,
		Env:     env,
		Roles:   []recipe.Role{b.login},
		Mounts:  []recipe.Mount{scratchMount(t.scratch, t.dir, false), dbtTargetMount(false)},
	}, t.steps...)
}

// parseExport adds the three containers of the parse-export leg in ctx: the
// export, which runs argv with dbt's target path in the context's scratch
// folder; the rehearsal, which runs argv again there with its whole debug log
// in one file; and the check, which reads that log and the cache. env
// (DBT_TARGET_SCHEMA for the candidate context) comes first on both dbt
// containers.
func (b *compilePodBuilder) parseExport(ctx compileleg.ParseContext, argv []string, env []recipe.EnvVar) {
	target := argvTarget{argv: argv, scratch: parseTargetScratch(ctx), dir: parseTargetPath(ctx), env: env}
	b.dbt(compileleg.ParseContainer(ctx), target)
	rehearsal := target
	rehearsal.after = []recipe.EnvVar{
		{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
		// No rollover: dbt would otherwise move the start of a long log, which
		// holds the markers the check reads, into dbt.log.1 at 10 MB.
		{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"},
	}
	b.dbt(compileleg.RehearsalContainer(ctx), rehearsal)
	b.sidecar(recipe.Container{
		Name:    compileleg.CheckContainer(ctx),
		Command: []string{"python", "/parse_rehearsal_check.py"},
		Env: []recipe.EnvVar{
			{Name: "PARSE_CONTEXT", Value: string(ctx)},
			{Name: "PARSE_CACHE_PATH", Value: parseTargetPath(ctx) + "/" + partialParseFile},
			{Name: "PARSE_REHEARSAL_LOG", Value: dbtLogPath(compileleg.RehearsalContainer(ctx)) + "/" + dbtLogFile},
		},
		Mounts: []recipe.Mount{scratchMount(parseTargetScratch(ctx), parseTargetPath(ctx), true), dbtTargetMount(true)},
	})
}

// scratchMount mounts the scratch folder at dir, read-only when ro.
func scratchMount(scratch, dir string, ro bool) recipe.Mount {
	return recipe.Mount{Scratch: scratch, Path: dir, ReadOnly: ro}
}

// dbtTargetMount mounts the log scratch folder at /dbt-target, read-only when ro.
func dbtTargetMount(ro bool) recipe.Mount {
	return scratchMount(dbtTargetScratch, dbtTargetDir, ro)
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

// manifestBucket is the bucket of manifestURI, s3://<bucket>/...: the bucket
// every file of the release is kept in. A URI that names no bucket is a
// permanent error.
func manifestBucket(manifestURI string) (string, error) {
	ref, err := objectstore.ParseRef(manifestURI)
	if err != nil {
		return "", fmt.Errorf("%w: compile manifest URI: %v", events.ErrPermanent, err)
	}
	if ref.Bucket == "" {
		return "", fmt.Errorf("%w: compile manifest URI %q names no bucket", events.ErrPermanent, manifestURI)
	}
	return ref.Bucket, nil
}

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
