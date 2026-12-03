package k8s

import (
	"context"
	"fmt"
	"os"
	"strings"

	validationmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/compileleg"
	"github.com/carolsimone/continuo/pkg/events"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The compile Job's scratch folder: the emptyDir dbt-target, mounted at
// /dbt-target in every container that writes or reads what dbt produced. Each
// dbt container gets its own target path under it (DBT_TARGET_PATH), so dbt
// writes its outputs straight there, whatever the image's project sets, and
// no container needs a shell to copy them out.
const (
	dbtTargetVolume = "dbt-target"
	dbtTargetDir    = "/dbt-target"
	// compileTargetPath is the compile's target path, where dbt writes the
	// manifest.
	compileTargetPath = dbtTargetDir + "/compile"
	compileManifest   = compileTargetPath + "/manifest.json"
	// partialParseFile is the parse cache dbt writes in its target path after
	// every successful parse.
	partialParseFile = "partial_parse.msgpack"
	// dbtLogFile is the log dbt writes in its log path.
	dbtLogFile = "dbt.log"
)

// The compile extras: the extras-script container copies the script out of
// continuo's s3-sidecar image into the shared volume, and the compile-extras
// container runs it with the team image's own Python, the one that runs dbt,
// which writes its output beside it.
const (
	compileExtrasScript = "/shared/compile_extras.py"
	compileExtrasOut    = "/shared/compile-extras.json"
)

// parseTargetPath is dbt's target path for both parses of ctx: the rehearsal
// reads the cache the export wrote there.
func parseTargetPath(ctx compileleg.ParseContext) string {
	return dbtTargetDir + "/parse-" + string(ctx)
}

// dbtLogPath is the log path of the compile pod's dbt container named
// container: a folder of its own in the scratch folder, so dbt writes no log
// into the image and no two containers share one. The check container reads
// the rehearsal's.
func dbtLogPath(container string) string { return dbtTargetDir + "/" + container + "-log" }

// CreateCompileJob builds and creates a mode=compile K8s Job (idempotent by
// job name), whose pod buildCompilePodSpec lays out from the project's compile
// and parse commands.
//
// The mode=compile label names its leg for operators; the observer routes its
// result by the deployment row's mode. release-id/node-id annotations carry
// the raw identity. ImageTag must be non-empty: the team image must be
// explicitly versioned.
func (c *K8sClient) CreateCompileJob(ctx context.Context, params ValidationJobParams) error {
	exists, err := c.JobExists(ctx, params.Namespace, params.JobName)
	if err != nil {
		return err
	}
	if exists {
		c.logger.Info("Compile K8s job already exists, skipping creation",
			"namespace", params.Namespace,
			"job_name", params.JobName,
		)
		return nil
	}

	podSpec, err := buildCompilePodSpec(params, c.commands.CompileCommand(params.ProjectName), c.commands.ParseCommand(params.ProjectName))
	if err != nil {
		return fmt.Errorf("failed to build compile pod spec: %w", err)
	}

	backoffLimit := int32(0)
	labels := map[string]string{
		"app":          "dbt-job",
		"mode":         string(validationmodel.ModeCompile),
		"release-id":   sanitizeK8sLabel(params.ReleaseID),
		"node-id":      sanitizeK8sLabel(params.NodeID),
		"project_name": params.ProjectName,
	}
	annotations := map[string]string{
		annotationReleaseID: params.ReleaseID,
		annotationNodeID:    params.NodeID,
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        params.JobName,
			Namespace:   params.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: c.finishedJobTTL(),
			ActiveDeadlineSeconds:   activeDeadline(params.ActiveDeadlineSeconds),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
				Spec:       podSpec,
			},
		},
	}

	return c.CreateJob(ctx, job)
}

// buildCompilePodSpec lays out the pod of a compile Job. Every container runs
// one plain command, never a shell. Its volumes are "shared" (/shared: a fix's
// overlay, the compile extras script and its output) and "dbt-target"
// (/dbt-target, the scratch folder dbt writes into). Its init containers run in
// this order:
//   - "overlay", only for a fix's release check (p.SourceOverlayURI set): the
//     s3-sidecar image fetches the fix's proposed files into /shared/overlay
//     and writes the paths the fix removes to /shared/overlay-delete-paths;
//   - "extras-script": the s3-sidecar image copies /compile_extras.py into
//     /shared;
//   - "compile": the team image runs compileArgv with the warehouse login and
//     DBT_TARGET_PATH=/dbt-target/compile;
//   - "compile-extras": the team image's Python runs the script against the
//     manifest dbt wrote and the project the compile command names (its
//     --project-dir, else the working directory), writing
//     /shared/compile-extras.json; it reads files only and carries no
//     warehouse login;
//   - when p.CandidateSchema is set, the parse-export leg, for prod and then
//     for candidate (with DBT_TARGET_SCHEMA=<candidate schema>): "parse-<ctx>"
//     runs parseArgv with the warehouse login and
//     DBT_TARGET_PATH=/dbt-target/parse-<ctx>, so dbt exports its parse cache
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
// The main container "upload" (the s3-sidecar image) reads the scratch folder
// and stores the manifest, each node's compiled code under compiled/ beside
// it, the compile extras and, when the parse-export leg ran, both parse
// caches.
//
// dbt and the compile extras script create their files with the container
// runtime's umask (0022), so the upload and check containers, which run as
// another user, can read them.
func buildCompilePodSpec(p ValidationJobParams, compileArgv, parseArgv []string) (corev1.PodSpec, error) {
	if p.ImageTag == "" {
		return corev1.PodSpec{}, fmt.Errorf("%w: image_tag missing from compile job params for project %s",
			events.ErrPermanent, p.ProjectName)
	}
	teamImage := p.ProjectName + ":" + p.ImageTag
	if user := os.Getenv("DOCKERHUB_USERNAME"); user != "" {
		teamImage = user + "/" + teamImage
	}
	whFrom, err := warehouseSecretEnvFrom("compile job for project " + p.ProjectName)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	extrasURI, err := besideManifest(p.ManifestS3URI, "compile-extras.json")
	if err != nil {
		return corev1.PodSpec{}, err
	}
	compiledCodePrefix, err := besideManifest(p.ManifestS3URI, "compiled/")
	if err != nil {
		return corev1.PodSpec{}, err
	}

	b := compilePodBuilder{
		teamImage: teamImage,
		whFrom:    whFrom,
		staged:    p.SourceOverlayURI != "",
		spec:      jobPodSpec(),
	}
	b.spec.Volumes = []corev1.Volume{sharedEmptyDirVolume(), emptyDirVolume(dbtTargetVolume)}

	if b.staged {
		b.sidecar(corev1.Container{
			Name:    compileleg.OverlayContainer,
			Command: []string{"python", "/overlay_fetcher.py"},
			Env: append([]corev1.EnvVar{
				{Name: "SOURCE_OVERLAY_URI", Value: p.SourceOverlayURI},
				{Name: "OVERLAY_DEST", Value: overlayDir},
				{Name: "OVERLAY_DELETE_LIST", Value: overlayDeleteList},
			}, s3CredEnvVars()...),
			VolumeMounts: []corev1.VolumeMount{sharedVolumeMount()},
		})
	}
	b.sidecar(corev1.Container{
		Name:         compileleg.ExtrasScriptContainer,
		Command:      []string{"cp", "/compile_extras.py", compileExtrasScript},
		VolumeMounts: []corev1.VolumeMount{sharedVolumeMount()},
	})
	b.dbt(compileleg.CompileContainer, compileArgv, []corev1.EnvVar{{Name: "DBT_TARGET_PATH", Value: compileTargetPath}})
	b.team(corev1.Container{
		Name: compileleg.ExtrasContainer,
		Command: []string{"python3", compileExtrasScript,
			"--manifest", compileManifest,
			"--project-dir", extrasProjectDir(compileArgv),
			"--project", p.ProjectName,
			"--release-id", p.ReleaseID,
			"--out", compileExtrasOut},
		VolumeMounts: []corev1.VolumeMount{sharedVolumeMount(), dbtTargetMount(true)},
	})

	uploadEnv := append([]corev1.EnvVar{
		{Name: "COMPILE_MANIFEST_PATH", Value: compileManifest},
		{Name: "MANIFEST_S3_URI", Value: p.ManifestS3URI},
		{Name: "COMPILED_CODE_S3_PREFIX", Value: compiledCodePrefix},
		{Name: "COMPILE_EXTRAS_LOCAL_PATH", Value: compileExtrasOut},
		{Name: "COMPILE_EXTRAS_S3_URI", Value: extrasURI},
	}, s3CredEnvVars()...)

	if p.CandidateSchema != "" {
		for _, ctx := range []struct {
			name  compileleg.ParseContext
			env   []corev1.EnvVar
			s3URI string
		}{
			{compileleg.Prod, nil, p.ParseProdS3URI},
			{compileleg.Candidate, []corev1.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema}}, p.ParseCandidateS3URI},
		} {
			b.parseExport(ctx.name, parseArgv, ctx.env)
			prefix := "PARSE_" + strings.ToUpper(string(ctx.name))
			uploadEnv = append(uploadEnv,
				corev1.EnvVar{Name: prefix + "_LOCAL_PATH", Value: parseTargetPath(ctx.name) + "/" + partialParseFile},
				corev1.EnvVar{Name: prefix + "_S3_URI", Value: ctx.s3URI})
		}
	}

	if b.staged {
		withContinuoDbt(&b.spec, b.teamContainers...)
	}

	b.spec.Containers = []corev1.Container{{
		Name:            compileleg.UploadContainer,
		Image:           s3SidecarImage(),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{"python", "/compile_uploader.py"},
		Env:             uploadEnv,
		VolumeMounts:    []corev1.VolumeMount{readOnly(sharedVolumeMount()), dbtTargetMount(true)},
		SecurityContext: nonrootProfile(),
	}}
	return b.spec, nil
}

// compilePodBuilder adds the init containers of one compile pod, in order.
type compilePodBuilder struct {
	spec      corev1.PodSpec
	teamImage string
	whFrom    []corev1.EnvFromSource
	// staged is true for a fix's release check: each team-image container
	// works on a copy of the project with the fix's overlay laid over it.
	staged bool
	// teamContainers are the names of the team-image containers added so far.
	teamContainers []string
}

// sidecar adds c as an init container of continuo's s3-sidecar image.
func (b *compilePodBuilder) sidecar(c corev1.Container) {
	c.Image = s3SidecarImage()
	c.ImagePullPolicy = validationImagePullPolicy()
	c.SecurityContext = nonrootProfile()
	b.spec.InitContainers = append(b.spec.InitContainers, c)
}

// team adds c as an init container of the team image, with a /tmp of its own
// (withTmp). When the pod is staged, c runs its command through continuo-dbt
// in a workdir of its own, reading the overlay from the shared volume
// (read-only, unless c already mounts it).
func (b *compilePodBuilder) team(c corev1.Container) {
	c.Image = b.teamImage
	c.ImagePullPolicy = corev1.PullIfNotPresent
	c.SecurityContext = baseProfile()
	withTmp(&b.spec, &c)
	b.teamContainers = append(b.teamContainers, c.Name)
	if b.staged {
		c.Command = overlayCommand(overlayWorkDir, c.Command)
		if !mountsVolume(c, sharedVolumeMount().Name) {
			c.VolumeMounts = append(c.VolumeMounts, readOnly(sharedVolumeMount()))
		}
		c.VolumeMounts = append(c.VolumeMounts, workdirVolumeMount(c.Name))
		b.spec.Volumes = append(b.spec.Volumes, workdirVolume(c.Name))
	}
	b.spec.InitContainers = append(b.spec.InitContainers, c)
}

// dbt adds a team-image container named name that runs argv with the
// warehouse login and env, writing only into the scratch folder: its target
// path (DBT_TARGET_PATH, which env names) and its log path (DBT_LOG_PATH, a
// folder of its own, dbtLogPath).
func (b *compilePodBuilder) dbt(name string, argv []string, env []corev1.EnvVar) {
	b.team(corev1.Container{
		Name:         name,
		Command:      argv,
		Env:          append(append([]corev1.EnvVar{}, env...), corev1.EnvVar{Name: "DBT_LOG_PATH", Value: dbtLogPath(name)}),
		EnvFrom:      b.whFrom,
		VolumeMounts: []corev1.VolumeMount{dbtTargetMount(false)},
	})
}

// parseExport adds the three containers of the parse-export leg in ctx: the
// export, which runs argv with dbt's target path in the scratch folder; the
// rehearsal, which runs argv again there with its whole debug log in one
// file; and the check, which reads that log and the cache. env
// (DBT_TARGET_SCHEMA for the candidate context) comes first on both dbt
// containers.
func (b *compilePodBuilder) parseExport(ctx compileleg.ParseContext, argv []string, env []corev1.EnvVar) {
	target := append(append([]corev1.EnvVar{}, env...), corev1.EnvVar{Name: "DBT_TARGET_PATH", Value: parseTargetPath(ctx)})
	b.dbt(compileleg.ParseContainer(ctx), argv, target)
	b.dbt(compileleg.RehearsalContainer(ctx), argv, append(append([]corev1.EnvVar{}, target...),
		corev1.EnvVar{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"},
		// No rollover: dbt would otherwise move the start of a long log, which
		// holds the markers the check reads, into dbt.log.1 at 10 MB.
		corev1.EnvVar{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "0"}))
	b.sidecar(corev1.Container{
		Name:    compileleg.CheckContainer(ctx),
		Command: []string{"python", "/parse_rehearsal_check.py"},
		Env: []corev1.EnvVar{
			{Name: "PARSE_CONTEXT", Value: string(ctx)},
			{Name: "PARSE_CACHE_PATH", Value: parseTargetPath(ctx) + "/" + partialParseFile},
			{Name: "PARSE_REHEARSAL_LOG", Value: dbtLogPath(compileleg.RehearsalContainer(ctx)) + "/" + dbtLogFile},
		},
		VolumeMounts: []corev1.VolumeMount{dbtTargetMount(true)},
	})
}

// dbtTargetMount mounts the scratch folder at /dbt-target, read-only when ro.
func dbtTargetMount(ro bool) corev1.VolumeMount {
	return corev1.VolumeMount{Name: dbtTargetVolume, MountPath: dbtTargetDir, ReadOnly: ro}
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
const compileManifestSegment = "/manifest.json"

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
