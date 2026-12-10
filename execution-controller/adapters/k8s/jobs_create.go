package k8s

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	validationmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/parsecache"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Annotation keys carrying the raw (unsanitized) release and node identity on
// a release leg's Job: labels are sanitized for Kubernetes (charset and the
// 63-character limit) and serve only selection, so the annotations keep the
// exact values the Job runs for.
const (
	annotationReleaseID = "continuo.dev/release-id"
	annotationNodeID    = "continuo.dev/node-id"
)

// The label keys that name the attempt a task's Job runs, on the Job and its
// pod: the task's id, the attempt's number and the run's id. The watch reads
// them back to tell which attempt, of which run, a Job runs.
const (
	LabelTaskID  = "task-id"
	LabelAttempt = "attempt"
	LabelRunID   = recipe.RunLabel
)

// CreateQueryJob builds and creates the K8s Job of one attempt of a task. A
// Job of the name that carries the same task-id and attempt labels was
// created by an earlier launch of this attempt and counts as created; one
// that carries others belongs to another task or attempt, and creating this
// attempt is refused as deploy.ErrJobNameCollision.
func (c *K8sClient) CreateQueryJob(ctx context.Context, params JobParams) error {
	adopted, err := c.adoptAttemptJob(ctx, params)
	if err != nil || adopted {
		return err
	}

	// Python-family nodes (python-node, python-csv) run the domain
	// repository's own image under the runtime harness's environment; every
	// other node type runs the team's dbt image under a resolved dbt command.
	// The Job metadata below is shared, so both kinds route through the
	// production lifecycle identically.
	var podSpec corev1.PodSpec
	if params.NodeType.IsPython() {
		podSpec, err = buildPythonPodSpec(params)
	} else {
		var argv []string
		argv, err = c.commands.NodeCommand(params.ProjectName, params.Operation, params.NodeType, params.TableName)
		if err == nil {
			podSpec, err = buildPodSpec(params, argv, c.commands.PartialParsePath(params.ProjectName))
		}
	}
	if err != nil {
		return fmt.Errorf("failed to build pod spec: %w", err)
	}

	backoffLimit := int32(0)
	jobLabels := queryJobLabels(params)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      params.JobName,
			Namespace: params.Namespace,
			Labels:    jobLabels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: c.finishedJobTTL(),
			ActiveDeadlineSeconds:   activeDeadline(params.ActiveDeadlineSeconds),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: jobLabels,
				},
				Spec: podSpec,
			},
		},
	}

	existed, err := c.createJob(ctx, job)
	if err != nil || !existed {
		return err
	}
	// A Job of the name appeared after the check above, so it is read and
	// judged like one that was there before. One that disappeared between the
	// refused creation and the read is a plain error, so the creation is tried
	// again.
	adopted, err = c.adoptAttemptJob(ctx, params)
	if err != nil {
		return err
	}
	if !adopted {
		return fmt.Errorf("job %s disappeared between its refused creation and the read of it", params.JobName)
	}
	return nil
}

// queryJobLabels returns the labels of the Job of one attempt of a task, and
// of its pod: the app selector every execution-controller Job carries, the
// attempt's task, number and run, and the node it runs. The runtime label
// tells a Python node's pod apart for operators.
func queryJobLabels(params JobParams) map[string]string {
	labels := map[string]string{
		"app":          "dbt-job",
		LabelTaskID:    params.TaskID,
		LabelAttempt:   strconv.Itoa(params.Attempt),
		LabelRunID:     params.RunID,
		"schedule":     params.ScheduleName,
		"table_name":   sanitizeK8sLabel(params.TableName),
		"schema_name":  params.SchemaName,
		"project_name": params.ProjectName,
	}
	if params.NodeType.IsPython() {
		labels["runtime"] = "python"
	}
	return labels
}

// adoptAttemptJob reports whether a Job of params' name exists for the same
// task and attempt, and returns deploy.ErrJobNameCollision when one exists for
// another.
func (c *K8sClient) adoptAttemptJob(ctx context.Context, params JobParams) (bool, error) {
	existing, err := c.clientset.BatchV1().Jobs(params.Namespace).Get(ctx, params.JobName, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to check if job exists: %w", err)
	}
	if existing.Labels[LabelTaskID] != params.TaskID || existing.Labels[LabelAttempt] != strconv.Itoa(params.Attempt) {
		return false, fmt.Errorf("%w: Job %s carries task %q attempt %q, not task %s attempt %d",
			errors.Join(deploy.ErrJobNameCollision, events.ErrPermanent), params.JobName,
			existing.Labels[LabelTaskID], existing.Labels[LabelAttempt], params.TaskID, params.Attempt)
	}
	c.logger.Info("K8s job of the attempt already exists; adopting it",
		"namespace", params.Namespace, "job_name", params.JobName, "attempt", params.Attempt)
	return true, nil
}

// activeDeadline is a Job's activeDeadlineSeconds: nil, no deadline, when
// seconds is not positive.
func activeDeadline(seconds int64) *int64 {
	if seconds <= 0 {
		return nil
	}
	return &seconds
}

// ValidationJobParams represents the parameters needed to create a
// mode=validation K8s Job. It mirrors JobParams for the production fields a
// validation node still needs and adds the validation-only fields (release/node
// identity, candidate schema, candidate artifact URI).
type ValidationJobParams struct {
	JobName     string
	ReleaseID   string
	NodeID      string
	ProjectName string
	SchemaName  string
	TableName   string
	NodeType    pkg_model.NodeType
	ImageTag    string
	// ImageDigest is the digest of the team image, when the release named
	// one; a compile or seed-build Job runs the team image by it.
	ImageDigest string

	// ValidationOp selects the runner operation, a value of the validation_op
	// vocabulary (pkg/domain/model.ValidationOp): build_from_sql,
	// build_from_columns, check_binds or build_from_prod. ProdSchema is the
	// source schema for build_from_prod. Both are set per node by
	// release-controller; an empty op runs build_from_sql.
	ValidationOp string
	ProdSchema   string

	CandidateSchema      string
	CandidateArtifactURI string
	// CandidateTables are the [schema, relation] pairs of the node's upstream
	// tables the release check built in the candidate schema; the validation
	// runtime points each of them at the candidate schema in the node's SQL.
	CandidateTables [][2]string

	// ManifestS3URI is the S3 destination where the compile Job uploads the
	// compiled manifest.json. Populated only for mode=compile Jobs.
	ManifestS3URI string

	// ParseProdS3URI / ParseCandidateS3URI are the S3 destinations for the
	// compile Job's exported partial-parse artifacts. Empty (older
	// compile.requested messages without candidate_schema) disables the
	// parse-export leg for this release.
	ParseProdS3URI      string
	ParseCandidateS3URI string

	// SourceOverlayURI locates the source-overlay tarball a fix's
	// release check lays over a staged copy of the team project before dbt
	// runs. Populated only for mode=compile and mode=seed_build dispatches of
	// a fix's release check.
	SourceOverlayURI string

	// DependentsCheck is the check a seed-build pod runs against the seed's
	// production table in an init container after every other one; the pod
	// always runs it in report mode. Populated only for mode=seed_build.
	DependentsCheck *seedreload.DependentsCheck

	// ActiveDeadlineSeconds is how long Kubernetes lets the leg's Job run,
	// counted from the Job's start.
	ActiveDeadlineSeconds int64

	Namespace string
}

// CreateValidationJob builds and creates a mode=validation K8s Job
// (idempotent by job name). The Job carries app=dbt-job so the Job watch
// observes it, plus the mode=validation label naming its leg for operators;
// the observer routes its result by the deployment row's mode.
// release-id/node-id are stored twice: as sanitized labels (for
// selection/observability) and as raw annotations (the raw identity).
func (c *K8sClient) CreateValidationJob(ctx context.Context, params ValidationJobParams) error {
	exists, err := c.JobExists(ctx, params.Namespace, params.JobName)
	if err != nil {
		return err
	}
	if exists {
		c.logger.Info("Validation K8s job already exists, skipping creation",
			"namespace", params.Namespace,
			"job_name", params.JobName,
		)
		return nil
	}

	podSpec, err := buildValidationPodSpec(params)
	if err != nil {
		return fmt.Errorf("failed to build validation pod spec: %w", err)
	}

	backoffLimit := int32(0)
	labels := map[string]string{
		"app":          "dbt-job",
		"mode":         string(validationmodel.ModeValidation),
		"release-id":   sanitizeK8sLabel(params.ReleaseID),
		"node-id":      sanitizeK8sLabel(params.NodeID),
		"project_name": params.ProjectName,
		"schema_name":  params.SchemaName,
		"table_name":   sanitizeK8sLabel(params.TableName),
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

// buildValidationPodSpec constructs the PodSpec for a validation node job.
//
// Validation runs the external continuo-python-runtime-<engine> image (PostgreSQL and
// Trino today) that bakes one engine adapter — never the per-project team image. The
// SRE selects the engine at deploy time (Helm/compose) via VALIDATION_IMAGE; the
// execution-controller runs it with an explicit command (ValidationCommand), because the image's
// default command runs the python-node harness rather than the validation runner.
// The warehouse connection is not injected inline: the operator-owned
// Secret named by VALIDATION_WAREHOUSE_SECRET is attached to the container via
// envFrom, so the warehouse credentials are owned by the operator and separate from
// execution-controller's own DB. The dbt-running team containers attach this same Secret —
// it is the single warehouse connection for validation and dbt jobs alike.
//
// build_from_sql and check_binds nodes read the node's compiled SQL, as its
// project's compile Job stored it, from CANDIDATE_SQL_PATH; build_from_columns
// (Python) nodes read their validation spec from CANDIDATE_SPEC_PATH. The
// candidate-fetch init container (the s3-sidecar image) stages the file in the
// candidate folder, so the runtime container holds no storage keys for it, and
// CANDIDATE_TABLES tells the runtime which upstream tables to point at the
// candidate schema (stagedValidationPodSpec). build_from_prod nodes read no file:
// they stay single-container with no storage keys.
func buildValidationPodSpec(p ValidationJobParams) (corev1.PodSpec, error) {
	image, err := validationImage("node " + p.NodeID)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	// The validation container's warehouse credentials come from an operator-owned
	// Secret (envFrom), not inline env. Without it validation cannot connect, so
	// fail the node permanently with an actionable reason rather than launch a pod
	// that can only error.
	whFrom, err := warehouseSecretEnvFrom("node " + p.NodeID)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	op := pkg_model.ValidationOp(p.ValidationOp)
	if op == "" {
		op = pkg_model.ValidationOpBuildFromSQL
	}

	// Env common to both validation ops.
	mainEnv := []corev1.EnvVar{
		{Name: "RELEASE_ID", Value: p.ReleaseID},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "PROJECT_NAME", Value: p.ProjectName},
		{Name: "SCHEMA", Value: p.SchemaName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "JOB_NAME", Value: p.JobName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
		{Name: "VALIDATION_OP", Value: string(op)},
		{Name: "PROD_SCHEMA", Value: p.ProdSchema},
	}

	mainContainer := corev1.Container{
		Name:            "dbt-job",
		Image:           image,
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         validationmodel.ValidationCommand(p.NodeType, p.TableName),
		Env:             mainEnv,
		// Warehouse connection is operator-owned: the whole Secret lands as env.
		EnvFrom: whFrom,
	}
	mainContainer.SecurityContext = nonrootProfile()

	switch op {
	case pkg_model.ValidationOpBuildFromProd:
		// No candidate SQL, no S3, single container.
		return validationPodSpec(mainContainer), nil

	case pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds:
		// The node's compiled SQL, as dbt wrote it, is staged in the candidate
		// folder; the runtime points each table of CANDIDATE_TABLES at the
		// candidate schema and runs it: build_from_sql builds it WITH NO DATA,
		// check_binds (a dbt test's bind check) only EXPLAINs it. Changed models,
		// snapshots and tests always carry an artifact; nodes without one
		// (unchanged upstreams, seeds) use build_from_prod.
		if p.CandidateArtifactURI == "" {
			return corev1.PodSpec{}, fmt.Errorf("%w: candidate_artifact_uri missing from %s validation job params for node %s: "+
				"the release's topology does not say where the node's compiled SQL is; submit the release again",
				events.ErrPermanent, op, p.NodeID)
		}
		return stagedValidationPodSpec(mainContainer, p, "CANDIDATE_SQL_PATH", candidateCompiledSQL)

	case pkg_model.ValidationOpBuildFromColumns:
		// Python nodes: the node's validation spec (declared reads and output
		// columns) is staged in the candidate folder; the runtime points each
		// read at the candidate schema, bind-checks it and creates the empty
		// typed table. A python-csv node's runtime also reads its CSV file's
		// header, so its container alone keeps the storage keys.
		if p.CandidateArtifactURI == "" {
			return corev1.PodSpec{}, fmt.Errorf("%w: candidate_artifact_uri missing from build_from_columns validation job params for node %s",
				events.ErrPermanent, p.NodeID)
		}
		if p.NodeType == pkg_model.NodeTypePythonCsv {
			mainContainer.Env = append(mainContainer.Env, s3CredEnvVars()...)
		}
		return stagedValidationPodSpec(mainContainer, p, "CANDIDATE_SPEC_PATH", candidateSpec)

	default:
		return corev1.PodSpec{}, fmt.Errorf("%w: unknown validation_op %q for node %s",
			events.ErrPermanent, op, p.NodeID)
	}
}

// The candidate folder of a validation Job: an emptyDir the candidate-fetch
// init container writes the node's file into and the runtime container reads,
// read-only.
const (
	candidateVolume      = "candidate"
	candidateDir         = "/candidate"
	candidateCompiledSQL = candidateDir + "/compiled.sql"
	candidateSpec        = candidateDir + "/spec.json"
)

// stagedValidationPodSpec is the pod spec of a validation Job whose runtime
// reads a staged file: the candidate-fetch init container (the s3-sidecar image,
// with the storage keys) downloads p.CandidateArtifactURI to path, and the main
// container gets path as pathEnv and the node's table list as CANDIDATE_TABLES.
func stagedValidationPodSpec(main corev1.Container, p ValidationJobParams, pathEnv, path string) (corev1.PodSpec, error) {
	tables := p.CandidateTables
	if tables == nil {
		tables = [][2]string{}
	}
	tablesJSON, err := json.Marshal(tables)
	if err != nil {
		return corev1.PodSpec{}, fmt.Errorf("%w: encode the candidate tables of node %s: %w", events.ErrPermanent, p.NodeID, err)
	}
	main.Env = append(main.Env,
		corev1.EnvVar{Name: pathEnv, Value: path},
		corev1.EnvVar{Name: "CANDIDATE_TABLES", Value: string(tablesJSON)},
	)
	main.VolumeMounts = append(main.VolumeMounts, corev1.VolumeMount{Name: candidateVolume, MountPath: candidateDir, ReadOnly: true})
	spec := jobPodSpec()
	spec.Containers = []corev1.Container{main}
	spec.InitContainers = []corev1.Container{{
		Name:            "candidate-fetch",
		Image:           s3SidecarImage(),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{"python", "/candidate_fetcher.py"},
		Env: append([]corev1.EnvVar{
			{Name: "CANDIDATE_OBJECT_URI", Value: p.CandidateArtifactURI},
			{Name: "CANDIDATE_DEST", Value: path},
		}, s3CredEnvVars()...),
		VolumeMounts:    []corev1.VolumeMount{{Name: candidateVolume, MountPath: candidateDir}},
		SecurityContext: nonrootProfile(),
	}}
	spec.Volumes = append(spec.Volumes, emptyDirVolume(candidateVolume))
	withTmps(&spec)
	return spec, nil
}

// validationPodSpec is the pod spec of a validation Job: its one container.
func validationPodSpec(main corev1.Container) corev1.PodSpec {
	spec := jobPodSpec()
	spec.Containers = []corev1.Container{main}
	withTmps(&spec)
	return spec
}

// CreateSeedBuildJob builds and creates a mode=seed_build K8s Job (idempotent
// by job name). The Job uses the team image (same as production) and runs
// `dbt seed --select <TableName>`, materializing into the candidate schema via
// DBT_TARGET_SCHEMA so the generate_schema_name macro routes the output there.
// The mode=seed_build label names its leg for operators; the observer routes
// its result by the deployment row's mode.
func (c *K8sClient) CreateSeedBuildJob(ctx context.Context, params ValidationJobParams) error {
	exists, err := c.JobExists(ctx, params.Namespace, params.JobName)
	if err != nil {
		return err
	}
	if exists {
		c.logger.Info("Seed-build K8s job already exists, skipping creation",
			"namespace", params.Namespace,
			"job_name", params.JobName,
		)
		return nil
	}

	podSpec, err := buildSeedBuildPodSpec(params,
		c.commands.SeedBuildCommand(params.ProjectName, params.TableName, params.CandidateSchema),
		c.commands.PartialParsePath(params.ProjectName))
	if err != nil {
		return fmt.Errorf("failed to build seed-build pod spec: %w", err)
	}

	backoffLimit := int32(0)
	labels := map[string]string{
		"app":          "dbt-job",
		"mode":         string(validationmodel.ModeSeedBuild),
		"release-id":   sanitizeK8sLabel(params.ReleaseID),
		"node-id":      sanitizeK8sLabel(params.NodeID),
		"project_name": params.ProjectName,
		"schema_name":  params.SchemaName,
		"table_name":   sanitizeK8sLabel(params.TableName),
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

// buildSeedBuildPodSpec constructs the PodSpec for a seed-build Job.
// It mirrors buildPodSpec (production team image + warehouse-Secret envFrom +
// SCHEMA/TABLE_NAME env) and adds DBT_TARGET_SCHEMA=<CandidateSchema> so the
// generate_schema_name macro materializes the seed into the candidate schema.
// ImageTag must be non-empty — the team image must be explicitly versioned.
// When p.SourceOverlayURI is non-empty (a fix's release
// check), an "overlay" initContainer using the s3-sidecar image fetches
// the proposed source files into /shared/overlay and writes the paths the fix
// removes, when it removes any, to /shared/overlay-delete-paths
// (OVERLAY_DELETE_LIST); the pod gets a writable workdir emptyDir, and the team
// container runs its command through continuo-dbt (overlayCommand), as one
// plain command, so `dbt seed` loads the proposed CSV from a copy of the
// project with the overlay laid over it and the listed paths removed, rather
// than the checked-in one; the continuo-dbt-setup init container
// (withContinuoDbt) copies the program from continuo's own image first.
// The team container writes only into scratch folders (withDbtScratch): its
// target folder at the directory of the project's partial_parse.msgpack
// (partialParsePath), or, under an overlay, the target folder of continuo-dbt's
// copy, and its log folder. When S3_BUCKET is set, the pod also gets a
// hydrate-parse-cache initContainer that pre-seeds the target folder with the
// candidate-context partial-parse artifact (see parseCacheInitContainer).
// When p.DependentsCheck is set, the "dependents-check" initContainer runs last,
// against the seed's production relation, in report mode whatever mode the
// request names: the leg's result never depends on the check's findings, as
// the runner exits 0 in report mode by itself, and only a crash below the
// runner fails the leg.
func buildSeedBuildPodSpec(p ValidationJobParams, command []string, partialParsePath string) (corev1.PodSpec, error) {
	if p.ImageTag == "" {
		return corev1.PodSpec{}, fmt.Errorf("%w: image_tag missing from seed-build job params for project %s",
			events.ErrPermanent, p.ProjectName)
	}

	image, err := dbtTeamImage(p.ProjectName, p.ImageTag, p.ImageDigest)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	envVars := []corev1.EnvVar{
		{Name: "RELEASE_ID", Value: p.ReleaseID},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "PROJECT_NAME", Value: p.ProjectName},
		{Name: "SCHEMA", Value: p.SchemaName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "JOB_NAME", Value: p.JobName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
	}
	whFrom, err := warehouseSecretEnvFrom("seed-build job " + p.JobName)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	spec := jobPodSpec()
	spec.Containers = []corev1.Container{{
		Name:            "dbt-job",
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         command,
		Env:             envVars,
		EnvFrom:         whFrom,
		SecurityContext: baseProfile(),
	}}
	withDbtScratch(&spec, partialParsePath)

	if p.SourceOverlayURI != "" {
		// A fix's release check: the overlay fetcher lays
		// the proposed files into /shared/overlay and writes the paths the fix
		// removes to /shared/overlay-delete-paths, and continuo-dbt copies the
		// project into the team container's workdir, lays the files over the
		// copy, removes the listed paths from it, and seeds from there, so a
		// proposed seed CSV is what gets loaded.
		mount := sharedVolumeMount()
		teamContainer := spec.Containers[0].Name
		spec.InitContainers = append(spec.InitContainers, corev1.Container{
			Name:            "overlay",
			Image:           s3SidecarImage(),
			ImagePullPolicy: validationImagePullPolicy(),
			Command:         []string{"python", "/overlay_fetcher.py"},
			Env: append([]corev1.EnvVar{
				{Name: "SOURCE_OVERLAY_URI", Value: p.SourceOverlayURI},
				{Name: "OVERLAY_DEST", Value: overlayDir},
				{Name: "OVERLAY_DELETE_LIST", Value: overlayDeleteList},
			}, s3CredEnvVars()...),
			VolumeMounts:    []corev1.VolumeMount{mount},
			SecurityContext: nonrootProfile(),
		})
		spec.Volumes = append(spec.Volumes, sharedEmptyDirVolume(), workdirVolume(teamContainer))
		spec.Containers[0].VolumeMounts = append(spec.Containers[0].VolumeMounts,
			mount, workdirVolumeMount(teamContainer))
		spec.Containers[0].Command = overlayCommand(overlayWorkDir, command)
		setEnv(&spec.Containers[0], "DBT_TARGET_PATH", targetPath(overlayWorkDir, partialParsePath))
		withContinuoDbt(&spec, teamContainer)
	}

	if bucket := os.Getenv("S3_BUCKET"); bucket != "" {
		// The cache is hydrated into the directory the team's dbt reads it from
		// inside the image. Under a source overlay continuo-dbt's copy runs after
		// this initContainer and copies that directory along with the rest of
		// the project, so the hydrated artifact reaches the workdir too.
		spec.InitContainers = append(spec.InitContainers,
			parseCacheInitContainer(artifacts.ParseCacheCandidateURI(bucket, p.ProjectName, p.ReleaseID)))
	}

	if p.DependentsCheck != nil {
		report := *p.DependentsCheck
		report.Mode = seedreload.ReportMode
		dependentsCheck, err := dependentsCheckInitContainer(report, p.NodeID)
		if err != nil {
			return corev1.PodSpec{}, err
		}
		spec.InitContainers = append(spec.InitContainers, dependentsCheck)
	}

	withTmps(&spec)
	return spec, nil
}

// compileProjectDirFlag is the dbt option naming the project an invocation
// reads; dbt defines no short alias for it.
const compileProjectDirFlag = "--project-dir"

// commandProjectDir returns the --project-dir argv names ("--project-dir DIR"
// or "--project-dir=DIR", the last one winning, as in dbt), and set false when
// argv names none.
func commandProjectDir(argv []string) (dir string, set bool) {
	for i := 0; i < len(argv); i++ {
		if value, ok := strings.CutPrefix(argv[i], compileProjectDirFlag+"="); ok {
			dir, set = value, true
			continue
		}
		if argv[i] == compileProjectDirFlag && i+1 < len(argv) {
			dir, set = argv[i+1], true
			i++
		}
	}
	return dir, set
}

// commandNamesFlag reports whether argv names flag, as "flag VALUE" or
// "flag=VALUE".
func commandNamesFlag(argv []string, flag string) bool {
	for _, a := range argv {
		if a == flag || strings.HasPrefix(a, flag+"=") {
			return true
		}
	}
	return false
}

// buildPodSpec constructs the PodSpec for the Job of one dbt attempt.
// The warehouse connection arrives via envFrom of the operator-owned Secret named
// by VALIDATION_WAREHOUSE_SECRET; the team image's dbt profile reads the Secret's
// engine-native keys (POSTGRES_*, TRINO_*, ...).
// Returns an error if ImageTag is empty — content-addressed tags must be explicit;
// falling back to "latest" is intentionally refused.
// The team container writes only into scratch folders (withDbtScratch): its
// target folder at the directory of the project's partial_parse.msgpack
// (partialParsePath) and its log folder. When S3_BUCKET is set, the pod also
// gets a hydrate-parse-cache initContainer that pre-seeds the target folder
// with the prod-context partial-parse artifact (see parseCacheInitContainer).
// When params carries a DependentsCheck, its init container (see
// dependentsCheckInitContainer) runs last, after the hydrate. When params
// overrides the seed's full refresh setting or is marked for the seed load
// macro, the team container runs command through continuo-dbt
// (withSeedMacros).
func buildPodSpec(params JobParams, command []string, partialParsePath string) (corev1.PodSpec, error) {
	return dbtPodSpec(params, command, partialParsePath, true)
}

// dbtPodSpec is buildPodSpec, with the hydrate-parse-cache init container
// only when hydrate is true: the recipe of a dbt task the worker follows
// (Deployer.TaskRecipe) leaves it out and names the parse cache as an input,
// which the worker's stage-in step stages.
func dbtPodSpec(params JobParams, command []string, partialParsePath string, hydrate bool) (corev1.PodSpec, error) {
	if params.ImageTag == "" {
		return corev1.PodSpec{}, fmt.Errorf("%w: image_tag missing from job params for project %s",
			events.ErrPermanent, params.ProjectName)
	}

	image, err := dbtTeamImage(params.ProjectName, params.ImageTag, params.ImageDigest)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	envVars := []corev1.EnvVar{
		{Name: "TASK_ID", Value: params.TaskID},
		{Name: "TASK_ATTEMPT", Value: strconv.Itoa(params.Attempt)},
		{Name: "SCHEDULE_ID", Value: params.RunID},
		{Name: "SCHEDULE_NAME", Value: params.ScheduleName},
		{Name: "PROJECT_NAME", Value: params.ProjectName},
		{Name: "SCHEMA", Value: params.SchemaName},
		{Name: "TABLE_NAME", Value: params.TableName},
		{Name: "JOB_NAME", Value: params.JobName},
	}
	whFrom, err := warehouseSecretEnvFrom("dbt job " + params.JobName)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	spec := jobPodSpec()
	spec.Containers = []corev1.Container{{
		Name:            "dbt-job",
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         command,
		Env:             envVars,
		EnvFrom:         whFrom,
		SecurityContext: baseProfile(),
	}}
	withDbtScratch(&spec, partialParsePath)

	if bucket := os.Getenv("S3_BUCKET"); bucket != "" && hydrate {
		spec.InitContainers = append(spec.InitContainers,
			parseCacheInitContainer(artifacts.ParseCacheProdURI(bucket, params.ProjectName, params.ImageTag, params.ImageDigest)))
	}

	if params.OverridesFullRefreshSetting || params.SeedLoadMacro {
		macros := seedMacros{seedLoad: params.SeedLoadMacro}
		if params.OverridesFullRefreshSetting {
			if params.DependentsCheck == nil {
				return corev1.PodSpec{}, fmt.Errorf("%w: job %s overrides the seed's full refresh setting without a dependents check naming its relation",
					events.ErrPermanent, params.JobName)
			}
			macros.fullRefreshRelation = params.DependentsCheck.Relation
		}
		projectDir, err := seedCommandProjectDir(params, command)
		if err != nil {
			return corev1.PodSpec{}, err
		}
		withSeedMacros(&spec, command, projectDir, macros, partialParsePath)
	}

	// The dependents check runs after every other init container, so the gap
	// between the check and dbt's drop of the seed's table stays short.
	if params.DependentsCheck != nil {
		dependentsCheck, err := dependentsCheckInitContainer(*params.DependentsCheck, strings.ToLower(params.SchemaName+"."+params.TableName))
		if err != nil {
			return corev1.PodSpec{}, err
		}
		spec.InitContainers = append(spec.InitContainers, dependentsCheck)
	}

	withTmps(&spec)
	return spec, nil
}

// seedCommandProjectDir returns the relative --project-dir of command, the seed
// command of a load that continuo-dbt adds macros to (empty when it names
// none), or a permanent error for a command continuo-dbt cannot honour: one
// that names an absolute --project-dir, or one outside the image's working
// directory, loads a project the copy holding the macros does not replace, and
// one that names --no-write-json or its own --target-path leaves no run
// results where continuo-dbt reads them.
func seedCommandProjectDir(params JobParams, command []string) (string, error) {
	what := "loads its seed with the seed load macro"
	if params.OverridesFullRefreshSetting {
		what = "overrides the seed's full refresh setting"
	}
	projectDir, _ := commandProjectDir(command)
	switch cleaned := path.Clean(projectDir); {
	case path.IsAbs(projectDir):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --project-dir %s, "+
			"an absolute path the copy of the project that holds continuo's macros does not replace; give the seed command a relative --project-dir or none",
			events.ErrPermanent, params.JobName, what, projectDir)
	case cleaned == ".." || strings.HasPrefix(cleaned, "../"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --project-dir %s, "+
			"outside the image's working directory, which is the only directory copied with continuo's macros; give the seed command a --project-dir inside it or none",
			events.ErrPermanent, params.JobName, what, projectDir)
	case commandNamesFlag(command, "--no-write-json"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --no-write-json, "+
			"so dbt would write no run results to check how the load ended; remove --no-write-json from the seed command",
			events.ErrPermanent, params.JobName, what)
	case commandNamesFlag(command, "--target-path"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --target-path, "+
			"which sends dbt's run results where continuo-dbt cannot read them to check how the load ended; remove --target-path from the seed command",
			events.ErrPermanent, params.JobName, what)
	}
	return projectDir, nil
}

// pythonKindEnv is the env each python node type adds to its run pod on top of
// NODE_ID, TABLE_NAME, TARGET_SCHEMA and TASK_ATTEMPT. A python-csv harness
// fetches its own source, so it receives the S3 credential env regardless of
// the uri scheme; execution-controller knows only the node type and never parses the
// contract's uri.
var pythonKindEnv = map[pkg_model.NodeType]func() []corev1.EnvVar{
	pkg_model.NodeTypePythonNode: func() []corev1.EnvVar { return nil },
	pkg_model.NodeTypePythonCsv:  s3CredEnvVars,
	pkg_model.NodeTypePythonApi:  func() []corev1.EnvVar { return nil },
}

// pythonJobContainer is the name of a Python node's container, the only one of
// its run pod.
const pythonJobContainer = "python-job"

// pythonRunCommand is the command of a Python node's container: the
// continuo-python-runtime harness's run, which every image built on that
// runtime holds.
var pythonRunCommand = []string{"continuo-runtime", "run"}

// buildPythonPodSpec constructs the PodSpec for a python-node run Job.
//
// The pod is a single container running the node's own image: the release's
// image_tag is a complete registry reference, built by the domain repository
// FROM the engine-matched continuo-python-runtime base, whose CLI,
// continuo-runtime, is the harness that selects the node from the contract
// files baked inside the image. The container runs that harness by name,
// pythonRunCommand, rather than relying on the image's own start command, so
// the command is the same whatever the image declares. execution-controller
// resolves no dbt command dialect.
//
// The environment is four variables: the three the harness requires,
// NODE_ID (whose trailing schema.table segments select the node), TABLE_NAME
// and TARGET_SCHEMA, and TASK_ATTEMPT, the attempt of the task the pod runs,
// which the harness does not read. A fifth, CONTENT_HASH, is added when the
// dispatch carries the node's content hash: the harness recomputes the hash
// of the image's contract and refuses to run on a mismatch. The variables
// deliberately differ from the dbt Job
// env — the harness recognizes no SCHEMA/DBT_TARGET_SCHEMA fallback — and
// CONTRACT_DIR and APP_ROOT are left to the image, which declares its own
// layout. The warehouse connection arrives via envFrom of the same
// operator-owned Secret dbt Jobs attach; its engine-native keys are what the
// image's baked runtime adapter reads.
//
// None of the dbt Job's pod plumbing applies: no parse-cache hydrate
// initContainer and no shared volume. A domain image never receives S3
// credentials — its contract files travel inside the image itself — except a
// python-csv node, whose harness fetches its own source and so gets the same
// four S3 credential env vars the validation pods use, after the others,
// since its two keys are read from the Job storage Secret by key. Which env
// each python kind gets on top of the normative variables is declared in
// pythonKindEnv.
func buildPythonPodSpec(p JobParams) (corev1.PodSpec, error) {
	switch p.Operation {
	case pkg_model.OperationRun, pkg_model.OperationBuild:
		// build materializes and tests in one step; a python node declares no
		// tests, so it reduces to the same dispatch as run.
	default:
		return corev1.PodSpec{}, fmt.Errorf("%w: operation %q is not supported for python node %s.%s",
			events.ErrPermanent, p.Operation, p.SchemaName, p.TableName)
	}

	if p.ImageTag == "" {
		return corev1.PodSpec{}, fmt.Errorf("%w: image_tag missing from job params for python node %s.%s",
			events.ErrPermanent, p.SchemaName, p.TableName)
	}
	if !pythonImageHasExplicitTag(p.ImageTag) {
		return corev1.PodSpec{}, fmt.Errorf("%w: image_tag %q for python node %s.%s carries no explicit tag or digest",
			events.ErrPermanent, p.ImageTag, p.SchemaName, p.TableName)
	}

	image, err := pythonTeamImage(p.ImageTag, p.ImageDigest)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	whFrom, err := warehouseSecretEnvFrom("python job " + p.JobName)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	envFrom, err := withAPISecret(p, whFrom)
	if err != nil {
		return corev1.PodSpec{}, err
	}

	env := []corev1.EnvVar{
		// NODE_ID is built from SchemaName/TableName, not p.NodeID (the
		// lowercase-normalized unique_id used elsewhere in this file), and
		// must stay that way: continuo-python-runtime's select_node matches
		// these trailing segments case-sensitively against the schema/table
		// declared in the contract files baked into the image. Switching this to
		// p.NodeID would silently fail to select the node for any contract
		// that declares mixed- or upper-case names, breaking every
		// production python Job for that node.
		{Name: "NODE_ID", Value: p.SchemaName + "." + p.TableName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "TARGET_SCHEMA", Value: p.SchemaName},
		{Name: "TASK_ATTEMPT", Value: strconv.Itoa(p.Attempt)},
	}
	kindEnv, ok := pythonKindEnv[p.NodeType]
	if !ok {
		return corev1.PodSpec{}, fmt.Errorf("%w: no pod env declared for python node type %q (%s.%s)",
			events.ErrPermanent, p.NodeType, p.SchemaName, p.TableName)
	}
	if p.ContentHash != "" {
		env = append(env, corev1.EnvVar{Name: "CONTENT_HASH", Value: p.ContentHash})
	}
	env = append(env, kindEnv()...)

	spec := jobPodSpec()
	spec.Containers = []corev1.Container{{
		Name:            pythonJobContainer,
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Command:         pythonRunCommand,
		Env:             env,
		EnvFrom:         envFrom,
		SecurityContext: baseProfileWritableRoot(),
	}}
	withTmps(&spec)
	return spec, nil
}

// withAPISecret prepends the node's continuo-api-* Secret to the warehouse
// envFrom. Kubernetes resolves a key present in several envFrom sources to the
// LAST one, so listing the warehouse Secret last keeps an API Secret from
// overriding warehouse credentials; explicit Env (NODE_ID, ...) beats both.
// The reference is not optional: a missing Secret leaves the pod in
// CreateContainerConfigError, which the observer fails as missing_config
// (JobObservation.StartError).
func withAPISecret(p JobParams, warehouse []corev1.EnvFromSource) ([]corev1.EnvFromSource, error) {
	if err := pkg_model.ValidateNodeSecretRef(p.NodeType, p.SecretRef); err != nil {
		return nil, fmt.Errorf("%w: %s.%s: %v", events.ErrPermanent, p.SchemaName, p.TableName, err)
	}
	if p.SecretRef == "" {
		return warehouse, nil
	}
	api := corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: p.SecretRef},
	}}
	return append([]corev1.EnvFromSource{api}, warehouse...), nil
}

// pythonImageHasExplicitTag reports whether ref names an explicit tag or
// digest. A reference without one resolves to :latest implicitly, which makes
// the code that actually ran unidentifiable from the release that promoted it.
// The tag separator is searched only in the final path segment, so the port in
// a registry host ("registry.local:5000/name") is not mistaken for one.
func pythonImageHasExplicitTag(ref string) bool {
	if strings.Contains(ref, "@") {
		return true
	}
	lastSegment := ref
	if i := strings.LastIndex(ref, "/"); i >= 0 {
		lastSegment = ref[i+1:]
	}
	return strings.Contains(lastSegment, ":")
}

// s3SidecarImage resolves the non-dbt S3 I/O sidecar image used by the
// compile leg (manifest upload). The
// S3_SIDECAR_IMAGE env overrides verbatim; otherwise default to s3-sidecar:latest,
// DOCKERHUB_USERNAME-prefixed when set.
func s3SidecarImage() string {
	img := os.Getenv("S3_SIDECAR_IMAGE")
	if img == "" {
		img = "s3-sidecar:latest"
		if user := os.Getenv("DOCKERHUB_USERNAME"); user != "" {
			img = user + "/" + img
		}
	}
	return img
}

// jobPodSpec returns the start of every Job pod spec the adapter builds: a pod
// that never restarts, runs under the Job ServiceAccount (JOB_SERVICE_ACCOUNT,
// which config.Load requires; the chart, compose and the e2e manifests create
// it with no permissions) with no Kubernetes token mounted, and carries the
// pod-level part of Kubernetes' Restricted settings: the RuntimeDefault
// seccomp profile and a user that is not root. Each container then carries
// the Restricted settings itself, through its profile (nonrootProfile,
// baseProfile or baseProfileWritableRoot), and never sets its working folder,
// so it starts in the one its image names.
func jobPodSpec() corev1.PodSpec {
	noToken, nonRoot := false, true
	return corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		ServiceAccountName:           os.Getenv("JOB_SERVICE_ACCOUNT"),
		AutomountServiceAccountToken: &noToken,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot:   &nonRoot,
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
}

// restrictedSecurityContext returns Kubernetes' Restricted settings for one
// container: every capability dropped, no privilege escalation, the
// RuntimeDefault seccomp profile and a user that is not root (runAsNonRoot,
// which the kubelet checks against the user the container runs as).
func restrictedSecurityContext() *corev1.SecurityContext {
	no, yes := false, true
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &no,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		RunAsNonRoot:             &yes,
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// nonrootUID is the user continuo's own images run as. It is a cross-repo
// contract, not a locally observed fact: the s3-sidecar and continuo-dbt
// images are built in this repository, but continuo-python-runtime-<engine>
// is built and released from github.com/carolsimone/continuo-python-runtime,
// so this uid tracks that repository's `useradd --uid` and a change there
// needs a coordinated change here.
const nonrootUID = int64(65532)

// nonrootProfile is the security profile of a container of one of continuo's
// own images (continuo-python-runtime-<engine>, s3-sidecar, continuo-dbt):
// the Restricted settings, user 65532 and a read-only root filesystem, since
// each writes only into the pod's volumes and its termination message.
func nonrootProfile() *corev1.SecurityContext {
	sc := restrictedSecurityContext()
	uid, readOnly := nonrootUID, true
	sc.RunAsUser = &uid
	sc.ReadOnlyRootFilesystem = &readOnly
	return sc
}

// baseProfile is the security profile of a team-image container that has a
// scratch folder for every place it writes (a dbt container's target and log
// folders, the compile extras' shared folder): the Restricted settings and a
// read-only root filesystem, as the user the image names. That user must be a
// number other than 0: the kubelet refuses to start an image whose user is a
// name, which it cannot check is not root, or root, and the attempt fails
// image_user.
func baseProfile() *corev1.SecurityContext {
	sc := baseProfileWritableRoot()
	readOnly := true
	sc.ReadOnlyRootFilesystem = &readOnly
	return sc
}

// baseProfileWritableRoot is baseProfile with a writable root filesystem, for
// a team-image container whose code writes where it chooses: a Python node's.
func baseProfileWritableRoot() *corev1.SecurityContext {
	return restrictedSecurityContext()
}

// setEnv sets name to value in c's environment, replacing the value it holds.
func setEnv(c *corev1.Container, name, value string) {
	for i := range c.Env {
		if c.Env[i].Name == name {
			c.Env[i].Value, c.Env[i].ValueFrom = value, nil
			return
		}
	}
	c.Env = append(c.Env, corev1.EnvVar{Name: name, Value: value})
}

// s3CredEnvVars returns the S3 environment of a Job container: the endpoint
// and region as values and, when JOB_S3_SECRET_NAME names a Secret, the access
// key pair as references to that Secret's keys (JOB_S3_ACCESS_KEY_ID_KEY and
// JOB_S3_SECRET_ACCESS_KEY_KEY, defaulting to the variable names). A Job
// object never holds a key as a value; without a Job Secret the container
// carries no key and the SDK's default credential chain applies. S3_BUCKET is
// intentionally omitted: both the compile uploader and the validation runner
// parse the bucket from their respective URI parameters and never read
// S3_BUCKET.
func s3CredEnvVars() []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "S3_ENDPOINT_URL", Value: os.Getenv("S3_ENDPOINT_URL")},
		{Name: "AWS_DEFAULT_REGION", Value: os.Getenv("AWS_DEFAULT_REGION")},
	}
	secret := os.Getenv("JOB_S3_SECRET_NAME")
	if secret == "" {
		return env
	}
	return append(env,
		jobS3SecretEnv("AWS_ACCESS_KEY_ID", secret, pkgconfig.EnvOrDefault("JOB_S3_ACCESS_KEY_ID_KEY", "AWS_ACCESS_KEY_ID")),
		jobS3SecretEnv("AWS_SECRET_ACCESS_KEY", secret, pkgconfig.EnvOrDefault("JOB_S3_SECRET_ACCESS_KEY_KEY", "AWS_SECRET_ACCESS_KEY")),
	)
}

// jobS3SecretEnv is the env var name read from key of the Secret secret.
func jobS3SecretEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{
		SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: secret},
			Key:                  key,
		},
	}}
}

// warehouseSecretEnvFrom returns the envFrom source that attaches the
// operator-owned warehouse Secret (named by VALIDATION_WAREHOUSE_SECRET) to a
// dbt-running container. dbt team profiles read the Secret's engine-native
// keys (POSTGRES_*, TRINO_*, ...) directly; execution-controller forwards no warehouse
// connection env of its own. The compile parse rehearsal containers and every
// dbt run/seed pod MUST attach this same source — connection drift between
// them silently invalidates every hydrated partial-parse cache.
func warehouseSecretEnvFrom(subject string) ([]corev1.EnvFromSource, error) {
	name := os.Getenv("VALIDATION_WAREHOUSE_SECRET")
	if name == "" {
		return nil, fmt.Errorf("%w: validation warehouse secret not configured (set VALIDATION_WAREHOUSE_SECRET) for %s",
			events.ErrPermanent, subject)
	}
	return []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
		},
	}}, nil
}

// The scratch folders of the dbt container of a task or seed-build pod
// (withDbtScratch): parseCacheVolume is its target folder, which the
// hydrate-parse-cache init container fills with the release-proven parse cache
// first, and dbtLogsVolume, mounted at dbtLogsDir, its log folder.
const (
	parseCacheVolume = "parse-cache"
	dbtLogsVolume    = "dbt-logs"
	dbtLogsDir       = "/dbt-logs"
)

// withDbtScratch gives the dbt container of a task or seed-build pod (spec's
// main container) a scratch folder for each place dbt writes, so it runs on a
// read-only root filesystem: its target folder, the parse-cache emptyDir
// mounted at the directory of the project's partial_parse.msgpack
// (partialParsePath), where dbt reads the parse cache, and named to dbt by
// DBT_TARGET_PATH; and its log folder, the dbt-logs emptyDir named by
// DBT_LOG_PATH. Both variables win over the target and log paths the image or
// the project sets, and a dbt command that names --target-path, --log-path or
// --partial-parse-file-path is refused when execution-controller starts. A
// container that runs continuo-dbt points DBT_TARGET_PATH at the target folder
// of its copy of the project instead (withSeedMacros, the seed build of a
// fix's release check), which the copy of the image's working directory holds,
// the hydrated parse cache included. Like every read-only container, it also
// gets a /tmp of its own (withTmps).
func withDbtScratch(spec *corev1.PodSpec, partialParsePath string) {
	c := &spec.Containers[0]
	targetDir := path.Dir(partialParsePath)
	spec.Volumes = append(spec.Volumes, emptyDirVolume(parseCacheVolume), emptyDirVolume(dbtLogsVolume))
	c.VolumeMounts = append(c.VolumeMounts,
		corev1.VolumeMount{Name: parseCacheVolume, MountPath: targetDir},
		corev1.VolumeMount{Name: dbtLogsVolume, MountPath: dbtLogsDir})
	setEnv(c, "DBT_TARGET_PATH", targetDir)
	setEnv(c, "DBT_LOG_PATH", dbtLogsDir)
}

// tmpDir is where a container with a read-only root filesystem finds a
// writable folder for temporary files, as programs expect of /tmp.
const tmpDir = "/tmp"

// withTmps gives every container of spec, init or main, that has a read-only
// root filesystem a /tmp of its own: the tmp-<container> emptyDir, which no
// other container mounts, so a library that writes a temporary file works and
// no container hands another one a file through it. Every Job pod builder
// calls it last, once each container has its profile.
func withTmps(spec *corev1.PodSpec) {
	for _, list := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range list {
			sc := list[i].SecurityContext
			if sc == nil || sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
				continue
			}
			name := "tmp-" + list[i].Name
			spec.Volumes = append(spec.Volumes, emptyDirVolume(name))
			list[i].VolumeMounts = append(list[i].VolumeMounts, corev1.VolumeMount{Name: name, MountPath: tmpDir})
		}
	}
}

// emptyDirVolume returns the emptyDir volume named name.
func emptyDirVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
}

// parseCacheInitContainer returns the s3-sidecar init container that fills the
// parse-cache emptyDir (withDbtScratch), the dbt container's target folder,
// with the release-proven partial-parse artifact at cacheURI. The fetcher
// NEVER fails the Job: a missing or unfetchable artifact degrades to a full
// parse (logged + termination message "degraded:<reason>", exit 0).
func parseCacheInitContainer(cacheURI string) corev1.Container {
	return corev1.Container{
		Name:            parsecache.ContainerName,
		Image:           s3SidecarImage(),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{"python", "/parse_cache_fetcher.py"},
		Env: append([]corev1.EnvVar{
			{Name: "PARSE_CACHE_S3_URI", Value: cacheURI},
			{Name: "PARSE_CACHE_DEST", Value: "/parse-cache/partial_parse.msgpack"},
		}, s3CredEnvVars()...),
		VolumeMounts:    []corev1.VolumeMount{{Name: parseCacheVolume, MountPath: "/parse-cache"}},
		SecurityContext: nonrootProfile(),
	}
}

// overlayWorkDir is where a team-image container running under a source overlay
// stages a writable copy of the team project and runs dbt from.
const overlayWorkDir = "/work"

// overlayDir is where the overlay initContainer extracts a fix's
// proposed files (its OVERLAY_DEST), for the team-image containers to lay over
// their staged project.
const overlayDir = "/shared/overlay"

// overlayDeleteList is the file the overlay initContainer writes (its
// OVERLAY_DELETE_LIST) when the overlay removes files: one project-relative
// path per line, each a file that must not exist in the staged project. It
// lies outside overlayDir, so laying the overlay over the staged project never
// copies the list into it. An overlay that removes nothing leaves it unwritten.
const overlayDeleteList = "/shared/overlay-delete-paths"

// workdirVolumeName is the name of the workdir emptyDir serving one container.
// Each staging container gets its own, because they run sequentially against
// the same project and a shared scratch dir would hand one container's dbt
// output (a written target/) to the next one as if the image had shipped it.
func workdirVolumeName(container string) string { return "workdir-" + container }

// workdirVolume returns the scratch emptyDir a staging container runs dbt in.
func workdirVolume(container string) corev1.Volume {
	return corev1.Volume{
		Name:         workdirVolumeName(container),
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
}

// workdirVolumeMount mounts a container's workdir emptyDir at /work.
func workdirVolumeMount(container string) corev1.VolumeMount {
	return corev1.VolumeMount{Name: workdirVolumeName(container), MountPath: overlayWorkDir}
}

// sharedEmptyDirVolume returns the "shared" emptyDir volume used as the hand-off
// point between the init container and the main container in compile pods.
func sharedEmptyDirVolume() corev1.Volume {
	return corev1.Volume{
		Name:         "shared",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
}

// sharedVolumeMount returns the VolumeMount for the "shared" emptyDir volume,
// mounting it at /shared in a container.
func sharedVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{Name: "shared", MountPath: "/shared"}
}

// validationImagePullPolicy resolves the pull policy applied to both the
// validation main container and the compile leg's s3-sidecar upload container.
//
// The default is PullAlways so that when an image reference is a mutable tag a
// re-push is picked up on the next Job. When both images are pinned to a fixed
// tag, PullAlways costs only a cheap digest check.
//
// validationImage returns VALIDATION_IMAGE, the engine's
// continuo-python-runtime-<engine> image, which the SRE chooses at deploy
// time (Helm or compose). execution-controller bakes in no engine, since a
// default would force one, so an unset image is an error wrapping
// events.ErrPermanent that names what needed it (purpose).
func validationImage(purpose string) (string, error) {
	image := os.Getenv("VALIDATION_IMAGE")
	if image == "" {
		return "", fmt.Errorf("%w: VALIDATION_IMAGE not configured (set it to the matching continuo-python-runtime-<engine> image) for %s",
			events.ErrPermanent, purpose)
	}
	return image, nil
}

// A cluster that has no registry to pull from, whose images are loaded straight
// into the node's image cache, sets VALIDATION_IMAGE_PULL_POLICY to IfNotPresent
// or Never so the cached image is used instead of failing with ErrImagePull.
func validationImagePullPolicy() corev1.PullPolicy {
	switch os.Getenv("VALIDATION_IMAGE_PULL_POLICY") {
	case string(corev1.PullIfNotPresent):
		return corev1.PullIfNotPresent
	case string(corev1.PullNever):
		return corev1.PullNever
	default:
		return corev1.PullAlways
	}
}
