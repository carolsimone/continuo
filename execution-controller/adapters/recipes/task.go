package recipes

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// TaskRecipe returns the recipe of the Job of one attempt of a task, which
// the worker follows, a dbt task's whatever its operation or a Python node's
// run or build, with where execution-controller keeps each file it names. A
// dbt task's Job runs the mask-setup init container (withMask), the
// dependents-check init container of a seed load that carries a dependents
// check, and the dbt container (dbtTaskPod); a
// Python node's runs its one python-job container (pythonTaskPod). A dbt
// task's recipe names the parse cache of the project's image as an optional
// input (model.ParseCacheInput), which the worker stages into the dbt
// container's target folder, so no container holds storage keys for it; with
// no S3_BUCKET it names none. The Job's start timeout is the Builder's, and
// its deadline the start timeout plus the dispatch's timeout. A node type the
// vocabulary does not declare, or the unknown-external one no command builds,
// is deploy.ErrInvalidNodeType, a dispatch without a timeout
// deploy.ErrMalformedDispatch, and every other dispatch whose Job cannot run
// is refused too, each wrapping events.ErrPermanent.
func (b *Builder) TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error) {
	params, err := checkedTaskParams(spec)
	if err != nil {
		return workerconn.RunPlan{}, err
	}
	p, err := b.taskPod(params)
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("failed to build the recipe: %w", err)
	}
	startTimeout, err := recipeSeconds(int64(b.startTimeout.Seconds()))
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: start timeout: %w", spec.JobName, err)
	}
	deadline, err := recipeSeconds(int64(b.jobDeadline(model.ModeProduction, time.Duration(spec.TimeoutSeconds)*time.Second).Seconds()))
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: deadline: %w", spec.JobName, err)
	}
	r := p.recipe()
	r.Job = recipe.Job{
		Name: params.JobName, Kind: recipe.KindTask, Project: params.ProjectName, Labels: taskLabels(params),
		StartTimeoutSeconds: startTimeout, DeadlineSeconds: deadline, StopOnStartError: true,
	}
	plan := workerconn.RunPlan{Recipe: r}
	if bucket := os.Getenv("S3_BUCKET"); bucket != "" && !params.NodeType.IsPython() {
		image := artifacts.ParseCacheImage(params.ImageTag, params.ImageDigest)
		plan.Recipe.Inputs = []recipe.File{{ID: model.ParseCacheInput, Scratch: parseCacheScratch,
			Name: path.Base(b.commands.PartialParsePath(params.ProjectName)), Optional: true,
			CacheKey:  "parse-cache/" + params.ProjectName + "/" + image,
			StampName: artifacts.ParseCacheProdStampName(params.ProjectName, params.ImageTag, params.ImageDigest)}}
		plan.Files = map[string]workerconn.FilePlace{model.ParseCacheInput: {
			Location: artifacts.ParseCacheProdURI(bucket, params.TenantID, params.ProjectName, params.ImageTag, params.ImageDigest)}}
	}
	return plan, nil
}

// taskParams are what the Job of one attempt of a task is built from.
type taskParams struct {
	// TenantID is the tenant whose worker runs the Job, whose folder holds
	// the project's parse cache.
	TenantID     string
	JobName      string
	TaskID       string
	RunID        string
	ScheduleName string // the schedule label
	ProjectName  string
	SchemaName   string
	TableName    string
	NodeType     pkg_model.NodeType
	ImageTag     string
	// ImageDigest is the digest of the image ImageTag names, when the run's
	// release named one; the team container then runs the image by digest.
	ImageDigest string
	// SecretRef names the continuo-api-* Secret a python-api node's container
	// receives as its environment; empty for every other node.
	SecretRef string
	// Operation selects the dbt verb the dbt container runs for this node.
	// pkg_model.OperationRun (empty) is the default: dbt run/seed/snapshot by
	// NodeType — a seed load is plain `dbt seed`, whose effect on the table
	// depends on the warehouse and the seed's +full_refresh (see
	// dbt-commands.yaml).
	// pkg_model.OperationTest runs `dbt test --select <node>`.
	// pkg_model.OperationFullRefresh rebuilds a model (full_refresh command)
	// or seed (seed_full_refresh command) from scratch.
	Operation pkg_model.Operation
	// Attempt is which attempt of the task the Job runs; it labels the Job
	// and reaches the container as TASK_ATTEMPT.
	Attempt int
	// ContentHash is the node's content hash; a python node's container
	// receives it as CONTENT_HASH. Empty when the dispatch carries none.
	ContentHash string
	// DependentsCheck is the check a seed's pod runs against the warehouse, as
	// its last init container, before dbt loads the seed; nil for no check.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false for this task: the team container runs the plain
	// seed command over a copy of the project that holds the full refresh
	// macro, so dbt creates the table again: on Postgres and DuckDB it drops it, on
	// Trino the seed load macro replaces it. False on every other task.
	OverridesFullRefreshSetting bool
	// SeedLoadMacro is true when the team container runs the task's command
	// over a copy of the project that holds the seed load macro, continuo's
	// seed materialization for Trino, which loads the seed without dropping
	// its table. False on every other task.
	SeedLoadMacro bool
}

// checkedTaskParams maps spec onto the params of the Job of one attempt. A
// node type the vocabulary does not declare is deploy.ErrInvalidNodeType and
// a dispatch without a timeout deploy.ErrMalformedDispatch, both permanent.
func checkedTaskParams(spec deploy.JobSpec) (taskParams, error) {
	nodeType, err := pkg_model.ParseNodeType(spec.NodeType)
	if err != nil {
		return taskParams{}, fmt.Errorf("%w: %w: %w", events.ErrPermanent, deploy.ErrInvalidNodeType, err)
	}
	if spec.TimeoutSeconds <= 0 {
		return taskParams{}, fmt.Errorf("%w: timeout_seconds %d for Job %s", errors.Join(deploy.ErrMalformedDispatch, events.ErrPermanent),
			spec.TimeoutSeconds, spec.JobName)
	}
	return taskParamsOf(spec, nodeType), nil
}

// taskParamsOf maps the domain JobSpec onto the params of the Job of one
// attempt.
func taskParamsOf(spec deploy.JobSpec, nodeType pkg_model.NodeType) taskParams {
	return taskParams{
		TenantID:        spec.TenantID,
		JobName:         spec.JobName,
		TaskID:          spec.TaskID,
		RunID:           spec.RunID,
		ScheduleName:    spec.ScheduleName,
		ProjectName:     spec.ProjectName,
		SchemaName:      spec.SchemaName,
		TableName:       spec.TableName,
		NodeType:        nodeType,
		ImageTag:        spec.ImageTag,
		ImageDigest:     spec.ImageDigest,
		SecretRef:       spec.SecretRef,
		Operation:       pkg_model.Operation(spec.Operation),
		Attempt:         spec.Attempt,
		ContentHash:     spec.ContentHash,
		DependentsCheck: spec.DependentsCheck,

		OverridesFullRefreshSetting: spec.OverridesFullRefreshSetting,
		SeedLoadMacro:               spec.SeedLoadMacro,
	}
}

// taskLabels returns the labels of the Job of one attempt of a task: the
// app=dbt-job label every task's and release check leg's Job carries, which
// the chart's NetworkPolicy lets reach the warehouse and the object store,
// the attempt's task, number and run, and the node it runs. The runtime label
// tells a Python node's Job apart for operators.
func taskLabels(params taskParams) map[string]string {
	labels := map[string]string{
		recipe.AppLabel:     recipe.JobApp,
		recipe.TaskLabel:    params.TaskID,
		recipe.AttemptLabel: strconv.Itoa(params.Attempt),
		recipe.RunLabel:     params.RunID,
		"schedule":          params.ScheduleName,
		"table_name":        labelValue(params.TableName),
		"schema_name":       params.SchemaName,
		"project_name":      params.ProjectName,
	}
	if params.NodeType.IsPython() {
		labels["runtime"] = "python"
	}
	return labels
}

// taskPod is the pod of a task's attempt: a Python node's (pythonTaskPod), or
// a dbt task's (dbtTaskPod) under the project's command for its operation.
func (b *Builder) taskPod(params taskParams) (pod, error) {
	if params.NodeType.IsPython() {
		return pythonTaskPod(params)
	}
	argv, err := b.commands.NodeCommand(params.ProjectName, params.Operation, params.NodeType, params.TableName)
	if err != nil {
		return pod{}, err
	}
	return dbtTaskPod(params, argv, b.commands.PartialParsePath(params.ProjectName))
}

// The scratch folders of the dbt container of a task or seed-build pod
// (withDbtScratch): parseCacheScratch is its target folder, which the worker
// stages the parse cache into before that container runs, and
// dbtLogsScratch, mounted at dbtLogsDir, the log folder of a seed build. A
// task's dbt writes its log into the telemetry folder (telemetryMount).
const (
	parseCacheScratch = "parse-cache"
	dbtLogsScratch    = "dbt-logs"
	dbtLogsDir        = "/dbt-logs"
)

// telemetryScratch is the telemetry folder of a task's pod, which its main
// container alone mounts, at telemetryDir: the node's runtime writes there the
// file from which mask's telemetry process reads the node's queries and the
// start of its code, and the folder is gone with the pod.
// recipe.TelemetryFolderEnv names it to mask and to the Python runtime, which
// writes its spans there; dbt writes its log there (withDbtTelemetryLog).
const (
	telemetryScratch = "telemetry"
	telemetryDir     = "/continuo/telemetry"
)

// telemetryMount mounts the telemetry folder in the main container of a task's
// pod.
func telemetryMount() recipe.Mount {
	return recipe.Mount{Scratch: telemetryScratch, Path: telemetryDir}
}

// withDbtScratch gives the dbt container of a task or seed-build pod (p's main
// container) a scratch folder for each place dbt writes, so it runs on a
// read-only root filesystem: its target folder, the parse-cache scratch folder
// mounted at the directory of the project's partial_parse.msgpack
// (partialParsePath), where dbt reads the parse cache, and named to dbt by
// DBT_TARGET_PATH; and its log folder, logs, named by DBT_LOG_PATH: the
// telemetry folder in a task's pod and the dbt-logs scratch folder in a seed
// build's. Both variables win over the target and log paths the image or
// the project sets, and a dbt command that names --target-path, --log-path or
// --partial-parse-file-path is refused when execution-controller starts. A
// container that runs continuo-dbt points DBT_TARGET_PATH at the target folder
// of its copy of the project instead (withSeedMacros, the seed build of a
// fix's release check), which the copy of the image's working directory holds,
// the staged parse cache included. Like every read-only container, it also
// gets a /tmp of its own (withTmps, in finishPod), and like every dbt
// container it runs with dbt's usage tracking off (dbtUsageTrackingOff).
func withDbtScratch(p *pod, partialParsePath string, logs recipe.Mount) {
	c := &p.main
	targetDir := path.Dir(partialParsePath)
	p.scratch = append(p.scratch, parseCacheScratch, logs.Scratch)
	c.Mounts = append(c.Mounts, recipe.Mount{Scratch: parseCacheScratch, Path: targetDir}, logs)
	setEnv(c, "DBT_TARGET_PATH", targetDir)
	setEnv(c, "DBT_LOG_PATH", logs.Path)
	for _, e := range dbtUsageTrackingOff() {
		setEnv(c, e.Name, e.Value)
	}
}

// withDbtTelemetryLog has the dbt of c, a task's main container, write the log
// mask's telemetry process reads: into the telemetry folder, in JSON, at debug
// level, with a new file every 10 MiB, which is dbt's own default (dbt keeps
// the five files before it). Each setting is under both names dbt knows it by,
// DBT_ENGINE_LOG_... and DBT_LOG_..., of which dbt reads the first one first,
// so no image puts its own value in its place, and a node command that names one
// of the options is refused when execution-controller starts. The settings are
// those of dbt's log file alone: what dbt prints keeps the level and the
// format the team chose.
func withDbtTelemetryLog(c *recipe.Container) {
	setEnv(c, recipe.TelemetryFolderEnv, telemetryDir)
	for _, setting := range []recipe.EnvVar{
		{Name: "LOG_PATH", Value: telemetryDir},
		{Name: "LOG_FORMAT_FILE", Value: "json"},
		{Name: "LOG_LEVEL_FILE", Value: "debug"},
		{Name: "LOG_FILE_MAX_BYTES", Value: "10485760"},
	} {
		setEnv(c, "DBT_"+setting.Name, setting.Value)
		setEnv(c, "DBT_ENGINE_"+setting.Name, setting.Value)
	}
}

// dbtUsageTrackingOff is the environment that keeps dbt from sending its
// anonymous usage events, which every dbt container runs with: the Job
// network policy keeps a Job pod from dbt's collector, and dbt would wait for
// it at each command, about 10 seconds. DO_NOT_TRACK is the switch dbt shares
// with other tools; DBT_SEND_ANONYMOUS_USAGE_STATS is dbt's own, which a dbt
// version that knows no DO_NOT_TRACK reads.
func dbtUsageTrackingOff() []recipe.EnvVar {
	return []recipe.EnvVar{{Name: "DO_NOT_TRACK", Value: "1"}, {Name: "DBT_SEND_ANONYMOUS_USAGE_STATS", Value: "false"}}
}

// dbtTaskPod lays out the pod of one dbt attempt: the dbt container runs
// command in the team image (the release's, by digest when it named one), as
// the base profile, with the project's own login (loginRole), whose
// engine-native keys (POSTGRES_*, TRINO_*, ...) the team image's dbt profile
// reads. An empty ImageTag is
// refused: content-addressed tags must be explicit, and falling back to
// "latest" is refused on purpose. The dbt container writes only into scratch
// folders (withDbtScratch): its target folder at the directory of the
// project's partial_parse.msgpack (partialParsePath) and the telemetry folder,
// where it writes the log node telemetry reads (withDbtTelemetryLog). When
// params overrides the seed's full refresh setting or is marked for the seed
// load macro, the dbt container runs command through continuo-dbt
// (withSeedMacros). When params carries a DependentsCheck, its init container
// (dependentsCheckContainer) runs after every other one.
func dbtTaskPod(params taskParams, command []string, partialParsePath string) (pod, error) {
	if params.ImageTag == "" {
		return pod{}, fmt.Errorf("%w: image_tag missing from job params for project %s",
			events.ErrPermanent, params.ProjectName)
	}

	image, err := dbtTeamImage(params.ProjectName, params.ImageTag, params.ImageDigest)
	if err != nil {
		return pod{}, err
	}
	p := pod{main: recipe.Container{
		Name:    "dbt-job",
		Image:   image,
		Command: command,
		Env: []recipe.EnvVar{
			{Name: "TASK_ID", Value: params.TaskID},
			{Name: "TASK_ATTEMPT", Value: strconv.Itoa(params.Attempt)},
			{Name: "SCHEDULE_ID", Value: params.RunID},
			{Name: "SCHEDULE_NAME", Value: params.ScheduleName},
			{Name: "PROJECT_NAME", Value: params.ProjectName},
			{Name: "SCHEMA", Value: params.SchemaName},
			{Name: "TABLE_NAME", Value: params.TableName},
			{Name: "JOB_NAME", Value: params.JobName},
		},
		Roles:   []recipe.Role{warehouseRole},
		Profile: recipe.ProfileBase,
	}}
	withDbtScratch(&p, partialParsePath, telemetryMount())
	withDbtTelemetryLog(&p.main)

	if params.OverridesFullRefreshSetting || params.SeedLoadMacro {
		macros := seedMacros{seedLoad: params.SeedLoadMacro}
		if params.OverridesFullRefreshSetting {
			if params.DependentsCheck == nil {
				return pod{}, fmt.Errorf("%w: job %s overrides the seed's full refresh setting without a dependents check naming its relation",
					events.ErrPermanent, params.JobName)
			}
			macros.fullRefreshRelation = params.DependentsCheck.Relation
		}
		projectDir, err := seedCommandProjectDir(params, command, macros)
		if err != nil {
			return pod{}, err
		}
		withSeedMacros(&p, command, projectDir, macros, partialParsePath)
	}

	// The dependents check runs after every other init container, so the gap
	// between the check and dbt's drop of the seed's table stays short.
	if params.DependentsCheck != nil {
		check, err := dependentsCheckContainer(*params.DependentsCheck, strings.ToLower(params.SchemaName+"."+params.TableName))
		if err != nil {
			return pod{}, err
		}
		p.inits = append(p.inits, check)
	}

	finishPod(&p)
	return p, nil
}

// seedCommandProjectDir returns the relative --project-dir of command, the seed
// command of a load that continuo-dbt adds macros to (empty when it names
// none), or a permanent error for a command continuo-dbt cannot honour: one
// that names an absolute --project-dir, or one outside the image's working
// directory, loads a project the copy holding the macros does not replace, and
// one that names --no-write-json or its own --target-path leaves no run
// results where continuo-dbt reads them.
func seedCommandProjectDir(params taskParams, command []string, macros seedMacros) (string, error) {
	what := "loads its seed with the seed load macro"
	if params.OverridesFullRefreshSetting {
		what = "overrides the seed's full refresh setting"
	}
	return macroCommandProjectDir(params.JobName, what, command, macros)
}

// macroCommandProjectDir is the relative --project-dir of command, a seed
// command continuo-dbt adds macros to for Job jobName, which does what (for
// the refusal's words); "" when it names none. A --project-dir continuo-dbt
// cannot copy with its macros (absolute, or climbing out of the image's
// working directory) is refused for good, and so, when continuo-dbt reads
// dbt's run results after the command (macros.readsRunResults), is a
// --no-write-json or --target-path that sends them where it cannot read them.
func macroCommandProjectDir(jobName, what string, command []string, macros seedMacros) (string, error) {
	projectDir, _ := commandProjectDir(command)
	readsRunResults := macros.readsRunResults()
	switch cleaned := path.Clean(projectDir); {
	case path.IsAbs(projectDir):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --project-dir %s, "+
			"an absolute path the copy of the project that holds continuo's macros does not replace; give the seed command a relative --project-dir or none",
			events.ErrPermanent, jobName, what, projectDir)
	case cleaned == ".." || strings.HasPrefix(cleaned, "../"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --project-dir %s, "+
			"outside the image's working directory, which is the only directory copied with continuo's macros; give the seed command a --project-dir inside it or none",
			events.ErrPermanent, jobName, what, projectDir)
	case readsRunResults && commandNamesFlag(command, "--no-write-json"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --no-write-json, "+
			"so dbt would write no run results to check how the load ended; remove --no-write-json from the seed command",
			events.ErrPermanent, jobName, what)
	case readsRunResults && commandNamesFlag(command, "--target-path"):
		return "", fmt.Errorf("%w: job %s %s, and its seed command names --target-path, "+
			"which sends dbt's run results where continuo-dbt cannot read them to check how the load ended; remove --target-path from the seed command",
			events.ErrPermanent, jobName, what)
	}
	return projectDir, nil
}

// projectDirFlag is the dbt option naming the project an invocation reads;
// dbt defines no short alias for it.
const projectDirFlag = "--project-dir"

// commandProjectDir returns the --project-dir argv names ("--project-dir DIR"
// or "--project-dir=DIR", the last one winning, as in dbt), and set false when
// argv names none.
func commandProjectDir(argv []string) (dir string, set bool) {
	for i := 0; i < len(argv); i++ {
		if value, ok := strings.CutPrefix(argv[i], projectDirFlag+"="); ok {
			dir, set = value, true
			continue
		}
		if argv[i] == projectDirFlag && i+1 < len(argv) {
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

// pythonKindRoles are the roles a Python node's container names, after its
// API Secret and its login, by node type. A python-csv harness fetches its
// own source, so it names the csv_source role regardless of the uri scheme;
// execution-controller knows only the node type and never parses the
// contract's uri.
var pythonKindRoles = map[pkg_model.NodeType][]recipe.Role{
	pkg_model.NodeTypePythonNode: nil,
	pkg_model.NodeTypePythonCsv:  {csvSourceRole},
	pkg_model.NodeTypePythonApi:  nil,
}

// pythonJobContainer is the name of a Python node's container, the only one of
// its pod.
const pythonJobContainer = "python-job"

// pythonRunCommand is the command of a Python node's container: the
// continuo-python-runtime harness's run, which every image built on that
// runtime holds.
var pythonRunCommand = []string{"continuo-runtime", "run"}

// pythonTaskPod lays out the pod of a Python node's run.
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
// The environment is five variables: the three the harness requires,
// NODE_ID (whose trailing schema.table segments select the node), TABLE_NAME
// and TARGET_SCHEMA; TASK_ATTEMPT, the attempt of the task the pod runs,
// which the harness does not read; and recipe.TelemetryFolderEnv, the
// telemetry folder, into which a harness that knows it writes the node's
// queries and the start of its code. A sixth, CONTENT_HASH, is added when the
// dispatch carries the node's content hash: the harness recomputes the hash
// of the image's contract and refuses to run on a mismatch. The variables
// deliberately differ from the dbt Job's — the harness recognizes no
// SCHEMA/DBT_TARGET_SCHEMA fallback — and CONTRACT_DIR and APP_ROOT are left
// to the image, which declares its own layout. The warehouse connection
// arrives as the keys of the project's own login (loginRole), as for a dbt
// Job; its engine-native keys are what the image's baked runtime adapter
// reads.
//
// None of the dbt Job's plumbing applies: no parse cache, and no scratch
// folder but the telemetry folder.
// A domain image never receives storage keys — its contract files travel
// inside the image itself — except a python-csv node, whose harness fetches
// its own source and so names the csv_source role, which the worker maps to
// the keys, endpoint and region of the store the node reads. Which roles each
// Python kind names on top of its API Secret and its login is declared in
// pythonKindRoles. The container runs as the base profile with a
// writable root filesystem, as the user the image names.
func pythonTaskPod(p taskParams) (pod, error) {
	switch p.Operation {
	case pkg_model.OperationRun, pkg_model.OperationBuild:
		// build materializes and tests in one step; a python node declares no
		// tests, so it reduces to the same dispatch as run.
	default:
		return pod{}, fmt.Errorf("%w: operation %q is not supported for python node %s.%s",
			events.ErrPermanent, p.Operation, p.SchemaName, p.TableName)
	}

	if p.ImageTag == "" {
		return pod{}, fmt.Errorf("%w: image_tag missing from job params for python node %s.%s",
			events.ErrPermanent, p.SchemaName, p.TableName)
	}
	if !pythonImageHasExplicitTag(p.ImageTag) {
		return pod{}, fmt.Errorf("%w: image_tag %q for python node %s.%s carries no explicit tag or digest",
			events.ErrPermanent, p.ImageTag, p.SchemaName, p.TableName)
	}

	image, err := pythonTeamImage(p.ImageTag, p.ImageDigest)
	if err != nil {
		return pod{}, err
	}

	roles, err := withAPISecret(p, warehouseRole)
	if err != nil {
		return pod{}, err
	}

	main := recipe.Container{
		Name:    pythonJobContainer,
		Image:   image,
		Command: pythonRunCommand,
		Env: []recipe.EnvVar{
			// NODE_ID is built from SchemaName/TableName, not the
			// lowercase-normalized unique_id a release check leg names its node
			// by, and must stay that way: continuo-python-runtime's select_node
			// matches these trailing segments case-sensitively against the
			// schema/table declared in the contract files baked into the image.
			// Switching this to the unique_id would silently fail to select the
			// node for any contract that declares mixed- or upper-case names,
			// breaking every production python Job for that node.
			{Name: "NODE_ID", Value: p.SchemaName + "." + p.TableName},
			{Name: "TABLE_NAME", Value: p.TableName},
			{Name: "TARGET_SCHEMA", Value: p.SchemaName},
			{Name: "TASK_ATTEMPT", Value: strconv.Itoa(p.Attempt)},
			{Name: recipe.TelemetryFolderEnv, Value: telemetryDir},
		},
		Roles:   roles,
		Mounts:  []recipe.Mount{telemetryMount()},
		Profile: recipe.ProfileBaseWritableRoot,
	}
	kindRoles, ok := pythonKindRoles[p.NodeType]
	if !ok {
		return pod{}, fmt.Errorf("%w: no roles declared for python node type %q (%s.%s)",
			events.ErrPermanent, p.NodeType, p.SchemaName, p.TableName)
	}
	if p.ContentHash != "" {
		main.Env = append(main.Env, recipe.EnvVar{Name: "CONTENT_HASH", Value: p.ContentHash})
	}
	main.Roles = append(main.Roles, kindRoles...)

	return onlyPod(main, telemetryScratch), nil
}

// withAPISecret puts the api_secret role of the node's continuo-api-*
// Secret before login. The worker attaches the roles' Secrets in order, and
// Kubernetes resolves a key present in several Secrets of a container to the
// LAST one, so naming the login last keeps an API Secret from overriding
// warehouse credentials; a plain environment value (NODE_ID, ...) beats both.
// The project's mapping must list the API Secret, or the worker refuses the
// recipe (unknown_secret_role); a listed Secret that does not exist keeps the
// container from starting, which fails the attempt as missing_config.
func withAPISecret(p taskParams, login recipe.Role) ([]recipe.Role, error) {
	if err := pkg_model.ValidateNodeSecretRef(p.NodeType, p.SecretRef); err != nil {
		return nil, fmt.Errorf("%w: %s.%s: %v", events.ErrPermanent, p.SchemaName, p.TableName, err)
	}
	if p.SecretRef == "" {
		return []recipe.Role{login}, nil
	}
	return []recipe.Role{{Name: pkg_model.SecretRoleAPISecret, Secret: p.SecretRef}, login}, nil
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
