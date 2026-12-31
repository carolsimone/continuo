package recipes

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/carolsimone/continuo/pkg/compileleg"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
)

// legPlan is the pod of a release check leg's Job, the files the worker
// stages for it (into and out of the pod's scratch folders) and where
// execution-controller keeps each one, by the recipe's id for it.
type legPlan struct {
	pod     pod
	inputs  []recipe.File
	outputs []recipe.File
	files   map[string]workerconn.FilePlace
}

// input adds the input f, kept at location, to p.
func (p *legPlan) input(f recipe.File, location string) {
	p.inputs = append(p.inputs, f)
	p.place(f.ID, workerconn.FilePlace{Location: location})
}

// output adds the output f, kept at place, to p.
func (p *legPlan) output(f recipe.File, place workerconn.FilePlace) {
	p.outputs = append(p.outputs, f)
	place.Output = true
	p.place(f.ID, place)
}

func (p *legPlan) place(id string, place workerconn.FilePlace) {
	if p.files == nil {
		p.files = map[string]workerconn.FilePlace{}
	}
	p.files[id] = place
}

// legKinds is the recipe's kind of each leg's Job.
var legKinds = map[model.Mode]string{
	model.ModeValidation: recipe.KindValidation,
	model.ModeSeedBuild:  recipe.KindSeedBuild,
	model.ModeCompile:    recipe.KindCompile,
	// A table check runs the validation image, as a validation does.
	model.ModeTableCheck: recipe.KindValidation,
}

// LegRecipe returns the recipe of the Job of one release check leg (a node's
// validation or seed build, or a release's compile), which the worker
// follows, with where execution-controller keeps each file it names. The
// worker stages every file the leg reads and writes, so no container holds
// continuo's storage keys: a validation's node file (model.CandidateInput), a
// fix's overlay (model.OverlayInput) and the candidate parse cache of a seed
// build or an empty run (model.ParseCacheInput) in, a compile's manifest, compiled code archive,
// compile extras and parse caches out. The one container that reads a store
// itself is a python-csv node's validation runtime, which reads its own CSV
// source's header through the csv_source role. The Job names the project
// whose roles every container runs with (legParamsOf): a validation or seed
// build names the project its node belongs to, whose own login builds the
// node, and in a fix's release check a Job that runs the fix's code
// (legParams.runsFixCode) names the releasing project, whose verify login it
// runs with (loginRole). The Job
// carries the labels of the leg (app=dbt-job, mode, release-id, node-id,
// project_name, and schema_name and table_name for a node), its start timeout
// is the Builder's and its deadline the start timeout plus the leg's timeout;
// a seed build and an empty run (emptyRunPod), which run the project's own dbt,
// name the memory and the CPU the node asks for;
// a leg that lays a fix's overlay over the project is marked as running a
// fix's code (recipe.Job.Fix), and each file a Job of the worker's cluster
// produced is named by the stamp name the worker stamped it under (the stamp
// names of service/artifacts). A request whose Job cannot run (an undeclared
// node type, an unknown validation op, a changed node with no compiled SQL, a
// team image with no tag, a manifest URI that names no manifest, no
// validation image, no project for its Job) and a mode that is no leg are
// refused, permanently.
func (b *Builder) LegRecipe(mode model.Mode, spec deploy.ValidationJobSpec) (workerconn.RunPlan, error) {
	kind, ok := legKinds[mode]
	if !ok {
		return workerconn.RunPlan{}, errors.Join(events.ErrPermanent, fmt.Errorf("a %s deployment is no release check leg", mode))
	}
	params, err := legParamsOf(mode, spec)
	if err != nil {
		return workerconn.RunPlan{}, err
	}
	if params.Project == "" {
		return workerconn.RunPlan{}, errors.Join(events.ErrPermanent,
			fmt.Errorf("job %s names no project whose roles its containers run with; release the project again", params.JobName))
	}
	var plan legPlan
	switch mode {
	case model.ModeValidation:
		plan, err = b.validationPlan(params)
	case model.ModeTableCheck:
		plan, err = tableCheckPod(params)
	case model.ModeSeedBuild:
		plan, err = seedBuildPod(params,
			b.commands.SeedBuildCommand(params.ProjectName, params.TableName, params.CandidateSchema),
			b.commands.PartialParsePath(params.ProjectName), b.engine)
	default:
		plan, err = compilePod(params, b.commands.CompileCommand(params.ProjectName),
			b.commands.ParseCommand(params.ProjectName))
	}
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("failed to build the %s recipe: %w", mode, err)
	}
	r := plan.pod.recipe()
	r.Job, err = b.withSizeAndLimits(recipe.Job{Name: params.JobName, Kind: kind, Project: params.Project, Labels: legLabels(mode, params),
		StopOnStartError: true, Fix: params.laysFixCode(), Asked: params.Asked}, mode, "", 0)
	if err != nil {
		return workerconn.RunPlan{}, err
	}
	if mode == model.ModeValidation && params.runsTeamsDbt() {
		// The project's own dbt runs in an empty run, as in a task or a seed
		// build, and in no other validation.
		r.Job.SizeGroup = pkg_model.SizeGroupDbt
	}
	r.Inputs, r.Outputs = plan.inputs, plan.outputs
	return workerconn.RunPlan{Recipe: r, Files: plan.files}, nil
}

// legParams are what the Job of one release check leg is built from: the
// fields of a task's Job a node's leg still needs and the leg's own (the
// release and node, the candidate schema, the node's compiled SQL).
type legParams struct {
	// TenantID is the tenant of the release check, whose folder holds the
	// leg's files.
	TenantID  string
	JobName   string
	ReleaseID string
	NodeID    string
	// ProjectName is the project of the node (a compile's: the releasing
	// project); Project is the project whose roles every container of the Job
	// runs with (legParamsOf).
	ProjectName string
	Project     string
	// Fix is true for a leg of a fix's release check, and ChangedByFix for a
	// validation node or a seed the fix changed (runsFixCode).
	Fix          bool
	ChangedByFix bool
	SchemaName   string
	TableName    string
	NodeType     pkg_model.NodeType
	ImageTag     string
	// ImageDigest is the digest of the team image, when the release named
	// one; every Job that runs the team image runs it by its digest.
	ImageDigest string
	// Asked is the memory and the CPU the node asks for its Jobs, zero for a leg
	// that does not run the project's own dbt on one node.
	Asked pkg_model.JobAmounts
	// WorkerProtocol is the protocol version spoken with the worker that runs
	// the Job, 0 when none is recorded.
	WorkerProtocol uint32
	// ManifestUniqueID, OriginalFilePath and DbtName are dbt's own unique id of
	// the node, the path of its file and the name --select takes. Set only for a
	// model or snapshot the project's own dbt builds.
	ManifestUniqueID string
	OriginalFilePath string
	DbtName          string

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

	// ManifestS3URI is where the compile's manifest.json is kept, beside
	// which the compiled code and the compile extras are kept. Set only for a
	// compile.
	ManifestS3URI string

	// ParseProdS3URI and ParseCandidateS3URI are where the compile's parse
	// caches are kept. Empty when the request names no candidate schema, which
	// leaves the compile without its parse export. A fix's compile keeps no
	// production parse cache whatever ParseProdS3URI says
	// (keptProdParseCache).
	ParseProdS3URI      string
	ParseCandidateS3URI string

	// SourceOverlayURI locates the source-overlay tarball a fix's release
	// check lays over a staged copy of the team project before dbt runs. Set
	// only for the compile, and the seed builds and the empty runs of the nodes
	// of the project it fixes.
	SourceOverlayURI string

	// DependentsCheck is the check a seed-build pod runs against the seed's
	// production table in an init container after every other one; the pod
	// always runs it in report mode. Set only for a seed build.
	DependentsCheck *seedreload.DependentsCheck
	// Tables are the tables a table check asks production about, each
	// "<schema>.<table>". Set only for a table check.
	Tables []string
}

// op is the validation p asks for: build_from_sql when it names none.
func (p legParams) op() pkg_model.ValidationOp {
	if p.ValidationOp == "" {
		return pkg_model.ValidationOpBuildFromSQL
	}
	return pkg_model.ValidationOp(p.ValidationOp)
}

// laysFixCode reports whether p is a leg of a fix's release check that lays
// the fix's overlay, code no person has reviewed, over the project: its
// compile, a seed build or an empty run, not a validation the runtime runs
// alone.
func (p legParams) laysFixCode() bool { return p.SourceOverlayURI != "" }

// runsFixCode reports whether p's Job runs a fix's code, so with the releasing
// project's verify login (loginRole): a validation or seed build of a node or
// seed the fix changed, or a leg that lays the fix's overlay.
func (p legParams) runsFixCode() bool { return p.ChangedByFix || p.laysFixCode() }

// readsCandidateParseCache reports whether p's seed build or empty run may read
// the release's candidate parse cache: always outside a fix's release check, and
// in one only when the Job runs the fix's code, since the fix's compile wrote
// that cache from the fix's code.
func (p legParams) readsCandidateParseCache() bool { return !p.Fix || p.runsFixCode() }

// legParamsOf maps spec onto the params of a leg's Job. A validation's or
// seed build's node type must be one the vocabulary declares; a compile,
// which builds no node, may name none.
//
// The Job's project, whose roles its containers run with, is the releasing
// project for a Job that runs a fix's code, and otherwise the project the
// node belongs to, which owns its production table, so the releasing
// project's login never reads another project's production tables. A node
// that names no project takes the releasing project.
func legParamsOf(mode model.Mode, spec deploy.ValidationJobSpec) (legParams, error) {
	switch mode {
	case model.ModeCompile:
		return compileParamsOf(spec)
	case model.ModeTableCheck:
		return tableCheckParamsOf(spec), nil
	}
	nodeType, err := pkg_model.ParseNodeType(spec.NodeType)
	if err != nil {
		return legParams{}, fmt.Errorf("invalid node type %q: %w", spec.NodeType, errors.Join(err, events.ErrPermanent))
	}
	p := legParams{
		TenantID:             spec.TenantID,
		JobName:              spec.JobName,
		ReleaseID:            spec.ReleaseID,
		NodeID:               spec.NodeID,
		ProjectName:          spec.ProjectName,
		Project:              spec.ReleaseProject,
		Fix:                  spec.Fix,
		ChangedByFix:         spec.ChangedByFix,
		SchemaName:           spec.SchemaName,
		TableName:            spec.TableName,
		NodeType:             nodeType,
		ImageTag:             spec.ImageTag,
		ImageDigest:          spec.ImageDigest,
		CandidateSchema:      spec.CandidateSchema,
		CandidateArtifactURI: spec.CandidateArtifactURI,
		CandidateTables:      spec.CandidateTables,
		ValidationOp:         spec.ValidationOp,
		ProdSchema:           spec.ProdSchema,
		SourceOverlayURI:     spec.SourceOverlayURI,
		DependentsCheck:      spec.DependentsCheck,
		Asked:                spec.Asked,
		WorkerProtocol:       spec.WorkerProtocol,
		ManifestUniqueID:     spec.ManifestUniqueID,
		OriginalFilePath:     spec.OriginalFilePath,
		DbtName:              spec.DbtName,
	}
	if mode == model.ModeValidation && !p.runsTeamsDbt() {
		// The validation runtime runs alone: it lays no overlay, and its Job has
		// the size of the validation group, whatever the node asks for.
		p.SourceOverlayURI, p.Asked = "", pkg_model.JobAmounts{}
	}
	if !p.runsFixCode() && p.ProjectName != "" {
		p.Project = p.ProjectName
	}
	return p, nil
}

// compileParamsOf maps spec onto the params of a compile's Job. An empty node
// type is not an error here: a compile builds no node (it compiles the whole
// project). A node type the vocabulary does not declare is permanent.
func compileParamsOf(spec deploy.ValidationJobSpec) (legParams, error) {
	var nodeType pkg_model.NodeType
	if spec.NodeType != "" {
		var err error
		nodeType, err = pkg_model.ParseNodeType(spec.NodeType)
		if err != nil {
			return legParams{}, fmt.Errorf("invalid node type %q: %w", spec.NodeType, errors.Join(err, events.ErrPermanent))
		}
	}
	return legParams{
		TenantID:            spec.TenantID,
		JobName:             spec.JobName,
		ReleaseID:           spec.ReleaseID,
		NodeID:              spec.NodeID,
		ProjectName:         spec.ProjectName,
		Project:             spec.ReleaseProject,
		Fix:                 spec.Fix,
		NodeType:            nodeType,
		ImageTag:            spec.ImageTag,
		ImageDigest:         spec.ImageDigest,
		ManifestS3URI:       spec.ManifestS3URI,
		CandidateSchema:     spec.CandidateSchema,
		ParseProdS3URI:      spec.ParseProdS3URI,
		ParseCandidateS3URI: spec.ParseCandidateS3URI,
		SourceOverlayURI:    spec.SourceOverlayURI,
	}, nil
}

// legLabels are the labels of a leg's Job: app=dbt-job, the leg's mode, its
// release and node and its project, and, for a node's validation or seed
// build, its schema and table, each a valid label value.
func legLabels(mode model.Mode, p legParams) map[string]string {
	labels := map[string]string{
		recipe.AppLabel:  recipe.JobApp,
		recipe.ModeLabel: string(mode),
		"release-id":     labelValue(p.ReleaseID),
		"node-id":        labelValue(p.NodeID),
		"project_name":   p.ProjectName,
	}
	if mode != model.ModeCompile {
		labels["schema_name"] = p.SchemaName
		labels["table_name"] = labelValue(p.TableName)
	}
	return labels
}

// validationPlan is the plan of a validation node's Job: an empty run for a
// dbt model or snapshot the project's own dbt builds (legParams.runsTeamsDbt),
// and otherwise the validation runtime alone (validationPod).
func (b *Builder) validationPlan(p legParams) (legPlan, error) {
	if !p.runsTeamsDbt() {
		return validationPod(p)
	}
	command, err := b.commands.NodeCommand(p.ProjectName, pkg_model.OperationRun, p.NodeType, p.DbtName)
	if err != nil {
		return legPlan{}, err
	}
	return emptyRunPod(p, command, b.commands.PartialParsePath(p.ProjectName))
}

// validationPod lays out the plan of a validation node's Job that the
// validation runtime runs alone.
//
// A validation runs the external continuo-python-runtime-<engine> image
// (PostgreSQL and Trino today) that bakes one engine adapter — never the
// per-project team image. The SRE selects the engine at deploy time
// (Helm/compose) via VALIDATION_IMAGE; the container runs it with an explicit
// command (recipe.ValidationCommand), because the image's default command runs
// the python-node harness rather than the validation runner, as the nonroot
// profile. The warehouse connection is the login the worker maps from the
// container's role (loginRole) for the Job's project: the releasing project's
// verify login for a node the fix changed, and otherwise the own login of the
// project the node belongs to (legParamsOf).
//
// build_from_sql and check_binds nodes read the node's compiled SQL, as its
// project's compile Job stored it, from CANDIDATE_SQL_PATH; build_from_columns
// (Python) nodes read their validation spec from CANDIDATE_SPEC_PATH. The
// worker's stage-in step stages the file, the recipe's input
// model.CandidateInput, in the candidate folder, so the runtime container
// holds no storage keys for it, and CANDIDATE_TABLES tells the runtime which
// upstream tables to point at the candidate schema (stagedValidationPod).
// build_from_prod nodes read no file: their pod is the runtime container
// alone, with no storage keys.
func validationPod(p legParams) (legPlan, error) {
	image, err := validationImage("node " + p.NodeID)
	if err != nil {
		return legPlan{}, err
	}

	op := p.op()
	main := recipe.Container{
		Name:    "dbt-job",
		Image:   image,
		Command: recipe.ValidationCommand(),
		// The environment every validation op gets.
		Env: []recipe.EnvVar{
			{Name: "RELEASE_ID", Value: p.ReleaseID},
			{Name: "NODE_ID", Value: p.NodeID},
			{Name: "PROJECT_NAME", Value: p.ProjectName},
			{Name: "SCHEMA", Value: p.SchemaName},
			{Name: "TABLE_NAME", Value: p.TableName},
			{Name: "JOB_NAME", Value: p.JobName},
			{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
			{Name: recipe.ValidationOpEnv, Value: string(op)},
			{Name: "PROD_SCHEMA", Value: p.ProdSchema},
		},
		// A node the fix changed runs the fix's code, with the releasing
		// project's verify login; every other node, rebuilt or copied from
		// production, runs with its own project's login (legParamsOf).
		Roles:   []recipe.Role{loginRole(p.ChangedByFix)},
		Profile: recipe.ProfileNonroot,
	}

	switch op {
	case pkg_model.ValidationOpBuildFromProd:
		// No candidate SQL, no storage keys, single container.
		return legPlan{pod: onlyPod(main)}, nil

	case pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds:
		// The node's compiled SQL, as dbt wrote it, is staged in the candidate
		// folder; the runtime points each table of CANDIDATE_TABLES at the
		// candidate schema and runs it: build_from_sql builds it WITH NO DATA (a
		// model or snapshot of a worker that runs no empty run), check_binds (a
		// dbt test's bind check) only EXPLAINs it. Changed models, snapshots and
		// tests always carry an artifact; nodes without one (unchanged upstreams,
		// seeds) use build_from_prod.
		input, err := candidateSQLInput(p)
		if err != nil {
			return legPlan{}, err
		}
		return stagedValidationPod(main, p, "CANDIDATE_SQL_PATH", input)

	case pkg_model.ValidationOpCheckSeed:
		// A seed whose table the seed-build leg created with no rows: the
		// runtime confirms the table holds none and checks the seed's values
		// against their types, reading the seed's check file, which the
		// release check's compile copied (seedCheckPod).
		return seedCheckPod(main, p)

	case pkg_model.ValidationOpBuildFromColumns:
		// Python nodes: the node's validation spec (declared reads and output
		// columns) is staged in the candidate folder; the runtime points each
		// read at the candidate schema, bind-checks it and creates the empty
		// typed table. A python-csv node's runtime also reads its CSV file's
		// header, so its container alone names the csv_source role
		// (stagedValidationPod).
		if p.CandidateArtifactURI == "" {
			return legPlan{}, fmt.Errorf("%w: candidate_artifact_uri missing from build_from_columns validation job params for node %s",
				events.ErrPermanent, p.NodeID)
		}
		return stagedValidationPod(main, p, "CANDIDATE_SPEC_PATH",
			recipe.File{ID: model.CandidateInput, Scratch: candidateScratch, Name: candidateSpecName})

	default:
		return legPlan{}, fmt.Errorf("%w: unknown validation_op %q for node %s",
			events.ErrPermanent, op, p.NodeID)
	}
}

// The candidate folder of a validation Job: a scratch folder the worker's
// stage-in step writes the node's file into and the runtime container reads,
// read-only.
const (
	candidateScratch         = "candidate"
	candidateDir             = "/candidate"
	candidateCompiledSQLName = "compiled.sql"
	candidateSpecName        = "spec.json"
)

// candidateSQLInput is the recipe's input of p's compiled SQL, as its project's
// compile stored it: the required input model.CandidateInput in the candidate
// folder. The SQL is a member of the compiled code archive that the compile of
// the release it is stored under produced and the worker stamped, so the input
// names that stamp. A request that says nowhere, or a place of another shape,
// is a permanent error.
func candidateSQLInput(p legParams) (recipe.File, error) {
	if p.CandidateArtifactURI == "" {
		return recipe.File{}, fmt.Errorf("%w: candidate_artifact_uri missing from %s validation job params for node %s: "+
			"the release's topology does not say where the node's compiled SQL is; submit the release again",
			events.ErrPermanent, p.op(), p.NodeID)
	}
	stamp, err := artifacts.CompiledSQLStampName(p.CandidateArtifactURI)
	if err != nil {
		return recipe.File{}, fmt.Errorf("%w: node %s: %w", events.ErrPermanent, p.NodeID, err)
	}
	return recipe.File{ID: model.CandidateInput, Scratch: candidateScratch, Name: candidateCompiledSQLName, StampName: stamp}, nil
}

// candidateTablesJSON is p's list of upstream tables the release check built
// in the candidate schema, as the runtime reads it (CANDIDATE_TABLES).
func candidateTablesJSON(p legParams) (string, error) {
	tables := p.CandidateTables
	if tables == nil {
		tables = [][2]string{}
	}
	raw, err := json.Marshal(tables)
	if err != nil {
		return "", fmt.Errorf("%w: encode the candidate tables of node %s: %w", events.ErrPermanent, p.NodeID, err)
	}
	return string(raw), nil
}

// stagedValidationPod is the plan of a validation Job whose runtime reads a
// staged file: the worker stages p.CandidateArtifactURI as input (a dbt node's
// compiled SQL, candidateSQLInput, or a Python node's spec, which is written on
// continuo's side and names no stamp), and the main container gets its path as
// pathEnv and the node's table list as CANDIDATE_TABLES. A python-csv node's
// main container also reads its CSV source's header, through the csv_source
// role.
func stagedValidationPod(main recipe.Container, p legParams, pathEnv string, input recipe.File) (legPlan, error) {
	tables, err := candidateTablesJSON(p)
	if err != nil {
		return legPlan{}, err
	}
	main.Env = append(main.Env,
		recipe.EnvVar{Name: pathEnv, Value: path.Join(candidateDir, input.Name)},
		recipe.EnvVar{Name: "CANDIDATE_TABLES", Value: tables},
	)
	if p.NodeType == pkg_model.NodeTypePythonCsv {
		main.Roles = append(main.Roles, csvSourceRole)
	}
	main.Mounts = append(main.Mounts, recipe.Mount{Scratch: candidateScratch, Path: candidateDir, ReadOnly: true})
	plan := legPlan{pod: pod{scratch: []string{candidateScratch}, main: main}}
	finishPod(&plan.pod)
	plan.input(input, p.CandidateArtifactURI)
	return plan, nil
}

// seedCheckFileName is the name the worker stages a seed's check file under.
const seedCheckFileName = "seed.json"

// seedCheckPod is the plan of a seed's check: the worker stages
// p.CandidateArtifactURI, the seed's check file (compileleg.SeedCheckURI),
// the required input model.CandidateInput, in the candidate folder, and the
// runtime reads it at SEED_CHECK_PATH. The input names no stamp: the
// compile-extras container, which carries no role, wrote the file, and
// continuo's runtime reads it only as data. A p.CandidateArtifactURI of
// another shape is a permanent error. A seed
// of a project the release check did not compile has no check file (an empty
// CandidateArtifactURI): its pod stages nothing, and the runtime only
// confirms its table holds no row.
func seedCheckPod(main recipe.Container, p legParams) (legPlan, error) {
	if p.CandidateArtifactURI == "" {
		return legPlan{pod: onlyPod(main)}, nil
	}
	if _, err := compileleg.ParseSeedCheckURI(p.CandidateArtifactURI); err != nil {
		return legPlan{}, fmt.Errorf("%w: node %s: %w", events.ErrPermanent, p.NodeID, err)
	}
	main.Env = append(main.Env, recipe.EnvVar{Name: "SEED_CHECK_PATH", Value: path.Join(candidateDir, seedCheckFileName)})
	main.Mounts = append(main.Mounts, recipe.Mount{Scratch: candidateScratch, Path: candidateDir, ReadOnly: true})
	plan := legPlan{pod: pod{scratch: []string{candidateScratch}, main: main}}
	finishPod(&plan.pod)
	plan.input(recipe.File{ID: model.CandidateInput, Scratch: candidateScratch, Name: seedCheckFileName}, p.CandidateArtifactURI)
	return plan, nil
}

// onlyPod is the pod of one container, main, with scratch, the scratch folders
// main mounts, and its /tmp.
func onlyPod(main recipe.Container, scratch ...string) pod {
	p := pod{scratch: scratch, main: main}
	finishPod(&p)
	return p
}

// seedBuildPod lays out the plan of a seed-build Job: the team image (the
// release's, by digest when it named one) runs the project's seed-build
// command with the project's login (its verify login when the Job runs a
// fix's code, legParams.runsFixCode) and DBT_TARGET_SCHEMA=<CandidateSchema>, so the
// generate_schema_name macro materializes the seed into the candidate schema.
// ImageTag must be non-empty: the team image must be explicitly versioned.
//
// The seed is built with no rows. The team container runs its command
// through continuo-dbt (withSeedMacros), as one plain command, in a writable
// workdir scratch folder: continuo-dbt copies the project there, adds the
// empty seed load of engine (the install's warehouse engine) to the project
// the command loads (its relative --project-dir, else the copy itself) and
// gives the command CONTINUO_SEED_LOAD_ROWS=none, so dbt creates the seed's
// table with production's types and inserts no row; the mask-setup
// init container (withMask) copies the program from continuo's own image
// first. A seed-build command continuo-dbt cannot add its macro to (an
// absolute or climbing --project-dir) is refused for good, and on Trino,
// whose empty seed load is the seed load macro whose run results continuo-dbt
// checks, so is one that names --no-write-json (copiedProjectDir); a
// seed-build command that names --target-path never reaches a recipe, since
// execution-controller refuses to start on one (commandcfg). The validation
// leg's seed check confirms the table holds no row whatever the team's dbt
// does.
//
// When p.SourceOverlayURI is non-empty (a seed of the project a fix
// changes, in its release check), the worker stages the fix's overlay, the required input
// model.OverlayInput, into the shared folder, the "overlay" initContainer
// (the s3-sidecar image, no storage keys) lays the proposed files out in
// /shared/overlay and writes the paths the fix removes, when it removes any,
// to /shared/overlay-delete-paths (OVERLAY_DELETE_LIST), and continuo-dbt
// lays them over the copy and removes the listed paths, so the proposed CSV
// is what dbt reads.
//
// The team container writes only into scratch folders (withDbtScratch): the
// target folder of continuo-dbt's copy, at the copy of the directory of the
// project's partial_parse.msgpack (partialParsePath), and its log folder.
// When S3_BUCKET is set and the seed reads the candidate parse cache (any
// seed of a candidate release, a seed of the fixed project in a fix's release
// check: readsCandidateParseCache), the worker stages the release's candidate
// parse cache, the optional input model.ParseCacheInput, into the image's
// target folder before the dbt container, and continuo-dbt's copy takes it
// along with the rest of the project, so dbt reuses it; one copy serves every
// seed build and empty run of the release on the worker.
//
// When p.DependentsCheck is set, the "dependents-check" initContainer runs
// last, against the seed's production relation, in report mode whatever mode
// the request names: the leg's result never depends on the check's findings,
// as the runner exits 0 in report mode by itself, and only a crash below the
// runner fails the leg.
func seedBuildPod(p legParams, command []string, partialParsePath, engine string) (legPlan, error) {
	macros := seedMacros{emptySeedEngine: engine, overlay: p.laysFixCode()}
	team, err := teamLegContainer("dbt-job", p)
	if err != nil {
		return legPlan{}, err
	}
	projectDir, err := copiedProjectDir(p.JobName, "builds its seed with no rows for a release check", "seed command", command, macros.readsRunResults())
	if err != nil {
		return legPlan{}, err
	}

	plan := legPlan{pod: pod{main: team}}
	main := &plan.pod.main
	withDbtScratch(&plan.pod, main, partialParsePath, recipe.Mount{Scratch: dbtLogsScratch, Path: dbtLogsDir})
	if p.laysFixCode() {
		withFixOverlay(&plan, main, p)
	}
	withSeedMacros(&plan.pod, command, projectDir, macros, partialParsePath)
	candidateParseCache(&plan, p, partialParsePath)

	if p.DependentsCheck != nil {
		report := *p.DependentsCheck
		report.Mode = seedreload.ReportMode
		check, err := dependentsCheckContainer(report, p.NodeID)
		if err != nil {
			return legPlan{}, err
		}
		plan.pod.inits = append(plan.pod.inits, check)
	}

	finishPod(&plan.pod)
	return plan, nil
}

// teamLegContainer is the container, called name, of a seed build or an empty
// run that runs the project's own dbt: the team image (the release's, by digest
// when it named one), with DBT_TARGET_SCHEMA set to the candidate schema, as
// the base profile. Its login is the releasing project's verify login when the
// Job runs a fix's code (runsFixCode), which no person has reviewed, and
// otherwise the login of the project the node belongs to (legParamsOf). An
// empty ImageTag is refused: the team image must be explicitly versioned. The
// caller sets the command.
func teamLegContainer(name string, p legParams) (recipe.Container, error) {
	if p.ImageTag == "" {
		return recipe.Container{}, fmt.Errorf("%w: image_tag missing from job params of node %s of project %s",
			events.ErrPermanent, p.NodeID, p.ProjectName)
	}
	image, err := dbtTeamImage(p.ProjectName, p.ImageTag, p.ImageDigest)
	if err != nil {
		return recipe.Container{}, err
	}
	return recipe.Container{
		Name:  name,
		Image: image,
		Env: []recipe.EnvVar{
			{Name: "RELEASE_ID", Value: p.ReleaseID},
			{Name: "NODE_ID", Value: p.NodeID},
			{Name: "PROJECT_NAME", Value: p.ProjectName},
			{Name: "SCHEMA", Value: p.SchemaName},
			{Name: "TABLE_NAME", Value: p.TableName},
			{Name: "JOB_NAME", Value: p.JobName},
			{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
		},
		Roles:   []recipe.Role{loginRole(p.runsFixCode())},
		Profile: recipe.ProfileBase,
	}, nil
}

// withFixOverlay adds the overlay of p's fix to plan: the worker stages it, the
// overlay init container lays it out in the shared folder, and team, the
// container that runs continuo-dbt over a copy of the project, reads it there.
func withFixOverlay(plan *legPlan, team *recipe.Container, p legParams) {
	plan.pod.inits = append(plan.pod.inits, overlayContainer())
	plan.pod.scratch = append(plan.pod.scratch, sharedScratch)
	team.Mounts = append(team.Mounts, sharedMount())
	plan.input(overlayInput(p), p.SourceOverlayURI)
}

// candidateParseCache adds the release's candidate parse cache to plan: the
// optional input model.ParseCacheInput, which the worker stages into the
// target folder of the image's project (withDbtScratch) before dbt runs, so
// continuo-dbt's copy takes it along with the rest of the project and dbt
// reuses it. One copy serves every Job of the release on the worker. It adds
// none when S3_BUCKET names no store, and none to a Job of a fix's release
// check that runs no code of the fix (legParams.readsCandidateParseCache): the
// fix's compile wrote that cache from the fix's code.
func candidateParseCache(plan *legPlan, p legParams, partialParsePath string) {
	bucket := os.Getenv("S3_BUCKET")
	if bucket == "" || !p.readsCandidateParseCache() {
		return
	}
	plan.input(recipe.File{ID: model.ParseCacheInput, Scratch: parseCacheScratch,
		Name: path.Base(partialParsePath), Optional: true,
		CacheKey:  "parse-cache/" + p.ProjectName + "/candidate/" + p.ReleaseID,
		StampName: artifacts.ParseCacheCandidateStampName(p.ProjectName, p.ReleaseID)},
		artifacts.ParseCacheCandidateURI(bucket, p.TenantID, p.ProjectName, p.ReleaseID))
}

// overlayDir is where the overlay initContainer lays out a fix's proposed
// files (its OVERLAY_DEST), for the team-image containers to lay over their
// staged project.
const overlayDir = "/shared/overlay"

// overlayArchiveName is the name the worker stages a fix's overlay under in
// the shared folder, and overlayArchive the path the overlay initContainer
// reads it from (its OVERLAY_ARCHIVE).
const (
	overlayArchiveName = "overlay.tar.gz"
	overlayArchive     = sharedDir + "/" + overlayArchiveName
)

// overlayDeleteList is the file the overlay initContainer writes (its
// OVERLAY_DELETE_LIST) when the overlay removes files: one project-relative
// path per line, each a file that must not exist in the staged project. It
// lies outside overlayDir, so laying the overlay over the staged project never
// copies the list into it. An overlay that removes nothing leaves it unwritten.
const overlayDeleteList = "/shared/overlay-delete-paths"

// overlayInput is the recipe's input of a fix's overlay, which the worker
// stages into the shared folder: required, and kept once on the worker for
// every Job of the release that lays it (the compile, each seed build and each
// empty run of the project the fix changes).
func overlayInput(p legParams) recipe.File {
	return recipe.File{ID: model.OverlayInput, Scratch: sharedScratch, Name: overlayArchiveName,
		CacheKey: "overlay/" + p.ProjectName + "/" + p.ReleaseID}
}

// overlayContainer is the "overlay" initContainer of a fix's compile, seed build
// and empty run: the s3-sidecar image, with no storage keys, reads the overlay the
// worker staged (OVERLAY_ARCHIVE), lays the proposed files out in overlayDir
// and writes the paths the fix removes to overlayDeleteList.
func overlayContainer() recipe.Container {
	return recipe.Container{
		Name:    compileleg.OverlayContainer,
		Image:   s3SidecarImage(),
		Command: []string{"python", "/overlay_unpacker.py"},
		Env: []recipe.EnvVar{
			{Name: "OVERLAY_ARCHIVE", Value: overlayArchive},
			{Name: "OVERLAY_DEST", Value: overlayDir},
			{Name: "OVERLAY_DELETE_LIST", Value: overlayDeleteList},
		},
		Mounts:  []recipe.Mount{sharedMount()},
		Profile: recipe.ProfileNonroot,
	}
}

// tableCheckParamsOf maps spec onto the params of a table check's Job. The
// Job asks about one project's tables, so it runs with that project's own
// login, whatever project the release check releases: a login sees only the
// tables it may use. It builds no node, so it names no node type.
func tableCheckParamsOf(spec deploy.ValidationJobSpec) legParams {
	return legParams{
		TenantID:    spec.TenantID,
		JobName:     spec.JobName,
		ReleaseID:   spec.ReleaseID,
		NodeID:      spec.NodeID,
		ProjectName: spec.ProjectName,
		Project:     spec.ProjectName,
		Fix:         spec.Fix,
		Tables:      spec.Tables,
	}
}

// tableCheckPod is the pod of a table check's Job: the validation image's
// tables_exist op, which answers which of TABLES production holds, with the
// project's warehouse login. It reads and writes no file and names no
// candidate schema.
func tableCheckPod(p legParams) (legPlan, error) {
	if len(p.Tables) == 0 {
		return legPlan{}, fmt.Errorf("%w: the table check of project %s names no table", events.ErrPermanent, p.ProjectName)
	}
	image, err := validationImage("the table check of project " + p.ProjectName)
	if err != nil {
		return legPlan{}, err
	}
	tables, err := json.Marshal(p.Tables)
	if err != nil {
		return legPlan{}, fmt.Errorf("encode the tables of project %s: %w", p.ProjectName, err)
	}
	main := recipe.Container{
		Name:    "dbt-job",
		Image:   image,
		Command: recipe.ValidationCommand(),
		Env: []recipe.EnvVar{
			{Name: "RELEASE_ID", Value: p.ReleaseID},
			{Name: "NODE_ID", Value: p.NodeID},
			{Name: "PROJECT_NAME", Value: p.ProjectName},
			{Name: "JOB_NAME", Value: p.JobName},
			{Name: recipe.ValidationOpEnv, Value: tablesExistOp},
			{Name: "TABLES", Value: string(tables)},
		},
		Roles:   []recipe.Role{warehouseRole},
		Profile: recipe.ProfileNonroot,
	}
	return legPlan{pod: onlyPod(main)}, nil
}
