package recipes

import (
	"path"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// The ops of the validation runtime in an empty run: the empty SQL step's
// (recipe.EmptySQLOp), the copy of a snapshot's production table and the read
// of the new table's columns.
const (
	copyIfExistsOp = "copy_if_exists"
	readColumnsOp  = "read_columns"
)

// The init containers of an empty run after the empty SQL step
// (recipe.EmptySQLContainer).
const (
	copyProductionContainer = "copy-production"
	dbtEmptyRunContainer    = "dbt-empty-run"
)

// The empty-run scratch folder holds the one file the empty SQL step writes and
// the project's dbt and the read of the columns read: the node's SQL, on the
// tables of the candidate schema, that returns no row.
const (
	emptyRunScratch = "empty-run"
	emptyRunDir     = "/empty-run"
	emptyRunSQL     = emptyRunDir + "/node.sql"
)

// runsTeamsDbt reports whether p's validation is an empty run: the project's
// own dbt builds the node's table with no rows. It is one for a dbt model or
// snapshot built from its compiled SQL, when the request carries dbt's names of
// the node and the worker runs the empty SQL step. A worker of an earlier
// protocol gets the Job the validation runtime runs alone, and so does a
// request a release-controller of an earlier version sent.
func (p legParams) runsTeamsDbt() bool {
	dbtRelation := p.NodeType == pkg_model.NodeTypeDbtModel || p.NodeType == pkg_model.NodeTypeDbtSnapshot
	return dbtRelation && p.op() == pkg_model.ValidationOpBuildFromSQL && p.WorkerProtocol >= workerprotocol.EmptyRunVersion &&
		p.ManifestUniqueID != "" && p.OriginalFilePath != "" && p.DbtName != ""
}

// emptyRunPod lays out the plan of an empty run, the Job that builds the empty
// table of a dbt model or snapshot with the project's own dbt, so the table is
// what the project's materialization, settings and macros make of it:
//
//  1. The empty SQL step (recipe.EmptySQLContainer): the validation runtime
//     points each table of CANDIDATE_TABLES at the candidate schema in the
//     node's compiled SQL, the input model.CandidateInput, and writes a select
//     over it that returns no row into the empty-run folder. It holds no login.
//  2. For a snapshot, copy-production: the validation runtime copies the
//     columns of production's table, when there is one, into an empty table of
//     the candidate schema, so the snapshot adds to it as it does in production.
//  3. dbt-empty-run: the team image (the release's, by digest when it named
//     one) runs command, the project's own run or snapshot command, through
//     continuo-dbt, in a writable copy of the project, with
//     DBT_TARGET_SCHEMA=<CandidateSchema>. continuo-dbt puts the SQL of step 1
//     in the place of the node's own, and no hook and no grant runs
//     (execution-controller/cmd/continuo-dbt).
//  4. The main container, dbt-job: the validation runtime reads the columns of
//     the table dbt built and prints them in its result block. For a model it
//     also reads the columns the SQL of step 1 gives, and compares the two: dbt
//     creates the table of a model with an enforced dbt contract with the types
//     it declares, so a column can be too small for its own SQL. A known larger
//     size fails the Job, and one that is not known gives a warning in the block.
//     A snapshot has no dbt contract: its table starts as a copy of production's.
//
// Steps 2 to 4 carry one login (loginRole), so the warehouse shows one owner of
// the table, and only step 3 runs the team's code. The dbt container writes
// only into scratch folders (withDbtScratch), and reads the release's candidate
// parse cache as a seed build does (candidateParseCache). In a fix's release
// check, a node of the project the fix changes is built from the project with
// the fix's overlay laid over it (withFixOverlay). A command continuo-dbt cannot
// run over the copy (an absolute or climbing --project-dir) is refused for good
// (copiedProjectDir).
func emptyRunPod(p legParams, command []string, partialParsePath string) (legPlan, error) {
	runtime, err := validationImage("node " + p.NodeID)
	if err != nil {
		return legPlan{}, err
	}
	candidateSQL, err := candidateSQLInput(p)
	if err != nil {
		return legPlan{}, err
	}
	tables, err := candidateTablesJSON(p)
	if err != nil {
		return legPlan{}, err
	}
	projectDir, err := copiedProjectDir(p.JobName, "builds its node with no rows for a release check", "dbt command", command, false)
	if err != nil {
		return legPlan{}, err
	}
	team, err := teamLegContainer(dbtEmptyRunContainer, p)
	if err != nil {
		return legPlan{}, err
	}

	var plan legPlan
	plan.pod.scratch = []string{candidateScratch, emptyRunScratch}
	plan.input(candidateSQL, p.CandidateArtifactURI)

	options := []string{"--workdir=" + overlayWorkDir}
	if p.laysFixCode() {
		withFixOverlay(&plan, &team, p)
		options = overlayOptions(overlayWorkDir)
	}
	options = append(options, "--empty-run="+emptyRunSQL, "--node="+p.ManifestUniqueID, "--node-file="+p.OriginalFilePath)
	if projectDir != "" {
		options = append(options, "--project-dir="+projectDir)
	}
	withDbtScratch(&plan.pod, &team, partialParsePath, recipe.Mount{Scratch: dbtLogsScratch, Path: dbtLogsDir})
	inProjectCopy(&plan.pod, &team, continuoDbtCommand(options, command), partialParsePath)
	team.Mounts = append(team.Mounts, recipe.Mount{Scratch: emptyRunScratch, Path: emptyRunDir, ReadOnly: true})
	candidateParseCache(&plan, p, partialParsePath)

	plan.pod.inits = append(plan.pod.inits, recipe.Container{
		Name: recipe.EmptySQLContainer, Image: runtime, Command: recipe.ValidationCommand(),
		Env: append(runtimeEnv(recipe.EmptySQLOp, p),
			recipe.EnvVar{Name: "CANDIDATE_SQL_PATH", Value: path.Join(candidateDir, candidateCompiledSQLName)},
			recipe.EnvVar{Name: "CANDIDATE_TABLES", Value: tables},
			recipe.EnvVar{Name: "EMPTY_SQL_PATH", Value: emptyRunSQL}),
		Mounts: []recipe.Mount{
			{Scratch: candidateScratch, Path: candidateDir, ReadOnly: true},
			{Scratch: emptyRunScratch, Path: emptyRunDir}},
		Profile: recipe.ProfileNonroot,
	})
	login := []recipe.Role{loginRole(p.runsFixCode())}
	if p.NodeType == pkg_model.NodeTypeDbtSnapshot {
		plan.pod.inits = append(plan.pod.inits, recipe.Container{
			Name: copyProductionContainer, Image: runtime, Command: recipe.ValidationCommand(),
			Env:     append(runtimeEnv(copyIfExistsOp, p), recipe.EnvVar{Name: "PROD_SCHEMA", Value: p.SchemaName}),
			Roles:   login,
			Profile: recipe.ProfileNonroot,
		})
	}
	plan.pod.inits = append(plan.pod.inits, team)
	plan.pod.main = recipe.Container{
		Name: "dbt-job", Image: runtime, Command: recipe.ValidationCommand(),
		Env: runtimeEnv(readColumnsOp, p), Roles: login, Profile: recipe.ProfileNonroot,
	}
	if p.NodeType == pkg_model.NodeTypeDbtModel {
		plan.pod.main.Env = append(plan.pod.main.Env, recipe.EnvVar{Name: "EMPTY_SQL_PATH", Value: emptyRunSQL})
		plan.pod.main.Mounts = []recipe.Mount{{Scratch: emptyRunScratch, Path: emptyRunDir, ReadOnly: true}}
	}
	finishPod(&plan.pod)
	return plan, nil
}

// runtimeEnv is the environment every container of the validation runtime in an
// empty run gets for op.
func runtimeEnv(op string, p legParams) []recipe.EnvVar {
	return []recipe.EnvVar{
		{Name: recipe.ValidationOpEnv, Value: op},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
	}
}
