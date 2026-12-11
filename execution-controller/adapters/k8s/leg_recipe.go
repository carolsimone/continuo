package k8s

import (
	"errors"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	corev1 "k8s.io/api/core/v1"
)

// legPlan is the pod of a release check leg's Job, the files the worker
// stages for it (into and out of the pod's scratch folders) and where
// execution-controller keeps each one, by the recipe's id for it.
type legPlan struct {
	spec    corev1.PodSpec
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
}

// LegRecipe returns the recipe of the Job of one release check leg (a node's
// validation or seed build, or a release's compile), which the worker
// follows, with where execution-controller keeps each file it names. The
// worker stages every file the leg reads and writes, so no container holds
// continuo's storage keys: a validation's node file (model.CandidateInput), a
// fix's overlay (model.OverlayInput) and a seed build's candidate parse cache
// (model.ParseCacheInput) in, a compile's manifest, compiled code archive,
// compile extras and parse caches out. The one container that holds storage
// keys is a python-csv node's validation runtime, which reads its own CSV
// source's header with the Job storage keys, by Secret and key. The Job
// carries the labels of the leg (app=dbt-job, mode, release-id, node-id,
// project_name, and schema_name and table_name for a node), its start timeout
// is the observer's and its deadline the start timeout plus the leg's
// timeout; a leg of a fix's release check (one that lays a fix's overlay
// over the project) is marked as one (recipe.Job.Fix), and each file a Job
// of the worker's cluster produced is named by the stamp name the worker
// stamped it under (the stamp names of service/artifacts). A request whose Job
// cannot run (an undeclared node type, an
// unknown validation op, a changed node with no compiled SQL, a team image
// with no tag, a manifest URI that names no manifest, no validation image or
// warehouse Secret) and a mode that is no leg are refused, permanently.
func (d *Deployer) LegRecipe(mode model.Mode, spec deploy.ValidationJobSpec) (workerconn.RunPlan, error) {
	kind, ok := legKinds[mode]
	if !ok {
		return workerconn.RunPlan{}, errors.Join(pkgevents.ErrPermanent, fmt.Errorf("a %s deployment is no release check leg", mode))
	}
	params, err := legParams(mode, spec, d.namespace)
	if err != nil {
		return workerconn.RunPlan{}, err
	}
	var plan legPlan
	switch mode {
	case model.ModeValidation:
		plan, err = buildValidationPodSpec(params)
	case model.ModeSeedBuild:
		plan, err = buildSeedBuildPodSpec(params,
			d.client.commands.SeedBuildCommand(params.ProjectName, params.TableName, params.CandidateSchema),
			d.client.commands.PartialParsePath(params.ProjectName))
	default:
		plan, err = buildCompilePodSpec(params, d.client.commands.CompileCommand(params.ProjectName),
			d.client.commands.ParseCommand(params.ProjectName))
	}
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("failed to build %s pod spec: %w", mode, err)
	}
	r, err := recipeFromPodSpec(plan.spec)
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: %w", params.JobName, err)
	}
	startTimeout, err := recipeSeconds(int64(d.startTimeout.Seconds()))
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: start timeout: %w", params.JobName, err)
	}
	deadline, err := recipeSeconds(d.deadline(d.legTimeout))
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: deadline: %w", params.JobName, err)
	}
	r.Job = recipe.Job{Name: params.JobName, Kind: kind, Labels: legJobLabels(mode, params),
		StartTimeoutSeconds: startTimeout, DeadlineSeconds: deadline, StopOnStartError: true,
		Fix: params.SourceOverlayURI != ""}
	r.Inputs, r.Outputs = plan.inputs, plan.outputs
	return workerconn.RunPlan{Recipe: r, Files: plan.files}, nil
}

// legParams maps spec onto the params of a leg's Job. A validation's or seed
// build's node type must be one the vocabulary declares; a compile, which
// builds no node, may name none.
func legParams(mode model.Mode, spec deploy.ValidationJobSpec, namespace string) (ValidationJobParams, error) {
	if mode == model.ModeCompile {
		return compileParamsFromSpec(spec, namespace)
	}
	nodeType, err := pkg_model.ParseNodeType(spec.NodeType)
	if err != nil {
		return ValidationJobParams{}, fmt.Errorf("invalid node type %q: %w", spec.NodeType, errors.Join(err, pkgevents.ErrPermanent))
	}
	return ValidationJobParams{
		JobName:              spec.JobName,
		ReleaseID:            spec.ReleaseID,
		NodeID:               spec.NodeID,
		ProjectName:          spec.ProjectName,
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
		Namespace:            namespace,
	}, nil
}

// legJobLabels are the labels of a leg's Job and its pod: app=dbt-job, the
// leg's mode, its release and node and its project, and, for a node's
// validation or seed build, its schema and table, each a valid label value.
func legJobLabels(mode model.Mode, p ValidationJobParams) map[string]string {
	labels := map[string]string{
		"app":          "dbt-job",
		"mode":         string(mode),
		"release-id":   sanitizeK8sLabel(p.ReleaseID),
		"node-id":      sanitizeK8sLabel(p.NodeID),
		"project_name": p.ProjectName,
	}
	if mode != model.ModeCompile {
		labels["schema_name"] = p.SchemaName
		labels["table_name"] = sanitizeK8sLabel(p.TableName)
	}
	return labels
}
