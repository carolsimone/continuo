package k8s

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// JobSelector matches the label every Job execution-controller created itself,
// and every pod of one, carries, and leaves out the Jobs the worker created
// (recipe.WorkerLabel), which the worker follows itself; the Job watch
// observes exactly these.
const JobSelector = "app=dbt-job,!" + recipe.WorkerLabel

// Deployer adapts the K8sClient to the domain deploy.Deployer port and writes
// the recipes of the Jobs the worker runs. It holds the namespace and the
// deadlines of the Jobs, so those infrastructure concerns stay out of the
// domain and application layers.
type Deployer struct {
	client    *K8sClient
	namespace string
	// startTimeout is the start timeout every Job's deadline includes, since
	// Kubernetes counts it from the Job's start; legTimeout is how long a
	// release leg's container may run.
	startTimeout time.Duration
	legTimeout   time.Duration
}

// NewDeployer wires a domain Deployer to the given K8s client and namespace.
// A task's Job runs up to startTimeout plus the task's own timeout, a release
// check leg's up to startTimeout plus legTimeout.
func NewDeployer(client *K8sClient, namespace string, startTimeout, legTimeout time.Duration) *Deployer {
	return &Deployer{client: client, namespace: namespace, startTimeout: startTimeout, legTimeout: legTimeout}
}

// Deploy maps the domain JobSpec to K8s job params and creates the Job of
// the attempt. A node type the vocabulary does not declare, or the unknown-external one
// no command builds, is deploy.ErrInvalidNodeType and a dispatch without a
// timeout deploy.ErrMalformedDispatch; neither can ever succeed.
func (d *Deployer) Deploy(ctx context.Context, spec deploy.JobSpec) error {
	params, err := d.queryParams(spec)
	if err != nil {
		return err
	}
	return d.client.CreateQueryJob(ctx, params)
}

// queryParams maps spec onto the params of the Job of one attempt, its
// deadline included. A node type the vocabulary does not declare is
// deploy.ErrInvalidNodeType and a dispatch without a timeout
// deploy.ErrMalformedDispatch, both permanent.
func (d *Deployer) queryParams(spec deploy.JobSpec) (JobParams, error) {
	nodeType, err := pkg_model.ParseNodeType(spec.NodeType)
	if err != nil {
		return JobParams{}, fmt.Errorf("%w: %w: %w", pkgevents.ErrPermanent, deploy.ErrInvalidNodeType, err)
	}
	if spec.TimeoutSeconds <= 0 {
		return JobParams{}, fmt.Errorf("%w: timeout_seconds %d for Job %s", errors.Join(deploy.ErrMalformedDispatch, pkgevents.ErrPermanent),
			spec.TimeoutSeconds, spec.JobName)
	}
	params := jobParamsFromSpec(spec, nodeType, d.namespace)
	params.ActiveDeadlineSeconds = d.deadline(time.Duration(spec.TimeoutSeconds) * time.Second)
	return params, nil
}

// deadline is a Job's activeDeadlineSeconds for a container that may run for
// timeout: Kubernetes counts from the Job's start, so the start timeout is
// added.
func (d *Deployer) deadline(timeout time.Duration) int64 {
	return int64((d.startTimeout + timeout).Seconds())
}

// jobParamsFromSpec maps the domain JobSpec onto the K8s query-job params.
func jobParamsFromSpec(spec deploy.JobSpec, nodeType pkg_model.NodeType, namespace string) JobParams {
	return JobParams{
		JobName:         spec.JobName,
		TaskID:          spec.TaskID,
		RunID:           spec.RunID,
		ScheduleName:    spec.ScheduleName,
		ProjectName:     spec.ProjectName,
		SchemaName:      spec.SchemaName,
		TableName:       spec.TableName,
		Namespace:       namespace,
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

// compileParamsFromSpec maps the domain ValidationJobSpec to K8s
// ValidationJobParams for a compile Job. An empty node type is not an error
// here: a compile Job builds no node (it compiles the whole project). A node
// type the vocabulary does not declare is permanent.
func compileParamsFromSpec(spec deploy.ValidationJobSpec, namespace string) (ValidationJobParams, error) {
	var nodeType pkg_model.NodeType
	if spec.NodeType != "" {
		var err error
		nodeType, err = pkg_model.ParseNodeType(spec.NodeType)
		if err != nil {
			return ValidationJobParams{}, fmt.Errorf("invalid node type %q: %w", spec.NodeType, errors.Join(err, pkgevents.ErrPermanent))
		}
	}
	return ValidationJobParams{
		JobName:             spec.JobName,
		ReleaseID:           spec.ReleaseID,
		NodeID:              spec.NodeID,
		ProjectName:         spec.ProjectName,
		NodeType:            nodeType,
		ImageTag:            spec.ImageTag,
		ImageDigest:         spec.ImageDigest,
		ManifestS3URI:       spec.ManifestS3URI,
		CandidateSchema:     spec.CandidateSchema,
		ParseProdS3URI:      spec.ParseProdS3URI,
		ParseCandidateS3URI: spec.ParseCandidateS3URI,
		SourceOverlayURI:    spec.SourceOverlayURI,
		Namespace:           namespace,
	}, nil
}

var _ deploy.Deployer = (*Deployer)(nil)
