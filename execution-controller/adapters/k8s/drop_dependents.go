package k8s

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	validationmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// dropContainer is the name of the drop Job's only container.
	dropContainer = "drop-dependents"
	// dropAppLabel is the app label of a drop Job. The Job watch selects
	// JobSelector, which a drop Job does not match, so its lifecycle is owned
	// here and is never mistaken for an attempt.
	dropAppLabel = "continuo-dependents-drop"
	// dropDeadline is how long a drop pod may run before Kubernetes ends it.
	// It is shorter than the 40 s the worker reports allow the whole drop
	// (workerreports.DropTimeout), so a drop that runs to this deadline still
	// leaves time to read its pod's log.
	dropDeadline = 30 * time.Second
	// dropJobTTL is how long a finished drop Job stays if its deletion fails.
	dropJobTTL = int32(120)
	// maxDropJobNameLen keeps a drop Job name (this head, "-" and the 5
	// characters Kubernetes adds), which Kubernetes copies into the pod's
	// job-name label, under that label's 63 characters.
	maxDropJobNameLen = 52
)

// dependentsDropper drops the objects that read a seed's table through a
// short-lived Job of the validation image.
type dependentsDropper struct {
	client    *K8sClient
	namespace string
	logger    *slog.Logger
}

var _ ports.DependentsDropper = (*dependentsDropper)(nil)

// NewDependentsDropper returns a DependentsDropper that runs each drop as a
// Job in namespace and deletes the Job once it has read the drop's log.
func NewDependentsDropper(client *K8sClient, namespace string, logger *slog.Logger) ports.DependentsDropper {
	return &dependentsDropper{client: client, namespace: namespace, logger: logger}
}

// DropDependents runs the drop's Job and reads, from the block it prints
// last, what it did to each object (dropsOf).
func (p *dependentsDropper) DropDependents(ctx context.Context, req ports.DropRequest) ([]seedreload.Drop, error) {
	log, err := p.run(ctx, req)
	if err != nil {
		return nil, err
	}
	return dropsOf(log)
}

// run creates a drop Job of its own, waits for it to end, reads its log and
// deletes it. Kubernetes completes the Job's name from its generateName, so
// two drops of one attempt (one exit record handled on a worker's old
// connection and on its new one) never share a Job, and the end of one never
// deletes the Job the other waits on.
func (p *dependentsDropper) run(ctx context.Context, req ports.DropRequest) (string, error) {
	spec, err := dropJob(req, p.namespace)
	if err != nil {
		return "", err
	}
	job, err := p.client.clientset.BatchV1().Jobs(p.namespace).Create(ctx, spec, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("create drop job %s: %w", spec.GenerateName, err)
	}
	defer func() {
		// The caller's context may have ended; the Job is deleted regardless.
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := p.client.deleteJob(delCtx, p.namespace, job.Name); err != nil {
			p.logger.WarnContext(ctx, "Failed to delete the drop Job; its TTL removes it", "job_name", job.Name, "error", err)
		}
	}()
	failed, err := p.wait(ctx, job.Name)
	if err != nil {
		return "", err
	}
	log, err := p.client.GetContainerLog(ctx, p.namespace, job.Name, dropContainer)
	if err != nil {
		return "", fmt.Errorf("read the log of drop job %s: %w", job.Name, err)
	}
	if failed && strings.TrimSpace(log) == "" {
		return "", fmt.Errorf("drop job %s failed and printed nothing", job.Name)
	}
	return log, nil
}

// wait polls the Job until it ends and reports whether it failed.
func (p *dependentsDropper) wait(ctx context.Context, jobName string) (failed bool, err error) {
	ticker := time.NewTicker(schemaOpJobPollInterval)
	defer ticker.Stop()
	for {
		job, err := p.client.clientset.BatchV1().Jobs(p.namespace).Get(ctx, jobName, metav1.GetOptions{})
		switch {
		case err == nil:
			if succeeded, failed := schemaOpJobTerminal(job); succeeded || failed {
				return failed && !succeeded, nil
			}
		case apierrors.IsNotFound(err):
			return false, fmt.Errorf("drop job %s disappeared before it ended", jobName)
		default:
			return false, fmt.Errorf("get drop job %s: %w", jobName, err)
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("drop job %s did not end: %w", jobName, ctx.Err())
		case <-ticker.C:
		}
	}
}

// dropsOf is what the drop block that log holds says the drop did to each
// object: each dropped object, then each it failed to drop, then each it
// skipped. A block whose reason is drop_failed still names the others. An
// error is returned when log holds no drop block, or a block that tried no
// object (the warehouse was not reached, its listing failed, the op could
// not run), whose message the error carries.
func dropsOf(log string) ([]seedreload.Drop, error) {
	_, raw := validationresult.Split(log)
	if raw == "" {
		return nil, errors.New("the drop printed no result")
	}
	p, err := validationresult.ParseWarehouseRead([]byte(raw))
	if err != nil || p.Op != validationresult.OpDropDependents {
		return nil, errors.New("the drop printed no drop result")
	}
	if p.Status != "success" && p.Reason != validationresult.ReasonDropFailed {
		msg := strings.TrimSpace(p.Message)
		if msg == "" {
			msg = "the drop tried no object"
		}
		return nil, errors.New(msg)
	}
	drops := make([]seedreload.Drop, 0, len(p.Dropped)+len(p.Failed)+len(p.Skipped))
	for _, d := range p.Dropped {
		drops = append(drops, seedreload.Drop{Schema: d.Schema, Name: d.Name, Kind: d.Kind, Outcome: seedreload.DropDropped})
	}
	for _, f := range p.Failed {
		drops = append(drops, seedreload.Drop{Schema: f.Schema, Name: f.Name, Kind: f.Kind, Outcome: seedreload.DropFailed, Error: f.Error})
	}
	for _, s := range p.Skipped {
		schema, name, _ := strings.Cut(strings.TrimSpace(s), ".")
		drops = append(drops, seedreload.Drop{Schema: schema, Name: name, Outcome: seedreload.DropSkipped})
	}
	return drops, nil
}

// dropJob builds the Job that drops req.Objects: the validation image's
// runner with VALIDATION_OP=drop_dependents, the seed's relation as
// PROD_SCHEMA and TABLE_NAME, the objects as DROP_DEPENDENTS_OBJECTS, the
// relation as NODE_ID and the warehouse Secret. The error wraps
// events.ErrPermanent when VALIDATION_IMAGE or the warehouse Secret is not
// configured.
func dropJob(req ports.DropRequest, namespace string) (*batchv1.Job, error) {
	nodeID := req.Schema + "." + req.Table
	image := os.Getenv("VALIDATION_IMAGE")
	if image == "" {
		return nil, fmt.Errorf("%w: VALIDATION_IMAGE not configured (set it to the matching continuo-python-runtime-<engine> image) for the drop of the objects that read %s",
			events.ErrPermanent, nodeID)
	}
	whFrom, err := warehouseSecretEnvFrom("the drop of the objects that read " + nodeID)
	if err != nil {
		return nil, err
	}
	container := corev1.Container{
		Name:            dropContainer,
		Image:           image,
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         validationmodel.ValidationCommand("", ""),
		Env: []corev1.EnvVar{
			{Name: "VALIDATION_OP", Value: "drop_dependents"},
			{Name: "PROD_SCHEMA", Value: req.Schema},
			{Name: "TABLE_NAME", Value: req.Table},
			{Name: "DROP_DEPENDENTS_OBJECTS", Value: jsonNames(req.Objects)},
			{Name: "NODE_ID", Value: nodeID},
		},
		EnvFrom:         whFrom,
		SecurityContext: nonrootProfile(),
	}
	backoffLimit := int32(0)
	ttl := dropJobTTL
	deadline := int64(dropDeadline / time.Second)
	labels := map[string]string{"app": dropAppLabel}
	spec := jobPodSpec()
	spec.Containers = []corev1.Container{container}
	withTmps(&spec)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{GenerateName: dropJobName(req.JobName) + "-", Namespace: namespace, Labels: labels},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       spec,
			},
		},
	}, nil
}

// dropJobName derives the head of the drop Job's name from the attempt's Job
// name: deterministic, DNS-1123-safe and at most maxDropJobNameLen
// characters, to which Kubernetes adds "-" and a 5-character suffix. A longer
// name keeps a readable head and a 10-character digest of the parent, so two
// parents that share a head never share a drop.
func dropJobName(parent string) string {
	name := "drop-" + sanitizeK8sName(parent)
	if len(name) <= maxDropJobNameLen {
		return name
	}
	digest := sha256.Sum256([]byte(parent))
	suffix := hex.EncodeToString(digest[:])[:10]
	head := strings.TrimRight(name[:maxDropJobNameLen-len(suffix)-1], "-")
	return head + "-" + suffix
}
