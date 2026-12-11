package k8s

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"reflect"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	corev1 "k8s.io/api/core/v1"
)

var _ ports.RecipeBuilder = (*Deployer)(nil)

// TaskRecipe returns the recipe of the Job of one attempt of a task, which
// the worker follows, a dbt task's whatever its operation or a Python node's
// run or build, with where execution-controller keeps each file it names. It
// is built from the same code as the Job Deploy creates, so the labels, the
// containers and their names, commands, environment, folders and security
// profiles are the ones Deploy gives the Job: for a dbt task, the
// continuo-dbt-setup init container of a seed load that runs continuo-dbt,
// the dependents-check init container of a seed load that carries a
// dependents check, and the dbt container; for a Python node, its one
// python-job container. One change for a dbt task: in place of the
// hydrate-parse-cache init container, the recipe names the parse cache of the
// project's image as an optional input (model.ParseCacheInput), which the
// worker stages into the dbt container's target folder, so the pod holds no
// storage keys; with no S3_BUCKET it names none. The recipe's deadline is the
// Job's activeDeadlineSeconds and its start timeout the observer's. A
// dispatch Deploy refuses is refused the same way.
func (d *Deployer) TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error) {
	params, err := d.queryParams(spec)
	if err != nil {
		return workerconn.RunPlan{}, err
	}
	podSpec, err := d.taskPodSpec(params)
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("failed to build pod spec: %w", err)
	}
	r, err := recipeFromPodSpec(podSpec)
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: %w", spec.JobName, err)
	}
	startTimeout, err := recipeSeconds(int64(d.startTimeout.Seconds()))
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: start timeout: %w", spec.JobName, err)
	}
	deadline, err := recipeSeconds(params.ActiveDeadlineSeconds)
	if err != nil {
		return workerconn.RunPlan{}, fmt.Errorf("job %s: deadline: %w", spec.JobName, err)
	}
	r.Job = recipe.Job{
		Name: params.JobName, Kind: recipe.KindTask, Labels: queryJobLabels(params),
		StartTimeoutSeconds: startTimeout, DeadlineSeconds: deadline, StopOnStartError: true,
	}
	plan := workerconn.RunPlan{Recipe: r}
	if bucket := os.Getenv("S3_BUCKET"); bucket != "" && !params.NodeType.IsPython() {
		image := artifacts.ParseCacheImage(params.ImageTag, params.ImageDigest)
		plan.Recipe.Inputs = []recipe.File{{ID: model.ParseCacheInput, Scratch: parseCacheVolume,
			Name: path.Base(d.client.commands.PartialParsePath(params.ProjectName)), Optional: true,
			CacheKey:  "parse-cache/" + params.ProjectName + "/" + image,
			StampName: artifacts.ParseCacheProdStampName(params.ProjectName, params.ImageTag, params.ImageDigest)}}
		plan.Files = map[string]workerconn.FilePlace{model.ParseCacheInput: {
			Location: artifacts.ParseCacheProdURI(bucket, params.ProjectName, params.ImageTag, params.ImageDigest)}}
	}
	return plan, nil
}

// taskPodSpec is the pod spec of a task's attempt as its recipe holds it: a
// Python node's pod (buildPythonPodSpec), or a dbt task's pod with no
// hydrate-parse-cache init container, the worker staging the parse cache.
func (d *Deployer) taskPodSpec(params JobParams) (corev1.PodSpec, error) {
	if params.NodeType.IsPython() {
		return buildPythonPodSpec(params)
	}
	argv, err := d.client.commands.NodeCommand(params.ProjectName, params.Operation, params.NodeType, params.TableName)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	return dbtPodSpec(params, argv, d.client.commands.PartialParsePath(params.ProjectName), false)
}

// recipeSeconds is seconds as a recipe holds it; a value that is not
// positive or does not fit is permanent.
func recipeSeconds(seconds int64) (uint32, error) {
	if seconds <= 0 || seconds > math.MaxUint32 {
		return 0, fmt.Errorf("%w: %d seconds is not a recipe's time limit", pkgevents.ErrPermanent, seconds)
	}
	return uint32(seconds), nil
}

// errNotARecipe is the error recipeFromPodSpec returns, wrapped, for a pod
// spec part a recipe cannot hold. It is a fault in this adapter, so it is
// permanent.
var errNotARecipe = errors.Join(errors.New("the pod spec holds what a recipe cannot"), pkgevents.ErrPermanent)

// recipeFromPodSpec returns the recipe of spec, a pod spec jobPodSpec began:
// its emptyDir volumes as scratch folders and each container, init then main,
// with its profile. A recipe holds no pull policy: the worker pulls a
// container's image only when the node lacks it, which runs the same image
// as any other policy for an image named by digest (a team's image whose
// digest its release recorded, continuo's images in a published chart); an
// image named by tag runs what the node holds of that tag. A volume that is not a
// plain emptyDir, an environment value read from a Secret or a ConfigMap, an
// envFrom other than a whole Secret, a security context that is not one of
// the three profiles, and any container field a recipe has no place for are
// errNotARecipe.
func recipeFromPodSpec(spec corev1.PodSpec) (recipe.Recipe, error) {
	r := recipe.Recipe{Version: recipe.Version}
	for _, v := range spec.Volumes {
		if v.EmptyDir == nil || !reflect.DeepEqual(*v.EmptyDir, corev1.EmptyDirVolumeSource{}) {
			return recipe.Recipe{}, fmt.Errorf("%w: volume %s is not a plain emptyDir", errNotARecipe, v.Name)
		}
		r.Scratch = append(r.Scratch, v.Name)
	}
	for _, list := range []struct {
		containers []corev1.Container
		init       bool
	}{{spec.InitContainers, true}, {spec.Containers, false}} {
		for _, c := range list.containers {
			rc, err := recipeContainer(c, list.init)
			if err != nil {
				return recipe.Recipe{}, err
			}
			r.Containers = append(r.Containers, rc)
		}
	}
	return r, nil
}

func recipeContainer(c corev1.Container, init bool) (recipe.Container, error) {
	plain := c
	plain.Name, plain.Image, plain.Command, plain.Env, plain.EnvFrom = "", "", nil, nil, nil
	plain.VolumeMounts, plain.SecurityContext, plain.ImagePullPolicy = nil, nil, ""
	if !reflect.DeepEqual(plain, corev1.Container{}) {
		return recipe.Container{}, fmt.Errorf("%w: container %s sets a field a recipe has no place for", errNotARecipe, c.Name)
	}
	profile, ok := profileOf(c.SecurityContext)
	if !ok {
		return recipe.Container{}, fmt.Errorf("%w: container %s has a security context that is no profile", errNotARecipe, c.Name)
	}
	rc := recipe.Container{Name: c.Name, Init: init, Image: c.Image, Command: c.Command, Profile: profile}
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			if len(rc.SecretKeys) > 0 {
				return recipe.Container{}, fmt.Errorf("%w: container %s sets %s after a value read from a Secret key", errNotARecipe, c.Name, e.Name)
			}
			rc.Env = append(rc.Env, recipe.EnvVar{Name: e.Name, Value: e.Value})
			continue
		}
		key, ok := secretKeyOf(e)
		if !ok {
			return recipe.Container{}, fmt.Errorf("%w: container %s reads %s from elsewhere", errNotARecipe, c.Name, e.Name)
		}
		rc.SecretKeys = append(rc.SecretKeys, key)
	}
	for _, from := range c.EnvFrom {
		if from.SecretRef == nil || from.ConfigMapRef != nil || from.Prefix != "" || from.SecretRef.Optional != nil {
			return recipe.Container{}, fmt.Errorf("%w: container %s takes its environment from something other than a whole Secret", errNotARecipe, c.Name)
		}
		rc.Secrets = append(rc.Secrets, from.SecretRef.Name)
	}
	for _, m := range c.VolumeMounts {
		if m.SubPath != "" || m.SubPathExpr != "" || m.MountPropagation != nil || m.RecursiveReadOnly != nil {
			return recipe.Container{}, fmt.Errorf("%w: container %s mounts %s with options a recipe has no place for", errNotARecipe, c.Name, m.Name)
		}
		rc.Mounts = append(rc.Mounts, recipe.Mount{Scratch: m.Name, Path: m.MountPath, ReadOnly: m.ReadOnly})
	}
	return rc, nil
}

// secretKeyOf is the secret key of the recipe that e, an environment value
// read from elsewhere, is: one that reads a key of a Secret that must exist,
// and nothing else.
func secretKeyOf(e corev1.EnvVar) (recipe.SecretKey, bool) {
	ref := e.ValueFrom.SecretKeyRef
	if ref == nil || ref.Optional != nil || e.Value != "" ||
		!reflect.DeepEqual(*e.ValueFrom, corev1.EnvVarSource{SecretKeyRef: ref}) {
		return recipe.SecretKey{}, false
	}
	return recipe.SecretKey{Env: e.Name, Secret: ref.Name, Key: ref.Key}, true
}

// profileOf names the profile whose security context sc is.
func profileOf(sc *corev1.SecurityContext) (recipe.Profile, bool) {
	for _, p := range []struct {
		profile recipe.Profile
		sc      *corev1.SecurityContext
	}{
		{recipe.ProfileNonroot, nonrootProfile()},
		{recipe.ProfileBase, baseProfile()},
		{recipe.ProfileBaseWritableRoot, baseProfileWritableRoot()},
	} {
		if reflect.DeepEqual(sc, p.sc) {
			return p.profile, true
		}
	}
	return "", false
}
