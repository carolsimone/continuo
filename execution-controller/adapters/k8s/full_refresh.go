package k8s

import (
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// dbtProgram is continuo-dbt, the program continuo's dbt base image installs
// on the PATH of a team's dbt image. It runs one dbt command of the team's
// image in a copy of its project: it lays a fix's overlay over the copy or adds
// continuo's full refresh macro, runs the command and checks the result. A
// container that runs it runs one plain command, never a shell. An image
// without it fails such a container as dbt_base_image_outdated (see
// model.DbtBaseImageVersion).
const dbtProgram = "continuo-dbt"

// terminationLog is where the team container writes its termination message,
// Kubernetes' default path, which the Job observation reads back.
const terminationLog = "/dev/termination-log"

// withFullRefresh makes c, the team container of a seed's load that overrides
// the seed's +full_refresh: false, drop and create the seed's table: it runs
// continuo-dbt with the team's own seed command (see fullRefreshCommand), in
// the workdir emptyDir. continuo-dbt writes a refusal to the container's
// termination message. projectDir is the relative --project-dir command names,
// empty when it names none; relation is the seed's <schema>.<table> and
// partialParsePath the project's resolved partial_parse.msgpack path, whose
// directory is the project's target directory, where dbt writes
// run_results.json.
func withFullRefresh(spec *corev1.PodSpec, command []string, projectDir, relation, partialParsePath string) {
	c := &spec.Containers[0]
	c.Command = fullRefreshCommand(overlayWorkDir, command, projectDir, relation)
	c.Env = append(c.Env, corev1.EnvVar{Name: "DBT_TARGET_PATH", Value: targetPath(overlayWorkDir, partialParsePath)})
	c.TerminationMessagePath = terminationLog
	c.TerminationMessagePolicy = corev1.TerminationMessageReadFile
	spec.Volumes = append(spec.Volumes, workdirVolume(c.Name))
	c.VolumeMounts = append(c.VolumeMounts, workdirVolumeMount(c.Name))
}

// fullRefreshCommand is the team container's command of a load that overrides
// the seed's full refresh setting, with work as the workdir: continuo-dbt
// copies the project directory (the image's working directory) to the same
// absolute path under work, adds its full refresh macro for relation to the
// project dbt loads (projectDir, the relative --project-dir command names, or
// the copy itself), runs command in the copy and checks that dbt's run results
// report CREATE for the seed.
func fullRefreshCommand(work string, command []string, projectDir, relation string) []string {
	argv := []string{dbtProgram, "--workdir", work, "--full-refresh", strings.ToLower(relation)}
	if projectDir != "" {
		argv = append(argv, "--project-dir", projectDir)
	}
	return append(append(argv, "--"), command...)
}

// overlayCommand is the team container's command of a seed build that lays a
// fix's overlay over the project, with work as the workdir: continuo-dbt copies
// the project directory to the same absolute path under work, lays the files
// the overlay initContainer fetched into overlayDir over the copy, removes from
// the copy each path overlayDeleteList names (when the fetcher wrote it), and
// runs command in the copy.
func overlayCommand(work string, command []string) []string {
	argv := []string{dbtProgram, "--workdir", work, "--overlay", overlayDir, "--delete-list", overlayDeleteList, "--"}
	return append(argv, command...)
}

// targetPath is dbt's target directory in the copy under work of the project
// whose resolved partial_parse.msgpack path is partialParsePath: the copy holds
// the hydrated parse cache there, and dbt writes its run results there whatever
// the image sets, since a seed command that names its own --target-path or
// --no-write-json is refused before the Job is built (buildPodSpec).
func targetPath(work, partialParsePath string) string {
	return work + path.Dir(partialParsePath)
}
