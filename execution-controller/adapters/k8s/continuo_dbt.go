package k8s

import (
	"os"
	"slices"

	corev1 "k8s.io/api/core/v1"
)

// continuo-dbt (execution-controller/cmd/continuo-dbt) is a static program in
// continuo's own continuo-dbt image, never in a team's: a team's image holds
// only its own dbt, its project and a user named by number. A pod whose team
// container runs it gets the setup init container continuoDbtSetupContainer,
// which copies the program into the continuo-bin emptyDir, and the team
// container runs continuoDbtPath from there, read-only, as its one plain
// command.
const (
	continuoDbtVolume         = "continuo-bin"
	continuoDbtDir            = "/continuo-bin"
	continuoDbtPath           = continuoDbtDir + "/continuo-dbt"
	continuoDbtInImage        = "/continuo-dbt"
	continuoDbtSetupContainer = "continuo-dbt-setup"
)

// withContinuoDbt makes continuo-dbt reach spec: it adds the setup init
// container, first, which copies the program from the image
// CONTINUO_DBT_IMAGE names (config.Load requires it at boot), and the
// continuo-bin emptyDir, and mounts that folder read-only in each container,
// init or main, that containers names.
func withContinuoDbt(spec *corev1.PodSpec, containers ...string) {
	setup := corev1.Container{
		Name:            continuoDbtSetupContainer,
		Image:           os.Getenv("CONTINUO_DBT_IMAGE"),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{continuoDbtInImage, "install", continuoDbtPath},
		VolumeMounts:    []corev1.VolumeMount{{Name: continuoDbtVolume, MountPath: continuoDbtDir}},
		SecurityContext: continuoImageSecurityContext(),
	}
	spec.InitContainers = append([]corev1.Container{setup}, spec.InitContainers...)
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name:         continuoDbtVolume,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	mount := corev1.VolumeMount{Name: continuoDbtVolume, MountPath: continuoDbtDir, ReadOnly: true}
	for _, list := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range list {
			if slices.Contains(containers, list[i].Name) {
				list[i].VolumeMounts = append(list[i].VolumeMounts, mount)
			}
		}
	}
}
