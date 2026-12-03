package k8s

import (
	"os"

	corev1 "k8s.io/api/core/v1"
)

// continuo-dbt (execution-controller/cmd/continuo-dbt) is a static program in
// continuo's own continuo-dbt image, never in a team's: a team's image holds
// only its own dbt, its project and a user named by number. A pod whose team
// container runs it gets the setup init container dbtProgramSetupContainer,
// which copies the program into the continuo-bin emptyDir, and the team
// container runs dbtProgram from there, read-only, as its one plain command.
const (
	dbtProgramVolume         = "continuo-bin"
	dbtProgramDir            = "/continuo-bin"
	dbtProgram               = dbtProgramDir + "/continuo-dbt"
	dbtProgramInImage        = "/continuo-dbt"
	dbtProgramSetupContainer = "continuo-dbt-setup"
)

// continuoDbtImage is the image the setup step copies continuo-dbt from:
// CONTINUO_DBT_IMAGE, else continuo-dbt:latest, the image a local cluster
// loads, under DOCKERHUB_USERNAME when it is set.
func continuoDbtImage() string {
	img := os.Getenv("CONTINUO_DBT_IMAGE")
	if img == "" {
		img = "continuo-dbt:latest"
		if user := os.Getenv("DOCKERHUB_USERNAME"); user != "" {
			img = user + "/" + img
		}
	}
	return img
}

// withDbtProgram makes continuo-dbt reach spec: it adds the setup init
// container, first, and the continuo-bin emptyDir, and mounts that folder
// read-only in each container, init or main, that containers names.
func withDbtProgram(spec *corev1.PodSpec, containers ...string) {
	setup := corev1.Container{
		Name:            dbtProgramSetupContainer,
		Image:           continuoDbtImage(),
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         []string{dbtProgramInImage, "install", dbtProgram},
		VolumeMounts:    []corev1.VolumeMount{{Name: dbtProgramVolume, MountPath: dbtProgramDir}},
		SecurityContext: continuoImageSecurityContext(),
	}
	spec.InitContainers = append([]corev1.Container{setup}, spec.InitContainers...)
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name:         dbtProgramVolume,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	mount := corev1.VolumeMount{Name: dbtProgramVolume, MountPath: dbtProgramDir, ReadOnly: true}
	for _, list := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range list {
			for _, name := range containers {
				if list[i].Name == name {
					list[i].VolumeMounts = append(list[i].VolumeMounts, mount)
				}
			}
		}
	}
}
