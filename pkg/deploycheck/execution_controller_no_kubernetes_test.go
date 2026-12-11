package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// kubernetesModule matches a requirement of a Kubernetes module in a go.mod
// file: a module path under k8s.io or sigs.k8s.io.
var kubernetesModule = regexp.MustCompile(`(?m)^\s*(?:require\s+)?((?:sigs\.)?k8s\.io/\S+)\s+v\S+`)

// kubernetesModulesOf lists the Kubernetes modules a go.mod requires,
// directly or indirectly.
func kubernetesModulesOf(goMod string) []string {
	var out []string
	for _, m := range kubernetesModule.FindAllStringSubmatch(goMod, -1) {
		out = append(out, m[1])
	}
	return out
}

// execution-controller holds no Kubernetes access: the worker is the only
// part of continuo that talks to Kubernetes, so execution-controller's
// module requires no Kubernetes module, directly or through a package it
// imports.
func TestExecutionControllerRequiresNoKubernetesModule(t *testing.T) {
	if found := kubernetesModulesOf(readRepoFile(t, "execution-controller", "go.mod")); len(found) > 0 {
		t.Errorf("execution-controller/go.mod requires Kubernetes modules %s: execution-controller holds no Kubernetes access, "+
			"the worker runs every Job", strings.Join(found, ", "))
	}
}

// The guard finds a Kubernetes module whether it is required on its own line
// or in a require block, directly or indirectly.
func TestKubernetesModulesOfFindsEveryForm(t *testing.T) {
	goMod := "module x\n\nrequire k8s.io/api v0.35.11\n\nrequire (\n\tgithub.com/google/uuid v1.6.0\n" +
		"\tk8s.io/client-go v0.35.11\n\tsigs.k8s.io/yaml v1.6.0 // indirect\n)\n"
	got := kubernetesModulesOf(goMod)
	want := []string{"k8s.io/api", "k8s.io/client-go", "sigs.k8s.io/yaml"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("kubernetesModulesOf = %v, want %v", got, want)
	}
}
