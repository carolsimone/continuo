package deploycheck

import (
	"regexp"
	"strings"
	"testing"
)

// objectEncryptionKeyVar is the credential the install key every tenant's
// sealed files are keyed from reaches a component through.
const objectEncryptionKeyVar = "OBJECT_ENCRYPTION_KEY"

// objectEncryptionKeyReaders are the components that seal or open the
// tenants' files, each with the file of its own code that reads the key.
var objectEncryptionKeyReaders = map[string][]string{
	"execution-controller": {"execution-controller", "config", "config.go"},
	"remediation":          {"remediation", "config", "config.go"},
	"agent-remediation":    {"agent-remediation", "config", "config.go"},
	"topology-controller":  {"topology-controller", "config", "config.py"},
}

// The install key reaches every component that seals or opens the tenants'
// files on every deployment path, and no other component of the chart: the
// chart's components list (secretEnv, from the objectEncryption Secret) and
// compose (from the .env scripts/ensure-dev-env.sh writes, which the dbt
// baseline loader reads too); and each reader's configuration reads it.
// scripts/install-test/lint.sh checks the rendered Deployments.
func TestTheObjectEncryptionKeyReachesEveryComponentThatSealsFiles(t *testing.T) {
	values := readRepoFile(t, "deploy", "continuo", "values.yaml")
	compose := readRepoFile(t, "docker-compose.yml")
	entry := "{name: " + objectEncryptionKeyVar + ", ref: objectEncryption}"
	readers := map[string]bool{}
	for _, block := range strings.Split(values, "\n  - name: ")[1:] {
		name, body, _ := strings.Cut(block, "\n")
		if strings.Contains(body, entry) {
			readers[strings.TrimSpace(name)] = true
		}
	}
	for component, code := range objectEncryptionKeyReaders {
		if !readers[component] {
			t.Errorf("values.yaml does not hand %s %s", component, entry)
		}
		service := regexp.MustCompile(`(?ms)^  ` + component + `:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
		if service == nil || !strings.Contains(service[1], objectEncryptionKeyVar) {
			t.Errorf("docker-compose.yml service %s does not set %s", component, objectEncryptionKeyVar)
		}
		read := readRepoFile(t, code...)
		if !strings.Contains(read, "LoadObjectEncryptionKey") && !strings.Contains(read, `"`+objectEncryptionKeyVar+`"`) {
			t.Errorf("%s does not read %s", strings.Join(code, "/"), objectEncryptionKeyVar)
		}
		delete(readers, component)
	}
	for component := range readers {
		t.Errorf("values.yaml hands %s the install key, which it never reads", component)
	}
	loader := regexp.MustCompile(`(?ms)^  dbt-compile-and-load:\n(.*?)(?:^  \S|\z)`).FindStringSubmatch(compose)
	if loader == nil || !strings.Contains(loader[1], objectEncryptionKeyVar) {
		t.Errorf("docker-compose.yml service dbt-compile-and-load does not set %s, which the baseline seals its files with", objectEncryptionKeyVar)
	}
}
