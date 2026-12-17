package streams_test

import (
	"os"
	"path/filepath"
	"testing"
)

// sharedFixtures pairs each golden fixture the Go tests read with the copy
// the Python tests read (topology-controller's, or s3-sidecar's for the
// verification overlay). A Go and a Python implementation of one
// contract are pinned to each other only while the two copies are identical.
var sharedFixtures = []struct{ goPath, pyPath string }{
	{"pkg/events/testdata/consumer_dead_letter_v1.json", "topology-controller/tests/fixtures/consumer_dead_letter_v1.json"},
	{"pkg/events/testdata/consumer_dead_letter_v1_prefixed_key.json", "topology-controller/tests/fixtures/consumer_dead_letter_v1_prefixed_key.json"},
	{"pkg/topologyartifact/testdata/topology_v1.json", "topology-controller/tests/fixtures/topology_v1.json"},
	{"pkg/topologyartifact/testdata/candidate_object_keys_v1.json", "topology-controller/tests/fixtures/candidate_object_keys_v1.json"},
	{"pkg/codebundle/testdata/bundle_v1.json", "topology-controller/tests/fixtures/code_bundle_v1.json"},
	{"pkg/contractbundle/testdata/contracts_v1.json", "topology-controller/tests/fixtures/contracts_v1.json"},
	{"pkg/contractbundle/testdata/contracts_v1_ontology.json", "topology-controller/tests/fixtures/contracts_v1_ontology.json"},
	{"pkg/events/testdata/release_parsed_v1_ok.json", "topology-controller/tests/fixtures/release_parsed_v1_ok.json"},
	{"pkg/events/testdata/release_parsed_v1_failed.json", "topology-controller/tests/fixtures/release_parsed_v1_failed.json"},
	{"pkg/events/testdata/release_requested_v1.json", "topology-controller/tests/fixtures/release_requested_v1.json"},
	{"pkg/events/testdata/release_requested_v1_empty.json", "topology-controller/tests/fixtures/release_requested_v1_empty.json"},
	{"pkg/domain/model/testdata/dormant_cases.json", "topology-controller/tests/fixtures/dormant_cases.json"},
	{"agent-remediation/service/overlay/testdata/overlay_contract_v1.json", "s3-sidecar/tests/fixtures/overlay_contract_v1.json"},
	{"pkg/objectstore/sealed/testdata/sealed_object_vectors.json", "topology-controller/tests/fixtures/sealed_object_vectors.json"},
	{"pkg/tenantfiles/testdata/sealed_keys_v1.json", "topology-controller/tests/fixtures/sealed_keys_v1.json"},
}

// The test reads both copies from the repository checkout, so it runs where
// the whole checkout is present (make guards), not in a component's dev
// container, which mounts only some directories.
func TestSharedFixtures_PythonCopiesAreIdentical(t *testing.T) {
	root := repoRootFromTest(t)
	for _, f := range sharedFixtures {
		goPath := filepath.Join(root, filepath.FromSlash(f.goPath))
		pyPath := filepath.Join(root, filepath.FromSlash(f.pyPath))
		goCopy, err := os.ReadFile(goPath) //nolint:gosec // G304: path is built from the repo root and fixed segments
		if err != nil {
			t.Fatalf("read %s: %v", goPath, err)
		}
		pyCopy, err := os.ReadFile(pyPath) //nolint:gosec // G304: path is built from the repo root and fixed segments
		if err != nil {
			t.Fatalf("read %s: %v", pyPath, err)
		}
		if string(goCopy) != string(pyCopy) {
			t.Errorf("%s and %s differ; the Go and Python copies of a shared fixture must be identical", f.goPath, f.pyPath)
		}
	}
}
