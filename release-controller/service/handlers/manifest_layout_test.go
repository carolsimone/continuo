package handlers_test

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
)

func TestCanonicalManifestKey_PerKindArtifactName(t *testing.T) {
	assert.Equal(t, "s3://b/tenants/acme/projects/svc/r1/manifest.json",
		handlers.CanonicalManifestKey("b", "acme", "svc", "r1", release.ManifestKindDbt),
		"a dbt manifest, which the compile stores sealed, sits in the folder of its tenant's projects")
}

func TestCanonicalManifestKey_PythonIsTheBundle(t *testing.T) {
	assert.Equal(t, "s3://b/svc-py/r1/odcs-bundle.json",
		handlers.CanonicalManifestKey("b", "acme", "svc-py", "r1", release.ManifestKindPython),
		"a bundle the team's CI uploads stays where it uploads it")
}

func TestCanonicalManifestKey_OntologyIsOntologyYaml(t *testing.T) {
	assert.Equal(t, "s3://b/company-ontology/r1/ontology.yaml",
		handlers.CanonicalManifestKey("b", "acme", "company-ontology", "r1", release.ManifestKindOntology))
}
