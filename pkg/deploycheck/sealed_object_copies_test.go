package deploycheck

import "testing"

// sealedObjectCopies are the Python implementations of continuo sealed object
// v1: topology-controller's, which the shared test vectors hold to Go's
// (pkg/objectstore/sealed), and the copy the dbt baseline loader seals its
// files with, which runs in an image of its own.
var sealedObjectCopies = []string{
	"topology-controller/adapters/sealed_object.py",
	"dbt/dbt_upload/sealed_object.py",
}

// The baseline loader seals with the very code topology-controller opens
// with: the copies are identical, so the vectors that pin one pin both.
func TestSealedObjectPythonCopiesMatch(t *testing.T) {
	want := readRepoFile(t, "topology-controller", "adapters", "sealed_object.py")
	if got := readRepoFile(t, "dbt", "dbt_upload", "sealed_object.py"); got != want {
		t.Errorf("%s and %s differ; copy the first over the second", sealedObjectCopies[0], sealedObjectCopies[1])
	}
}
