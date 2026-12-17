package objectstoretest

import (
	"context"
	"os"
	"testing"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/testdeps"
)

// MinIOEndpointEnv names the address of the MinIO the test dependencies run:
// make test-deps-up starts it, make test-go sets the variable, and only tests
// read it.
const MinIOEndpointEnv = "MINIO_TEST_ENDPOINT"

// MinIOBucket is the bucket minio-init creates, the default bucket of the
// client MinIO returns.
const MinIOBucket = "continuo"

// MinIO returns a client of the MinIO at MINIO_TEST_ENDPOINT, signed with the
// stack's root keys. A test with no MinIO named is skipped, or failed under
// REQUIRE_TEST_DEPS=1.
func MinIO(t testing.TB) *objectstore.Client {
	t.Helper()
	endpoint := os.Getenv(MinIOEndpointEnv)
	if endpoint == "" {
		testdeps.Unavailable(t, "no MinIO: %s is unset (make test-go sets it)", MinIOEndpointEnv)
		return nil
	}
	client, err := objectstore.New(context.Background(), objectstore.Config{
		EndpointURL: endpoint, Region: "us-east-1", Bucket: MinIOBucket,
		AccessKeyID: "minioadmin", SecretAccessKey: "minioadmin",
	})
	if err != nil {
		t.Fatalf("a client of the MinIO at %s: %v", endpoint, err)
	}
	return client
}
