package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// e2eTenant is the tenant every e2e release belongs to: release-controller
// keeps every release check in the default tenant's folder.
const e2eTenant = "default"

// projectFileKey is the key of a release file of a project, rest starting
// with the project, in the folder of the e2e tenant's projects, where
// execution-controller stores a compile's outputs and the baseline loader
// writes the baseline (pkg/tenantfiles).
func projectFileKey(rest string) string {
	return tenantfiles.ProjectKey(e2eTenant, rest)
}

// e2eObjectKeys is the install key the stack seals the tenants' files with:
// OBJECT_ENCRYPTION_KEY, else the line of the repository's .env that
// scripts/ensure-dev-env.sh wrote and docker compose hands the components.
func e2eObjectKeys() (*sealed.Keys, error) {
	if encoded := os.Getenv("OBJECT_ENCRYPTION_KEY"); encoded != "" {
		return keysOfBase64(encoded)
	}
	const path = "../../.env"
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("no OBJECT_ENCRYPTION_KEY and no %s (scripts/ensure-dev-env.sh writes it): %w", path, err)
	}
	defer func() { _ = f.Close() }()
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		if encoded, ok := strings.CutPrefix(lines.Text(), "OBJECT_ENCRYPTION_KEY="); ok {
			return keysOfBase64(encoded)
		}
	}
	return nil, fmt.Errorf("%s holds no OBJECT_ENCRYPTION_KEY (scripts/ensure-dev-env.sh writes it)", path)
}

// keysOfBase64 is the keys of an install key written as the stack writes it,
// standard base64.
func keysOfBase64(encoded string) (*sealed.Keys, error) {
	install, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return nil, fmt.Errorf("OBJECT_ENCRYPTION_KEY is no base64: %w", err)
	}
	return sealed.NewKeys(install)
}

// openTenantFileBytes is the plaintext of body, stored at key: opened with the
// tenant's key when key is in a tenant's sealed folder, as it is otherwise.
func openTenantFileBytes(key string, body []byte) ([]byte, error) {
	if !tenantfiles.Sealed(key) {
		return body, nil
	}
	keys, err := e2eObjectKeys()
	if err != nil {
		return nil, err
	}
	r, err := keys.NewReader(bytes.NewReader(body), key)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}

// openTenantFile is openTenantFileBytes, failing the test when the object
// does not open.
func openTenantFile(t *testing.T, key string, body []byte) []byte {
	t.Helper()
	plain, err := openTenantFileBytes(key, body)
	require.NoError(t, err, "open s3://%s/%s", e2eS3Bucket, key)
	return plain
}

// sealTenantFile is what to store at key for plain: sealed with the tenant's
// key when key is in a tenant's sealed folder, as components store it, plain
// as it is otherwise.
func sealTenantFile(t *testing.T, key string, plain []byte) []byte {
	t.Helper()
	if !tenantfiles.Sealed(key) {
		return plain
	}
	keys, err := e2eObjectKeys()
	require.NoError(t, err)
	var buf bytes.Buffer
	w, err := keys.NewWriter(&buf, key)
	require.NoError(t, err)
	_, err = w.Write(plain)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// requireStoredSealed requires that the object at key, an s3:// address or a
// plain key, sits in the e2e tenant's folder and is stored sealed: its raw
// bytes in MinIO are a sealed object, and none of them is plain, a fragment
// of its plaintext.
func requireStoredSealed(t *testing.T, ctx context.Context, clients *testClients, key, plain string) {
	t.Helper()
	if stripped := stripS3Prefix(key); stripped != "" {
		key = stripped
	}
	require.True(t, strings.HasPrefix(key, tenantfiles.Key(e2eTenant, "")), "%s sits in the %s tenant's folder", key, e2eTenant)
	out, err := clients.s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(e2eS3Bucket), Key: aws.String(key)})
	require.NoError(t, err, "read the raw object s3://%s/%s", e2eS3Bucket, key)
	defer func() { _ = out.Body.Close() }()
	raw, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(raw, []byte("CSO1")), "s3://%s/%s is stored sealed", e2eS3Bucket, key)
	require.NotContains(t, string(raw), plain, "the raw bytes of s3://%s/%s hold none of its plaintext", e2eS3Bucket, key)
}

// listKeys is every key under prefix in the e2e bucket.
func listKeys(t *testing.T, ctx context.Context, clients *testClients, prefix string) []string {
	t.Helper()
	var keys []string
	paginator := s3.NewListObjectsV2Paginator(clients.s3Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(e2eS3Bucket), Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		require.NoError(t, err, "list s3://%s/%s", e2eS3Bucket, prefix)
		for _, obj := range page.Contents {
			keys = append(keys, aws.ToString(obj.Key))
		}
	}
	return keys
}
