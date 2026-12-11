package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/stretchr/testify/require"
)

// stampMetadataKey is the object metadata execution-controller keeps a
// file's stamp in.
const stampMetadataKey = "continuo-stamp"

// workerStamper is the stamper of the worker's current stamp key, for the
// tenant its certificate names, both read from its identity Secret.
func workerStamper(t *testing.T, ctx context.Context) stamp.Stamper {
	t.Helper()
	certificate, err := base64.StdEncoding.DecodeString(workerCertificate(t, ctx))
	require.NoError(t, err, "decode the worker's certificate")
	tenant, err := identity.Identity{Certificate: certificate}.Tenant()
	require.NoError(t, err, "the worker's certificate names its tenant")
	out, err := kubectlOut(ctx, "get", "secret", "worker-identity", "-o", `jsonpath={.data.stamp-key}`)
	require.NoError(t, err, "read the worker's stamp key")
	key, err := base64.StdEncoding.DecodeString(out)
	require.NoError(t, err, "decode the worker's stamp key")
	stamper, err := stamp.NewStamper(key, tenant)
	require.NoError(t, err, "the worker's identity Secret holds a stamp key")
	return stamper
}

// stampBaselineCompiledSQL stamps each node's compiled SQL of project's e2e
// baseline with stamper, as the worker stamps the compiled SQL of a compile
// it stages out: under the release e2e-baseline and the path
// <project>/compiled/<file> (execution-controller's
// artifacts.CompiledSQLStampName), the stamp kept as the object's metadata.
// dbt_upload writes the baseline straight to storage, and a release check
// that validates a node of a project it does not compile reads the
// baseline's compiled SQL, which the worker serves only once its stamp
// matches. A worker that registered again has a new key, so each call stamps
// with the key the worker holds now.
func stampBaselineCompiledSQL(t *testing.T, ctx context.Context, clients *testClients, stamper stamp.Stamper, project string) {
	t.Helper()
	prefix := project + "/" + e2eBaselineReleaseID + "/compiled/"
	paginator := s3.NewListObjectsV2Paginator(clients.s3Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(e2eS3Bucket), Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		require.NoError(t, err, "list the baseline compiled SQL of %s", project)
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			member := strings.TrimPrefix(key, prefix)
			if member == "" || strings.Contains(member, "/") {
				continue
			}
			body := getS3Object(t, ctx, clients, key)
			name := recipe.StampName{Release: e2eBaselineReleaseID, Path: project + "/compiled"}.Member(member)
			made, err := stamper.Make(name, bytes.NewReader(body))
			require.NoError(t, err, "stamp s3://%s/%s", e2eS3Bucket, key)
			_, err = clients.s3Client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(e2eS3Bucket), Key: aws.String(key),
				Body: bytes.NewReader(body), Metadata: map[string]string{stampMetadataKey: made},
			})
			require.NoError(t, err, "keep the stamp of s3://%s/%s", e2eS3Bucket, key)
		}
	}
}
