package objectstore_test

import (
	"context"
	"testing"

	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// BenchmarkClient_OpenWriterTakesASmallLog measures what a writer that was
// just opened allocates to take a log of 1 KB, the size one dbt model's run
// prints: the bytes it holds for its part. The upload is opened before and
// aborted after the timed Write, on the fake S3 server of these tests.
//
// Run from pkg:
//
//	go test -run '^$' -bench 'BenchmarkClient_OpenWriterTakesASmallLog' -benchmem -count 10 ./objectstore/
func BenchmarkClient_OpenWriterTakesASmallLog(b *testing.B) {
	objectstoretest.IsolateAWSEnvironment(b)
	srv := objectstoretest.NewServer(b, newFakeS3(0).handle)
	c, err := objectstore.NewClientWithOptions(context.Background(), objectstore.Config{
		EndpointURL: srv.URL, Region: "us-east-1", Bucket: "continuo", AccessKeyID: "AKIASTATIC", SecretAccessKey: "static-secret",
	}, func(o *awss3.Options) { o.RetryMaxAttempts = 1 })
	if err != nil {
		b.Fatal(err)
	}
	log := content(1 << 10)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		w, err := c.OpenWriter(context.Background(), objectstore.Ref{Key: "logs/small.log"}, "text/plain")
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if _, err := w.Write(log); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if err := w.Abort(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}
