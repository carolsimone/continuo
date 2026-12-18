package internalgrpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	s3adapter "github.com/carolsimone/continuo/execution-controller/adapters/s3"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// storedFilesPort serves the internal port's stored-file reads over the
// sealed store execution-controller keeps its files in, here over a store in
// memory, with a client of it.
type storedFilesPort struct {
	files   *sealed.Store
	objects *objectstoretest.Memory
	client  executionv1.StoredFileQueryClient
}

func newStoredFilesPort(t *testing.T) *storedFilesPort {
	t.Helper()
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{9}, 32))
	require.NoError(t, err)
	p := &storedFilesPort{objects: objectstoretest.NewMemory("continuo")}
	p.files = sealed.NewStore(p.objects, keys)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		internalgrpc.WithStoredFiles(s3adapter.NewFileStore(p.files)))
	go func() { _ = srv.Start() }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	p.client = executionv1.NewStoredFileQueryClient(dialInternal(t, srv.Addr()))
	return p
}

// read is the file the port sends for key, or the call's error.
func (p *storedFilesPort) read(t *testing.T, key string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := p.client.ReadStoredFile(ctx, &executionv1.ReadStoredFileRequest{Key: key})
	require.NoError(t, err)
	var got []byte
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return got, nil
		}
		if err != nil {
			return nil, err
		}
		got = append(got, chunk.GetData()...)
	}
}

// The ui reads a failed log stored sealed in its tenant's folder as its text,
// larger than one message included, and one of agent-remediation's own
// artifacts, kept plain, as it is.
func TestTheUiReadsAStoredFileAsItsText(t *testing.T) {
	p := newStoredFilesPort(t)
	ctx := context.Background()
	logKey := "tenants/default/logs/task-executions/sales/analytics/fct_orders/d1.log"
	log := bytes.Repeat([]byte("Database Error in model fct_orders: relation analytics.orders does not exist\n"), 100_000)
	require.NoError(t, p.files.Put(ctx, objectstore.Ref{Key: logKey}, log, "text/plain"))
	diffKey := "remediation/rel-1/try-1/model.sales.fct_orders.diff"
	require.NoError(t, p.files.Put(ctx, objectstore.Ref{Key: diffKey}, []byte("-select 1\n+select 2\n"), "text/plain"))

	got, err := p.read(t, logKey)
	require.NoError(t, err)
	assert.Equal(t, log, got, "the sealed log reads as its text")
	got, err = p.read(t, diffKey)
	require.NoError(t, err)
	assert.Equal(t, "-select 1\n+select 2\n", string(got), "a plain artifact reads as it is")
}

// A key that holds no file is NOT_FOUND, an empty key, an address or a key in
// the tenants' folder that names no tenant is INVALID_ARGUMENT, and a file in
// a tenant's sealed folder that does not open is DATA_LOSS.
func TestTheUiIsToldWhyAStoredFileCannotBeRead(t *testing.T) {
	p := newStoredFilesPort(t)
	plainAtSealedKey := "tenants/default/logs/task-executions/sales/analytics/fct_orders/d2.log"
	require.NoError(t, p.objects.Put(context.Background(), objectstore.Ref{Key: plainAtSealedKey}, []byte("plain text"), "text/plain"))

	for key, want := range map[string]codes.Code{
		"tenants/default/logs/task-executions/sales/analytics/fct_orders/missing.log": codes.NotFound,
		"":                         codes.InvalidArgument,
		"s3://other-bucket/secret": codes.InvalidArgument,
		"tenants//logs/task-executions/sales/analytics/fct_orders/d3.log": codes.InvalidArgument,
		plainAtSealedKey: codes.DataLoss,
	} {
		_, err := p.read(t, key)
		assert.Equal(t, want, status.Code(err), "%q: %v", key, err)
	}
}

// The ui acts for the default tenant, so a file of another tenant's folder is
// NOT_FOUND though it is stored, the answer a missing file gets, and is never
// opened.
func TestTheUiReadsNoOtherTenantsFile(t *testing.T) {
	p := newStoredFilesPort(t)
	key := "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d1.log"
	require.NoError(t, p.files.Put(context.Background(), objectstore.Ref{Key: key}, []byte("acme's log"), "text/plain"))
	requests := p.objects.Requests()

	_, err := p.read(t, key)
	assert.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	assert.NotContains(t, err.Error(), "acme's log")
	assert.Equal(t, requests, p.objects.Requests(), "the file is never read")
}

// A stored file whose body the store cuts short, as a dropped connection
// does, is UNAVAILABLE, never answered whole with the part that arrived.
func TestAStoredFileCutShortIsUnavailable(t *testing.T) {
	p := newStoredFilesPort(t)
	ref := objectstore.Ref{Key: "remediation/fix-1/model.sales.fct_orders.sql"}
	require.NoError(t, p.objects.Put(context.Background(), ref, bytes.Repeat([]byte("s"), 100), "text/plain"))
	p.objects.CutStream(ref, 10, io.ErrUnexpectedEOF)

	_, err := p.read(t, ref.Key)
	assert.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
}

// dialInternal is a client connection to the internal port at addr.
func dialInternal(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
