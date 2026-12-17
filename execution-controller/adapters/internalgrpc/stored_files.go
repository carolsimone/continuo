package internalgrpc

import (
	"errors"
	"io"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// storedFileChunkBytes is the most bytes of a stored file one message
// carries, well under maxMessageBytes.
const storedFileChunkBytes = 1 << 20

// fill reads body into buf until buf is full or the read fails, and returns
// how many bytes it read and the error the read ended with: io.EOF only when
// the body ended, so a body cut short (io.ErrUnexpectedEOF from the store)
// stays an error.
func fill(body io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := body.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// WithStoredFiles makes the port serve reads of the files continuo stores
// (ReadStoredFile) through files, the store execution-controller keeps them
// in, which opens a file of a tenant's sealed folder with the tenant's key.
// Without it ReadStoredFile is UNIMPLEMENTED.
func WithStoredFiles(files ports.FileStore) Option {
	return func(s *Server) { s.files = files }
}

// ReadStoredFile implements executionv1.StoredFileQueryServer: it sends the
// file at the key in continuo's bucket, a chunk at a time, opened with its
// tenant's key when it sits in a sealed folder. It reads only a file of the
// caller's tenant's folder, or one in no tenant's folder: a file of another
// tenant's folder is NOT_FOUND, as a missing one is, so the call tells nothing
// of it.
func (s *Server) ReadStoredFile(req *executionv1.ReadStoredFileRequest, stream executionv1.StoredFileQuery_ReadStoredFileServer) error {
	if s.files == nil {
		return status.Error(codes.Unimplemented, "this port reads no stored files")
	}
	key := req.GetKey()
	if key == "" || strings.Contains(key, "://") {
		return status.Error(codes.InvalidArgument, "the key is a key in continuo's bucket, not empty and no address")
	}
	if tenantfiles.CheckKey(key) == nil && !tenantfiles.Readable(key, identity.TenantFromContext(stream.Context())) {
		return status.Errorf(codes.NotFound, "no file is stored at %s", key)
	}
	body, err := s.files.Open(stream.Context(), key)
	switch {
	case errors.Is(err, ports.ErrFileNotStored):
		return status.Errorf(codes.NotFound, "no file is stored at %s", key)
	case errors.Is(err, ports.ErrFileLocationInvalid):
		return status.Errorf(codes.InvalidArgument, "%s names no object", key)
	case err != nil:
		s.logger.Error("Opening a stored file for the ui failed", "key", key, "error", err)
		return status.Error(codes.Unavailable, "execution-controller could not read the file; read it again")
	}
	defer func() { _ = body.Close() }()
	buf := make([]byte, storedFileChunkBytes)
	for {
		n, readErr := fill(body, buf)
		if n > 0 {
			if err := stream.Send(&executionv1.ReadStoredFileChunk{Data: buf[:n]}); err != nil {
				return err
			}
		}
		switch {
		case readErr == io.EOF: //nolint:errorlint // io.EOF is the one error that ends a body whole, never wrapped
			return nil
		case errors.Is(readErr, ports.ErrFileUnreadable):
			s.logger.Error("A stored file does not open with its tenant's key", "key", key, "error", readErr)
			return status.Errorf(codes.DataLoss, "%s does not open with its tenant's key", key)
		case readErr != nil:
			s.logger.Error("Reading a stored file for the ui failed", "key", key, "error", readErr)
			return status.Error(codes.Unavailable, "execution-controller could not read the file; read it again")
		}
	}
}
