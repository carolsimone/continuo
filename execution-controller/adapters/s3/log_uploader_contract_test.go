package s3

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
)

// storedLogs is the uploader the contract suite drives, over an in-memory
// store, with a way to read back what it stored.
type storedLogs struct {
	*LogUploader
	objects *objectstoretest.Memory
}

func (s storedLogs) Stored(key string) (string, bool) {
	body, err := s.objects.Get(context.Background(), objectstore.Ref{Key: key}, 1<<20)
	if err != nil {
		return "", false
	}
	return string(body), true
}

// The uploader holds the behaviour every ports.LogUploader shares, over
// objectstoretest.Memory, which pkg/objectstore's contract tests hold to the
// real client.
func TestLogUploader_HoldsTheLogUploaderContract(t *testing.T) {
	portstest.RunLogUploaderContract(t, func(*testing.T) portstest.LogStore {
		objects := objectstoretest.NewMemory(defaultBucket)
		return storedLogs{LogUploader: NewLogUploader(objects), objects: objects}
	})
}
