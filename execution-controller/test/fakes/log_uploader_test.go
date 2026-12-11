package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake log uploader holds the behaviour every ports.LogUploader shares, as
// s3.LogUploader does (TestLogUploader_HoldsTheLogUploaderContract), so a test
// that reads the logs it holds sees what production would store.
func TestFakeLogUploader_HoldsTheLogUploaderContract(t *testing.T) {
	portstest.RunLogUploaderContract(t, func(*testing.T) portstest.LogStore {
		return &fakes.FakeLogUploader{}
	})
}
