package filefoldertest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	filefoldertest.RunContract(t, func(_ *testing.T, left map[string]int) filefoldertest.Folder {
		return filefoldertest.FakeFolder(left)
	})
}
