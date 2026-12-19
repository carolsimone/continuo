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

func TestTheFakeCopiesKeepTheContract(t *testing.T) {
	filefoldertest.RunKeptCopiesContract(t, func(*testing.T) filefoldertest.Copies {
		c := filefoldertest.NewFakeCopies(filefoldertest.NewFake())
		return filefoldertest.Copies{KeptCopies: c,
			Keep: func(_ *testing.T, key string, size int64) { c.Keep(key, size) },
			Kept: func(_ *testing.T, key string) bool { return c.Kept(key) }}
	})
}
