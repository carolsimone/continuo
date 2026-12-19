package ports

import (
	"context"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
)

// FileFolder is the worker's file folder (WORKER_FILE_DIR) as it is on the
// disk.
type FileFolder interface {
	// Measure returns the bytes the files of each part of the folder take on
	// the disk, by part (filefolder.Parts, every one of them, 0 for a part
	// that holds nothing): a file in one of filefolder.Folders counts in that
	// part, and any other file in filefolder.Other. It counts every file the
	// folder holds, the ones a worker that stopped left there included, and
	// leaves out a file removed while it measures and a folder outside the
	// worker's own parts that the worker may not read or enter.
	Measure(ctx context.Context) (map[string]int64, error)
}

// FolderGauges shows what the worker's file folder holds, for the worker's
// own metrics.
type FolderGauges interface {
	// FileFolder notes the last measure of the folder.
	FileFolder(use filefolder.Use)
}

// KeptCopies are the copies of inputs the worker keeps in its file folder
// (the part filefolder.Cache), which it can fetch again, so it gives them
// back to make room while the folder is nearly full.
type KeptCopies interface {
	// GiveBack drops the copies used longest ago, one by one, until the ones
	// it dropped took bytes or more, or none is left, and returns the bytes
	// they took. A reader that opened a dropped copy goes on reading it.
	GiveBack(bytes int64) int64
}
