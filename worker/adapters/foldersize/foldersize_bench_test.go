package foldersize_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/foldersize"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
)

// BenchmarkMeasure_ times one measure of a file folder whose files are
// spread over its five parts, each file 4 KiB: 1,000 files, about what a busy
// worker holds, and 10,000, ten times that, so the two show how the measure
// grows with the files the folder holds. The worker measures its folder every
// 15 seconds.
//
// Run from worker:
//
//	go test -run '^$' -bench 'BenchmarkMeasure_' -benchmem -count 10 ./adapters/foldersize/
func BenchmarkMeasure_1000Files(b *testing.B)  { benchMeasure(b, 1_000) }
func BenchmarkMeasure_10000Files(b *testing.B) { benchMeasure(b, 10_000) }

func benchMeasure(b *testing.B, files int) {
	root := b.TempDir()
	parts := filefolder.Folders()
	for i := range files {
		write(b, root, fmt.Sprintf("%s/job-%d/a-%d/file", parts[i%len(parts)], i/50, i), 4<<10)
	}
	f := foldersize.New(root)
	ctx := context.Background()
	b.ResetTimer()
	for range b.N {
		if _, err := f.Measure(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
