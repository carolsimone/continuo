package telemetry

import (
	"bufio"
	"errors"
	"io/fs"
	"os"
	"strconv"
)

const (
	// oldFiles is how many full files dbt keeps beside the one it writes.
	oldFiles = 5
	// readSize is how much of a file one read asks for.
	readSize = 64 << 10
)

// follower reads the lines of a file while a program writes it. A program can
// keep to the one file name in folder, as the Python runtime does. Or it renames
// the file to name.1 when it is full, the one before it to name.2 and so on, and
// starts a new one, as dbt does with Python's RotatingFileHandler.
type follower struct {
	folder fs.FS
	name   string
	// file is the one that is read, and info tells it from the others. Both are
	// nil until there is one.
	file   fs.File
	info   fs.FileInfo
	reader *bufio.Reader
	// hasText says that the program has written something.
	hasText bool
	// line is the one whose end is not written yet.
	line jsonLine
}

// empty reports whether there is a file and the program has written nothing yet.
func (f *follower) empty() bool { return f.file != nil && !f.hasText }

// read calls take with what is kept of each line the program wrote since the
// last read. What cannot be read is left out. The line is take's only until it
// returns.
func (f *follower) read(take func(line []byte)) {
	for {
		// Once the program has started a newer file it writes nothing more into
		// this one. So this one is read to its end after the newer one was found.
		newer, info := f.newer()
		if f.file != nil {
			f.readFile(take)
		}
		if newer == nil {
			return
		}
		if f.file != nil {
			_ = f.file.Close()
		}
		f.file, f.info, f.reader = newer, info, bufio.NewReaderSize(newer, readSize)
		f.line = jsonLine{}
	}
}

// readFile calls take with each whole line up to the end of the file.
func (f *follower) readFile(take func(line []byte)) {
	for {
		part, err := f.reader.ReadSlice('\n')
		f.hasText = f.hasText || len(part) > 0
		f.line.add(part)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return
		}
		take(f.line.kept)
		f.line = jsonLine{kept: f.line.kept[:0]}
	}
}

// newer opens the file the program started after the one that is read, or the
// oldest there is when none is read yet. It returns nil when there is none, and
// when the program renamed that file meanwhile: the next read finds it then.
func (f *follower) newer() (fs.File, fs.FileInfo) {
	// A rename only ever adds 1 to a file's number. So a look at the numbers from
	// 0 up misses no file, whatever the program renames meanwhile, and the last
	// file before the one that is read is the one that came after it.
	var name string
	var next fs.FileInfo
	for number := range oldFiles + 1 {
		info, err := fs.Stat(f.folder, f.numbered(number))
		// A pipe is no such file. Opening it waits until a program writes into it,
		// and reading it takes the text away from the program that should get it.
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if os.SameFile(info, f.info) {
			break
		}
		name, next = f.numbered(number), info
	}
	if next == nil {
		return nil, nil
	}
	file, err := f.folder.Open(name)
	if err != nil {
		return nil, nil
	}
	if info, err := file.Stat(); err != nil || !os.SameFile(info, next) {
		_ = file.Close()
		return nil, nil
	}
	return file, next
}

// numbered is the name of the file with a number.
func (f *follower) numbered(number int) string {
	if number == 0 {
		return f.name
	}
	return f.name + "." + strconv.Itoa(number)
}
