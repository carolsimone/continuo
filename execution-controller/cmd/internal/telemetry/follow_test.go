package telemetry

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dbt can rename its files at any moment, and the follower needs several calls
// to the system to find the next one. Here dbt takes its next steps before each
// of those calls: mostly none, and now and then up to three files' worth. Chance
// says how many, and says the same in every run of the test.
func TestFollowerLosesNoLineWhileTheFilesAreRenamed(t *testing.T) {
	t.Parallel()
	const files = 12
	var want []string
	for line := range files * linesPerFile {
		want = append(want, fmt.Sprintln(line))
	}
	for seed := range uint64(100) {
		folder, chance := t.TempDir(), rand.New(rand.NewPCG(seed, 0)) //nolint:gosec // G404: chance for a test
		steps := stepsOfDbt(folder, files)
		var read []string
		before := func() {
			if chance.IntN(16) != 0 {
				return
			}
			for range chance.IntN(24) {
				if len(steps) == 0 || len(read) < steps[0].read {
					return
				}
				if err := steps[0].do(); !errors.Is(err, fs.ErrNotExist) {
					require.NoError(t, err)
				}
				steps = steps[1:]
			}
		}

		follow := follower{folder: steppedFolder{os.DirFS(folder).(fs.StatFS), before}, name: "dbt.log"}
		take := func(line []byte) {
			read = append(read, string(line))
			require.LessOrEqual(t, len(read), len(want), "seed %d", seed)
		}
		for calls := 0; len(steps) > 0 && calls < 10_000; calls++ {
			follow.read(take)
		}
		// The last send reads once more.
		follow.read(take)

		require.Equal(t, want, read, "seed %d", seed)
	}
}

// Of a long text only the start is kept, and the line stays JSON: no escape is
// cut in two, wherever it lies, and what follows the text is whole. The follower
// can find any part of a line written when it reads.
func TestOfALongTextOnlyTheStartIsKept(t *testing.T) {
	t.Parallel()
	// longest is the length of the longest end below.
	const longest = 12
	var log strings.Builder
	var want []string
	for _, end := range []string{"b", "é", `\"`, `\\`, `\/`, `\n`, `\u00e9`, `\ud83d\ude00`} {
		for shift := range longest {
			text := strings.Repeat("a", textLimit-shift) + strings.Repeat(end, longest)
			fmt.Fprintf(&log, `{"data": {"sql": "%s"}, "info": {"msg": "%s", "name": "a \"%d\""}}`+"\n", text, text, len(want))
			want = append(want, text)
		}
	}
	folder, chance := t.TempDir(), rand.New(rand.NewPCG(1, 0)) //nolint:gosec // G404: chance for a test
	file, err := os.Create(filepath.Join(folder, "dbt.log"))   //nolint:gosec // G304: the test's own file
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	follow := follower{folder: os.DirFS(folder), name: "dbt.log"}

	read := 0
	for rest := log.String(); rest != ""; {
		part := min(len(rest), chance.IntN(2*textLimit))
		_, err := file.WriteString(rest[:part])
		require.NoError(t, err)
		rest = rest[part:]
		follow.read(func(line []byte) {
			var got struct {
				Data struct{ SQL string }
				Info struct{ Msg, Name string }
			}
			require.NoError(t, json.Unmarshal(line, &got))
			var whole string
			require.NoError(t, json.Unmarshal([]byte(`"`+want[read]+`"`), &whole))
			for _, start := range []string{got.Data.SQL, got.Info.Msg} {
				require.InDelta(t, textLimit, len(start), 2*longest)
				// Half of a character that is not ASCII reads as U+FFFD.
				require.True(t, strings.HasPrefix(whole, strings.TrimSuffix(start, "\ufffd")))
			}
			require.Equal(t, fmt.Sprintf(`a "%d"`, read), got.Info.Name)
			read++
		})
	}
	assert.Len(t, want, read)
}

// A line can be no JSON, or still too long though its texts are cut. At most
// lineLimit bytes of it are kept, and the line after it is whole.
func TestALineAfterOneThatIsNoJSONIsWhole(t *testing.T) {
	t.Parallel()
	const next = `{"info": {"name": "SQLQuery"}}` + "\n"
	for name, before := range map[string]string{
		"a text without an end":      `10:00:00  Running "dbt`,
		"a long text without an end": `"` + strings.Repeat("a", 2*textLimit),
		"half an escape":             `"a \`,
		"half an accent":             `"\u00`,
		"many texts":                 `[` + strings.Repeat(`"a", `, lineLimit) + `"a"]`,
	} {
		for _, file := range []string{"the same file", "the next file"} {
			t.Run(name+" in "+file, func(t *testing.T) {
				t.Parallel()
				folder := t.TempDir()
				write := func(name, text string) {
					require.NoError(t, os.WriteFile(filepath.Join(folder, name), []byte(text), 0o600))
				}
				if file == "the same file" {
					write("dbt.log", before+"\n"+next)
				} else {
					write("dbt.log.1", before)
					write("dbt.log", next)
				}

				var read []string
				follow := follower{folder: os.DirFS(folder), name: "dbt.log"}
				follow.read(func(line []byte) { read = append(read, string(line)) })

				require.NotEmpty(t, read)
				assert.Equal(t, next, read[len(read)-1])
				assert.LessOrEqual(t, len(read[0]), lineLimit)
			})
		}
	}
}

// linesPerFile is how many lines dbt writes into a file before it is full.
const linesPerFile = 2

// step is one call to the system with which dbt writes its log.
type step struct {
	do func() error
	// read is how many lines the follower has read before it.
	read int
}

// stepsOfDbt are the steps with which dbt writes that many files of numbered
// lines into folder.
func stepsOfDbt(folder string, files int) []step {
	log := filepath.Join(folder, "dbt.log")
	name := func(number int) string {
		if number == 0 {
			return log
		}
		return fmt.Sprintf("%s.%d", log, number)
	}
	var steps []step
	for file := range files {
		// The first rename drops the oldest file. A follower that has not started
		// to read it loses its lines, so dbt is never that far ahead here.
		dropped := file - 1 - oldFiles
		add := func(do func() error) {
			steps = append(steps, step{do, max(0, dropped*linesPerFile+1)})
		}
		for number := oldFiles; file > 0 && number > 0; number-- {
			add(func() error { return os.Rename(name(number-1), name(number)) })
		}
		add(func() error { return os.WriteFile(log, nil, 0o600) })
		for line := range linesPerFile {
			add(func() error {
				opened, err := os.OpenFile(log, os.O_APPEND|os.O_WRONLY, 0) //nolint:gosec // G304: the test's own file
				if err != nil {
					return err
				}
				_, err = fmt.Fprintln(opened, file*linesPerFile+line)
				return errors.Join(err, opened.Close())
			})
		}
	}
	return steps
}

// steppedFolder is a folder in which before runs before each call.
type steppedFolder struct {
	fs.StatFS
	before func()
}

func (f steppedFolder) Stat(name string) (fs.FileInfo, error) {
	f.before()
	return f.StatFS.Stat(name)
}

func (f steppedFolder) Open(name string) (fs.File, error) {
	f.before()
	file, err := f.StatFS.Open(name)
	return steppedFile{file, f.before}, err
}

type steppedFile struct {
	fs.File
	before func()
}

func (f steppedFile) Read(p []byte) (int, error) {
	f.before()
	return f.File.Read(p)
}
