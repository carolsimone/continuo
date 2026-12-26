package portstest

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// RunLiveOutputBufferContract holds the buffer newBuffer builds to the
// behaviour every ports.LiveOutputBuffer shares. Each test gets a buffer of
// its own from newBuffer, which keeps at most maxBytes of an attempt's
// printed bytes.
func RunLiveOutputBufferContract(t *testing.T, newBuffer func(t *testing.T, maxBytes int) ports.LiveOutputBuffer) {
	t.Helper()
	ctx := context.Background()
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	printed := func(offset uint64, data string) model.OutputPiece {
		return model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Offset: offset, Data: []byte(data)}
	}
	// readAll reads every entry of the attempt after after, without waiting.
	readAll := func(t *testing.T, b ports.LiveOutputBuffer, attempt uuid.UUID, after string) []model.OutputEntry {
		t.Helper()
		var all []model.OutputEntry
		for {
			got, err := b.Read(ctx, attempt, after, 0)
			require.NoError(t, err)
			if len(got) == 0 {
				return all
			}
			all = append(all, got...)
			after = got[len(got)-1].Cursor
		}
	}
	pieces := func(entries []model.OutputEntry) []model.OutputPiece {
		var out []model.OutputPiece
		for _, e := range entries {
			p := e.OutputPiece
			p.At = p.At.UTC()
			out = append(out, p)
		}
		return out
	}

	t.Run("the pieces come back in order, each with its cursor", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		started := model.OutputPiece{Container: "dbt-job", Kind: model.OutputStarted, At: at}
		ended := model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded, At: at.Add(time.Minute), ExitCode: 3, Reason: "Error"}
		for _, p := range []model.OutputPiece{started, printed(0, "one\n"), printed(4, "two\n"), ended} {
			require.NoError(t, b.Append(ctx, attempt, p))
		}
		got := readAll(t, b, attempt, "")
		assert.Equal(t, []model.OutputPiece{started, printed(0, "one\n"), printed(4, "two\n"), ended}, pieces(got))
		for i, e := range got {
			assert.NotEmpty(t, e.Cursor, "entry %d", i)
		}
		assert.Empty(t, readAll(t, b, uuid.New(), ""), "another attempt holds nothing")
	})

	t.Run("a reader that passes its last cursor neither misses nor repeats an entry", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		require.NoError(t, b.Append(ctx, attempt, printed(0, "one\n")))
		require.NoError(t, b.Append(ctx, attempt, printed(4, "two\n")))
		first := readAll(t, b, attempt, "")
		require.Len(t, first, 2)
		require.NoError(t, b.Append(ctx, attempt, printed(8, "three\n")))
		again := readAll(t, b, attempt, first[1].Cursor)
		assert.Equal(t, []model.OutputPiece{printed(8, "three\n")}, pieces(again))
		assert.Equal(t, []model.OutputPiece{printed(4, "two\n"), printed(8, "three\n")}, pieces(readAll(t, b, attempt, first[0].Cursor)))
	})

	t.Run("bytes it holds are taken once", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		require.NoError(t, b.Append(ctx, attempt, printed(0, "one\n")))
		require.NoError(t, b.Append(ctx, attempt, printed(0, "one\n")), "sent again whole")
		require.NoError(t, b.Append(ctx, attempt, printed(2, "e\ntwo\n")), "sent again in part")
		assert.Equal(t, []model.OutputPiece{printed(0, "one\n"), printed(4, "two\n")}, pieces(readAll(t, b, attempt, "")))
		held, err := b.Held(ctx, attempt, "dbt-job")
		require.NoError(t, err)
		assert.Equal(t, model.OutputHeld{UpTo: 8}, held)
	})

	t.Run("a start and an end are taken once each", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		started := model.OutputPiece{Container: "dbt-job", Kind: model.OutputStarted, At: at}
		ended := model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded, At: at, Reason: "Completed"}
		for _, p := range []model.OutputPiece{started, started, ended, ended} {
			require.NoError(t, b.Append(ctx, attempt, p))
		}
		assert.Equal(t, []model.OutputPiece{started, ended}, pieces(readAll(t, b, attempt, "")))
		held, err := b.Held(ctx, attempt, "dbt-job")
		require.NoError(t, err)
		assert.Equal(t, model.OutputHeld{Ended: true}, held)
	})

	t.Run("each container is held on its own", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		require.NoError(t, b.Append(ctx, attempt, printed(0, "one\n")))
		compile := model.OutputPiece{Container: "compile", Kind: model.OutputPrinted, Data: []byte("compiling\n")}
		require.NoError(t, b.Append(ctx, attempt, compile))
		held, err := b.Held(ctx, attempt, "compile")
		require.NoError(t, err)
		assert.Equal(t, model.OutputHeld{UpTo: 10}, held)
		none, err := b.Held(ctx, attempt, "seed-check")
		require.NoError(t, err)
		assert.Equal(t, model.OutputHeld{}, none)
	})

	t.Run("it says which containers started and have not ended", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		running, err := b.Running(ctx, attempt)
		require.NoError(t, err)
		assert.Empty(t, running)
		for _, c := range []string{"compile", "dbt-job"} {
			require.NoError(t, b.Append(ctx, attempt, model.OutputPiece{Container: c, Kind: model.OutputStarted, At: at}))
		}
		require.NoError(t, b.Append(ctx, attempt, model.OutputPiece{Container: "compile", Kind: model.OutputEnded, At: at}))
		require.NoError(t, b.Append(ctx, attempt, model.OutputPiece{Container: "seed-check", Kind: model.OutputEnded, At: at}))
		running, err = b.Running(ctx, attempt)
		require.NoError(t, err)
		assert.Equal(t, []string{"dbt-job"}, running, "a container whose end came without its start is not running")
	})

	t.Run("over its limit it drops the oldest bytes and keeps the newest", func(t *testing.T) {
		b, attempt := newBuffer(t, 10), uuid.New()
		require.NoError(t, b.Append(ctx, attempt, printed(0, "aaaa")))
		require.NoError(t, b.Append(ctx, attempt, printed(4, "bbbb")))
		require.NoError(t, b.Append(ctx, attempt, printed(8, "cccc")))
		assert.Equal(t, []model.OutputPiece{printed(4, "bbbb"), printed(8, "cccc")}, pieces(readAll(t, b, attempt, "")))
		held, err := b.Held(ctx, attempt, "dbt-job")
		require.NoError(t, err)
		assert.Equal(t, uint64(12), held.UpTo, "dropping old bytes does not move what it holds up to")
	})

	t.Run("a read returns at most 256 entries, and the next read the rest", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		for i := range 300 {
			require.NoError(t, b.Append(ctx, attempt, printed(uint64(i), "x")))
		}
		first, err := b.Read(ctx, attempt, "", 0)
		require.NoError(t, err)
		require.Len(t, first, 256)
		rest, err := b.Read(ctx, attempt, first[255].Cursor, 0)
		require.NoError(t, err)
		assert.Len(t, rest, 44)
	})

	t.Run("a read with nothing new waits for the next piece", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		require.NoError(t, b.Append(ctx, attempt, printed(0, "one\n")))
		first := readAll(t, b, attempt, "")
		go func() {
			time.Sleep(100 * time.Millisecond)
			_ = b.Append(context.Background(), attempt, printed(4, "two\n"))
		}()
		began := time.Now()
		got, err := b.Read(ctx, attempt, first[0].Cursor, 5*time.Second)
		require.NoError(t, err)
		assert.Less(t, time.Since(began), 2*time.Second, "it returned once the piece came")
		assert.Equal(t, []model.OutputPiece{printed(4, "two\n")}, pieces(got))

		began = time.Now()
		none, err := b.Read(ctx, attempt, got[0].Cursor, 200*time.Millisecond)
		require.NoError(t, err)
		assert.Empty(t, none)
		assert.GreaterOrEqual(t, time.Since(began), 150*time.Millisecond, "it waited")
	})

	t.Run("a read that may wait less than a millisecond returns at once", func(t *testing.T) {
		b, attempt := newBuffer(t, 1<<20), uuid.New()
		began := time.Now()
		none, err := b.Read(ctx, attempt, "", 300*time.Microsecond)
		require.NoError(t, err)
		assert.Empty(t, none)
		assert.Less(t, time.Since(began), time.Second)
	})

	t.Run("a cursor that is no entry's form is refused", func(t *testing.T) {
		b := newBuffer(t, 1<<20)
		for _, bad := range []string{"x", "12", "1-2-3", strings.Repeat("9", 40) + "-0"} {
			_, err := b.Read(ctx, uuid.New(), bad, 0)
			assert.ErrorIs(t, err, ports.ErrInvalidCursor, "cursor %q", bad)
		}
	})
}
