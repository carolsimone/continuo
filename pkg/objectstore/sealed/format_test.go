package sealed_test

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// acmeLog is a key of the tenant acme's folder.
const acmeLog = "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d1.log"

// keysOf is the keys of the install key made of 32 bytes b.
func keysOf(t *testing.T, b byte) *sealed.Keys {
	t.Helper()
	keys, err := sealed.NewKeys(bytes.Repeat([]byte{b}, 32))
	require.NoError(t, err)
	return keys
}

// sealOf seals plain for key, written in pieces of piece bytes.
func sealOf(t *testing.T, keys *sealed.Keys, key string, plain []byte, piece int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := keys.NewWriter(&buf, key)
	require.NoError(t, err)
	for rest := plain; len(rest) > 0; {
		n := min(piece, len(rest))
		_, err := w.Write(rest[:n])
		require.NoError(t, err)
		rest = rest[n:]
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// openOf reads the plaintext of the sealed object at key.
func openOf(keys *sealed.Keys, key string, object []byte) ([]byte, error) {
	r, err := keys.NewReader(bytes.NewReader(object), key)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}

// plainOf is n bytes no compression would shrink.
func plainOf(n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(int64(n))).Read(b) //nolint:gosec // G404: test bytes, not a secret.
	return b
}

// A file sealed for its key reads back as the bytes written, whatever its
// size and however it was written; its stored size is the one SealedSize
// gives, PlainSize gives its plaintext size back, and none of its plaintext
// shows in what is stored.
func TestASealedFileReadsBackAsItsBytes(t *testing.T) {
	keys := keysOf(t, 1)
	for _, size := range []int{0, 1, sealed.SegmentPlainBytes, sealed.SegmentPlainBytes + 1, 3*sealed.SegmentPlainBytes - 7, 50 << 20} {
		plain := plainOf(size)
		for _, piece := range []int{1 << 20, 1000} {
			if size > 1<<20 && piece < 1<<20 {
				continue
			}
			object := sealOf(t, keys, acmeLog, plain, piece)

			got, err := openOf(keys, acmeLog, object)
			require.NoError(t, err, "size %d", size)
			assert.Equal(t, plain, got, "size %d, written %d bytes at a time", size, piece)
			assert.Equal(t, sealed.SealedSize(int64(size)), int64(len(object)), "size %d", size)
			plainSize, err := sealed.PlainSize(int64(len(object)))
			require.NoError(t, err)
			assert.Equal(t, int64(size), plainSize)
			if size >= 32 {
				assert.False(t, bytes.Contains(object, plain[:32]), "size %d: the plaintext shows in the stored bytes", size)
			}
		}
	}
}

// Two objects sealed from the same bytes for the same key differ, since each
// takes a salt and a nonce prefix of its own.
func TestTwoSealsOfOneFileDiffer(t *testing.T) {
	keys := keysOf(t, 1)
	plain := plainOf(100)
	assert.NotEqual(t, sealOf(t, keys, acmeLog, plain, 100), sealOf(t, keys, acmeLog, plain, 100))
}

// A sealed object read as anything but what it was sealed as is refused
// with ErrUnreadable: a changed byte, a cut-off end, swapped or dropped
// segments, another tenant's folder, another key in the same folder and
// another install key.
func TestASealedFileIsRefusedWhenItIsNotWhatWasSealed(t *testing.T) {
	keys := keysOf(t, 1)
	plain := plainOf(3*sealed.SegmentPlainBytes + 10)
	object := sealOf(t, keys, acmeLog, plain, 1<<20)
	segment := func(i int) (int, int) {
		start := sealed.HeaderBytes + i*sealed.SegmentBytes
		return start, min(start+sealed.SegmentBytes, len(object))
	}
	changed := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(object)) }

	cases := map[string]struct {
		keys   *sealed.Keys
		key    string
		object []byte
	}{
		"a changed byte":           {keys, acmeLog, changed(func(b []byte) []byte { b[len(b)/2] ^= 1; return b })},
		"a changed header":         {keys, acmeLog, changed(func(b []byte) []byte { b[10] ^= 1; return b })},
		"a cut-off end":            {keys, acmeLog, object[:len(object)-1]},
		"the last segment cut off": {keys, acmeLog, func() []byte { s, _ := segment(3); return object[:s] }()},
		"swapped segments": {keys, acmeLog, changed(func(b []byte) []byte {
			s0, e0 := segment(0)
			s1, e1 := segment(1)
			first := bytes.Clone(b[s0:e0])
			copy(b[s0:e0], b[s1:e1])
			copy(b[s1:e1], first)
			return b
		})},
		"a dropped segment": {keys, acmeLog, func() []byte {
			s1, e1 := segment(1)
			return append(bytes.Clone(object[:s1]), object[e1:]...)
		}()},
		"bytes after the last segment": {keys, acmeLog, append(bytes.Clone(object), 0)},
		"only a header":                {keys, acmeLog, object[:sealed.HeaderBytes]},
		"half a header":                {keys, acmeLog, object[:sealed.HeaderBytes/2]},
		"no sealed object":             {keys, acmeLog, plain},
		"another tenant's folder":      {keys, "tenants/globex/logs/task-executions/sales/analytics/fct_orders/d1.log", object},
		"another key":                  {keys, "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d2.log", object},
		"another install key":          {keysOf(t, 2), acmeLog, object},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := openOf(c.keys, c.key, c.object)
			require.Error(t, err)
			assert.True(t, errors.Is(err, sealed.ErrUnreadable), "got %v", err)
		})
	}
}

// Only a key in a tenant's folder is sealed or read, its tenant named.
func TestOnlyAKeyInATenantsFolderIsSealed(t *testing.T) {
	keys := keysOf(t, 1)
	for _, key := range []string{"logs/task-executions/sales/x.log", "tenants/", "tenants//x.log", "tenants/acme", "tenants/acme/", ""} {
		_, err := keys.NewWriter(io.Discard, key)
		assert.ErrorIs(t, err, sealed.ErrNotATenantKey, "writing %q", key)
		_, err = keys.NewReader(bytes.NewReader(nil), key)
		assert.ErrorIs(t, err, sealed.ErrNotATenantKey, "reading %q", key)
	}
	tenant, err := sealed.TenantOf(acmeLog)
	require.NoError(t, err)
	assert.Equal(t, "acme", tenant)
}

// The install key is 32 bytes, read from base64; any other value is refused.
func TestTheInstallKeyIsThirtyTwoBytes(t *testing.T) {
	_, err := sealed.ParseKeys("AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=")
	require.NoError(t, err)
	for _, bad := range []string{"", "AQEB", "not base64!", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQ=="} {
		_, err := sealed.ParseKeys(bad)
		assert.Error(t, err, "%q", bad)
	}
}

// A stored size no sealed object has is refused.
func TestPlainSizeRefusesASizeNoSealedObjectHas(t *testing.T) {
	for _, size := range []int64{0, sealed.HeaderBytes, sealed.HeaderBytes + 15, sealed.HeaderBytes + sealed.SegmentBytes + 15} {
		_, err := sealed.PlainSize(size)
		assert.ErrorIs(t, err, sealed.ErrUnreadable, "size %d", size)
	}
}
