package sealed_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// vectorsPath is the file of test vectors every implementation of the format
// reads: topology-controller's and dbt's tests read their copies of it, which
// TestSharedFixtures_PythonCopiesAreIdentical in pkg/streams holds to this
// one.
const vectorsPath = "testdata/sealed_object_vectors.json"

// vectors is the file's content. A sealed object is given whole when it is
// small, and by its size and SHA-256 always; its plaintext is plain_size
// bytes, byte i being i % 251.
type vectors struct {
	Format     string   `json:"format"`
	InstallKey string   `json:"install_key"`
	Sealed     []vector `json:"sealed"`
	Refused    []vector `json:"refused"`
}

type vector struct {
	Name         string `json:"name"`
	Key          string `json:"key"`
	InstallKey   string `json:"install_key,omitempty"`
	Salt         string `json:"salt,omitempty"`
	NoncePrefix  string `json:"nonce_prefix,omitempty"`
	PlainSize    int    `json:"plain_size"`
	SealedSize   int    `json:"sealed_size,omitempty"`
	SealedSHA256 string `json:"sealed_sha256,omitempty"`
	Object       string `json:"sealed,omitempty"`
}

// keysOfBase64 is the keys of an install key written as the vectors write
// it, standard base64.
func keysOfBase64(encoded string) (*sealed.Keys, error) {
	install, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	return sealed.NewKeys(install)
}

// patternOf is the plaintext of a vector of n bytes.
func patternOf(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

// sealVector seals v's plaintext with its salt and nonce prefix.
func sealVector(t *testing.T, keys *sealed.Keys, v vector) []byte {
	t.Helper()
	salt, err := hex.DecodeString(v.Salt)
	require.NoError(t, err)
	prefix, err := hex.DecodeString(v.NoncePrefix)
	require.NoError(t, err)
	var buf bytes.Buffer
	w, err := sealed.NewWriterWith(keys, &buf, v.Key, salt, prefix)
	require.NoError(t, err)
	_, err = w.Write(patternOf(v.PlainSize))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// Each sealed vector seals to its exact bytes and opens to its plaintext, and
// each refused vector is refused: the format is the one the vectors fix, for
// Go as for Python.
func TestTheSealedObjectVectorsHold(t *testing.T) {
	raw, err := os.ReadFile(vectorsPath)
	require.NoError(t, err, "run go test ./objectstore/sealed/ -run TestTheVectorsFileIsTheOneTheFormatWrites -update to write the vectors")
	var file vectors
	require.NoError(t, json.Unmarshal(raw, &file))
	assert.Equal(t, "continuo sealed object v1", file.Format)
	keys, err := keysOfBase64(file.InstallKey)
	require.NoError(t, err)
	require.NotEmpty(t, file.Sealed)
	for _, v := range file.Sealed {
		t.Run(v.Name, func(t *testing.T) {
			object := sealVector(t, keys, v)
			sum := sha256.Sum256(object)
			assert.Equal(t, v.SealedSHA256, hex.EncodeToString(sum[:]))
			assert.Equal(t, v.SealedSize, len(object))
			if v.Object != "" {
				want, err := base64.StdEncoding.DecodeString(v.Object)
				require.NoError(t, err)
				assert.Equal(t, want, object)
			}
			got, err := openOf(keys, v.Key, object)
			require.NoError(t, err)
			assert.Equal(t, patternOf(v.PlainSize), got)
		})
	}
	require.NotEmpty(t, file.Refused)
	for _, v := range file.Refused {
		t.Run(v.Name, func(t *testing.T) {
			k := keys
			if v.InstallKey != "" {
				k, err = keysOfBase64(v.InstallKey)
				require.NoError(t, err)
			}
			object, err := base64.StdEncoding.DecodeString(v.Object)
			require.NoError(t, err)
			_, err = openOf(k, v.Key, object)
			assert.ErrorIs(t, err, sealed.ErrUnreadable)
		})
	}
}

// update rewrites the vectors file from the format, with
// go test ./objectstore/sealed/ -run TestTheVectorsFileIsTheOneTheFormatWrites -update
// The vectors change only with the format.
var update = flag.Bool("update", false, "rewrite "+vectorsPath+" from the format")

// buildVectors is the vectors file the format writes: sealed objects of the
// sizes around a segment's edge, with fixed salts and nonce prefixes, and
// objects the format refuses.
func buildVectors(t *testing.T) vectors {
	t.Helper()
	install := bytes.Repeat([]byte{7}, 32)
	keys, err := sealed.NewKeys(install)
	require.NoError(t, err)
	file := vectors{Format: "continuo sealed object v1", InstallKey: base64.StdEncoding.EncodeToString(install)}
	key := "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d1.log"
	for i, c := range []struct {
		name string
		size int
	}{
		{"an empty file", 0}, {"one byte", 1}, {"a hundred bytes", 100},
		{"one full segment", sealed.SegmentPlainBytes}, {"one segment and a byte", sealed.SegmentPlainBytes + 1},
		{"two segments and ten bytes", 2*sealed.SegmentPlainBytes + 10},
	} {
		v := vector{Name: c.name, Key: key, PlainSize: c.size,
			Salt: hex.EncodeToString(bytes.Repeat([]byte{byte(16 + i)}, 32)), NoncePrefix: hex.EncodeToString(bytes.Repeat([]byte{byte(48 + i)}, 7))}
		object := sealVector(t, keys, v)
		sum := sha256.Sum256(object)
		v.SealedSHA256, v.SealedSize = hex.EncodeToString(sum[:]), len(object)
		if len(object) <= 1024 {
			v.Object = base64.StdEncoding.EncodeToString(object)
		}
		file.Sealed = append(file.Sealed, v)
	}
	small := file.Sealed[2]
	object, err := base64.StdEncoding.DecodeString(small.Object)
	require.NoError(t, err)
	refuse := func(name, key, install string, b []byte) {
		file.Refused = append(file.Refused, vector{Name: name, Key: key, InstallKey: install, Object: base64.StdEncoding.EncodeToString(b)})
	}
	changed := bytes.Clone(object)
	changed[len(changed)-20] ^= 1
	refuse("a changed byte", key, "", changed)
	header := bytes.Clone(object)
	header[5] ^= 1
	refuse("a changed header", key, "", header)
	refuse("a cut-off end", key, "", object[:len(object)-1])
	refuse("only a header", key, "", object[:sealed.HeaderBytes])
	refuse("no sealed object", key, "", patternOf(100))
	refuse("another tenant's folder", "tenants/globex/logs/task-executions/sales/analytics/fct_orders/d1.log", "", object)
	refuse("another key", "tenants/acme/logs/task-executions/sales/analytics/fct_orders/d2.log", "", object)
	refuse("another install key", key, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32)), object)
	return file
}

// The vectors file is the one the format writes, so a change to the format
// fails here until the vectors, and the Python copies of them, are rewritten.
func TestTheVectorsFileIsTheOneTheFormatWrites(t *testing.T) {
	out, err := json.MarshalIndent(buildVectors(t), "", "  ")
	require.NoError(t, err)
	out = append(out, '\n')
	if *update {
		require.NoError(t, os.WriteFile(vectorsPath, out, 0o644)) //nolint:gosec // G306: a test vectors file, read by tests.
	}
	stored, err := os.ReadFile(vectorsPath)
	require.NoError(t, err)
	assert.Equal(t, string(out), string(stored), "the format changed: rewrite the vectors with -update, then copy them to the Python tests")
}
