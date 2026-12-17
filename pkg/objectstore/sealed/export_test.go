package sealed

import "io"

// NewWriterWith is NewWriter with the salt and nonce prefix given, so a test
// vector seals to the same bytes every time.
func NewWriterWith(k *Keys, w io.Writer, key string, salt, prefix []byte) (io.WriteCloser, error) {
	return k.newWriter(w, key, salt, prefix)
}
