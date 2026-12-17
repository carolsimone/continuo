// Package sealed keeps a tenant's files in object storage encrypted with a
// key of that tenant's own: continuo sealed object v1.
//
// An object is a header and then segments:
//
//	header   "CSO1" | segment size, big-endian uint32 | salt (32) | nonce prefix (7)   47 bytes
//	segment  AES-256-GCM(file key, nonce = prefix | index, big-endian uint32 | last, plaintext, AAD = header)
//
// Every segment is SegmentBytes of ciphertext (SegmentPlainBytes of plaintext
// and a 16-byte tag) but the last, which is shorter or as long, and is the
// only one whose last byte of nonce is 1; an empty file is one empty last
// segment. The tenant key is HKDF-SHA256 of the install key with the tenant
// in its info, and the file key HKDF-SHA256 of the tenant key with the
// object's salt and its key (never its bucket) in its info, so an object
// reads back only from the key it was sealed for, with its own tenant's key,
// whole and in order.
package sealed

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

// The sizes of the format.
const (
	// HeaderBytes is the length of an object's header.
	HeaderBytes = magicBytes + 4 + saltBytes + prefixBytes
	// SegmentBytes is the length of every segment but the last.
	SegmentBytes = 1 << 16
	// SegmentPlainBytes is the plaintext a full segment holds.
	SegmentPlainBytes = SegmentBytes - tagBytes
)

const (
	magic       = "CSO1"
	magicBytes  = 4
	saltBytes   = 32
	prefixBytes = 7
	tagBytes    = 16
	keyBytes    = 32
	tenantInfo  = "continuo tenant key v1\x00"
	objectInfo  = "continuo object v1\x00"
	tenantsRoot = "tenants/"
)

// ErrUnreadable is the error, wrapped, of an object that is no sealed object
// the key it is read from and its tenant's key open: changed, cut off, out
// of order, or sealed for another key, tenant or install key.
var ErrUnreadable = errors.New("the object is no sealed object of its key")

// ErrNotATenantKey is the error of a key outside a tenant's folder: only a
// key tenants/<tenant>/<rest> is sealed.
var ErrNotATenantKey = errors.New("the key is in no tenant's folder")

// Keys holds the install key and derives each tenant's key from it.
type Keys struct {
	install []byte
}

// NewKeys returns the keys of install, which is 32 bytes.
func NewKeys(install []byte) (*Keys, error) {
	if len(install) != keyBytes {
		return nil, fmt.Errorf("the install key is %d bytes, not %d", len(install), keyBytes)
	}
	return &Keys{install: bytes.Clone(install)}, nil
}

// ParseKeys returns the keys of the install key encoded, standard base64 of
// 32 bytes.
func ParseKeys(encoded string) (*Keys, error) {
	install, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil {
		return nil, fmt.Errorf("the install key is no base64: %w", err)
	}
	return NewKeys(install)
}

// TenantOf is the tenant whose folder key is in: key is
// tenants/<tenant>/<rest>, neither empty.
func TenantOf(key string) (string, error) {
	rest, ok := strings.CutPrefix(key, tenantsRoot)
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrNotATenantKey, key)
	}
	tenant, inside, ok := strings.Cut(rest, "/")
	if !ok || tenant == "" || inside == "" {
		return "", fmt.Errorf("%w: %q", ErrNotATenantKey, key)
	}
	return tenant, nil
}

// SealedSize is the stored size of a file of plain bytes.
func SealedSize(plain int64) int64 {
	return HeaderBytes + plain + tagBytes*segments(plain)
}

// segments is how many segments a file of plain bytes is sealed in.
func segments(plain int64) int64 {
	return max(1, (plain+SegmentPlainBytes-1)/SegmentPlainBytes)
}

// PlainSize is the plaintext size of a sealed object stored as size bytes,
// ErrUnreadable for a size no sealed object has.
func PlainSize(size int64) (int64, error) {
	body := size - HeaderBytes
	if body < tagBytes {
		return 0, fmt.Errorf("%w: %d bytes hold no segment", ErrUnreadable, size)
	}
	n := (body + SegmentBytes - 1) / SegmentBytes
	if last := body - (n-1)*SegmentBytes; last < tagBytes {
		return 0, fmt.Errorf("%w: %d bytes end in a segment shorter than its tag", ErrUnreadable, size)
	}
	return body - tagBytes*n, nil
}

// fileAEAD is the AES-256-GCM of the file key of key, under its tenant's
// key, for salt.
func (k *Keys) fileAEAD(key string, salt []byte) (cipher.AEAD, error) {
	tenant, err := TenantOf(key)
	if err != nil {
		return nil, err
	}
	tenantKey, err := hkdf.Key(sha256.New, k.install, nil, tenantInfo+tenant, keyBytes)
	if err != nil {
		return nil, fmt.Errorf("derive the key of tenant %s: %w", tenant, err)
	}
	fileKey, err := hkdf.Key(sha256.New, tenantKey, salt, objectInfo+key, keyBytes)
	if err != nil {
		return nil, fmt.Errorf("derive the key of %s: %w", key, err)
	}
	block, err := aes.NewCipher(fileKey)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// nonceOf is the nonce of the segment index, last or not, of an object
// whose nonce prefix is prefix.
func nonceOf(prefix []byte, index uint32, last bool) []byte {
	nonce := make([]byte, 0, prefixBytes+5)
	nonce = append(nonce, prefix...)
	nonce = binary.BigEndian.AppendUint32(nonce, index)
	if last {
		return append(nonce, 1)
	}
	return append(nonce, 0)
}

// NewWriter returns a writer that seals what it is given into w, as the
// object at key, a key in a tenant's folder: Close writes the last segment,
// and an object never closed is incomplete, and refused when read.
func (k *Keys) NewWriter(w io.Writer, key string) (io.WriteCloser, error) {
	salt := make([]byte, saltBytes)
	prefix := make([]byte, prefixBytes)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	if _, err := rand.Read(prefix); err != nil {
		return nil, err
	}
	return k.newWriter(w, key, salt, prefix)
}

// newWriter is NewWriter with the salt and nonce prefix given.
func (k *Keys) newWriter(w io.Writer, key string, salt, prefix []byte) (*writer, error) {
	aead, err := k.fileAEAD(key, salt)
	if err != nil {
		return nil, err
	}
	header := make([]byte, 0, HeaderBytes)
	header = append(header, magic...)
	header = binary.BigEndian.AppendUint32(header, SegmentBytes)
	header = append(header, salt...)
	header = append(header, prefix...)
	return &writer{w: w, aead: aead, header: header, prefix: prefix, buf: make([]byte, 0, SegmentPlainBytes+1)}, nil
}

// writer seals into w a segment at a time; buf holds the plaintext not
// sealed yet, which goes out once more follows it, so the last segment is
// known when Close comes.
type writer struct {
	w       io.Writer
	aead    cipher.AEAD
	header  []byte
	prefix  []byte
	buf     []byte
	index   uint32
	started bool
	closed  bool
	err     error
}

func (s *writer) Write(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	if s.closed {
		return 0, errors.New("write after close")
	}
	written := 0
	for len(p) > 0 {
		if len(s.buf) == SegmentPlainBytes {
			if err := s.seal(false); err != nil {
				return written, err
			}
		}
		n := min(len(p), SegmentPlainBytes-len(s.buf))
		s.buf = append(s.buf, p[:n]...)
		p = p[n:]
		written += n
	}
	return written, nil
}

// Close seals the last segment.
func (s *writer) Close() error {
	if s.err != nil {
		return s.err
	}
	if s.closed {
		return nil
	}
	s.closed = true
	return s.seal(true)
}

// seal writes buf as the next segment, after the header when it is the
// first, and empties it.
func (s *writer) seal(last bool) error {
	if !s.started {
		if _, err := s.w.Write(s.header); err != nil {
			s.err = err
			return err
		}
		s.started = true
	}
	if s.index == math.MaxUint32 {
		s.err = errors.New("the object holds more segments than the format numbers")
		return s.err
	}
	out := s.aead.Seal(nil, nonceOf(s.prefix, s.index, last), s.buf, s.header)
	if _, err := s.w.Write(out); err != nil {
		s.err = err
		return err
	}
	s.index++
	s.buf = s.buf[:0]
	return nil
}

// NewReader returns a reader of the plaintext of the sealed object r holds,
// read from key, a key in a tenant's folder. It fails with ErrUnreadable as
// soon as what it reads is no sealed object of key: the plaintext it gave
// before belongs to the object's first segments, and the object as a whole
// is unread.
func (k *Keys) NewReader(r io.Reader, key string) (io.Reader, error) {
	if _, err := TenantOf(key); err != nil {
		return nil, err
	}
	return &reader{keys: k, key: key, r: bufio.NewReaderSize(r, SegmentBytes+1)}, nil
}

// reader opens a sealed object a segment at a time.
type reader struct {
	keys   *Keys
	key    string
	r      *bufio.Reader
	aead   cipher.AEAD
	header []byte
	prefix []byte
	index  uint32
	plain  []byte
	done   bool
	err    error
}

func (o *reader) Read(p []byte) (int, error) {
	for len(o.plain) == 0 {
		if o.err != nil {
			return 0, o.err
		}
		if o.done {
			return 0, io.EOF
		}
		if err := o.next(); err != nil {
			o.err = err
			return 0, err
		}
	}
	n := copy(p, o.plain)
	o.plain = o.plain[n:]
	return n, nil
}

// next reads the header when none is read yet, then opens the next segment.
func (o *reader) next() error {
	if o.aead == nil {
		if err := o.readHeader(); err != nil {
			return err
		}
	}
	segment := make([]byte, SegmentBytes)
	n, err := io.ReadFull(o.r, segment)
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
	case err != nil:
		return err
	}
	segment = segment[:n]
	last := n < SegmentBytes
	if !last {
		if _, err := o.r.Peek(1); errors.Is(err, io.EOF) {
			last = true
		} else if err != nil {
			return err
		}
	}
	if n < tagBytes {
		return fmt.Errorf("%w: %s ends before its last segment", ErrUnreadable, o.key)
	}
	plain, err := o.aead.Open(nil, nonceOf(o.prefix, o.index, last), segment, o.header)
	if err != nil {
		return fmt.Errorf("%w: segment %d of %s does not open", ErrUnreadable, o.index, o.key)
	}
	if o.index == math.MaxUint32 && !last {
		return fmt.Errorf("%w: %s holds more segments than the format numbers", ErrUnreadable, o.key)
	}
	o.index++
	o.plain = plain
	o.done = last
	return nil
}

// readHeader reads and checks the object's header and derives its file key.
func (o *reader) readHeader() error {
	header := make([]byte, HeaderBytes)
	if _, err := io.ReadFull(o.r, header); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: %s ends inside its header", ErrUnreadable, o.key)
		}
		return err
	}
	if string(header[:magicBytes]) != magic {
		return fmt.Errorf("%w: %s is no sealed object", ErrUnreadable, o.key)
	}
	if size := binary.BigEndian.Uint32(header[magicBytes:]); size != SegmentBytes {
		return fmt.Errorf("%w: %s has segments of %d bytes, not %d", ErrUnreadable, o.key, size, SegmentBytes)
	}
	salt := header[magicBytes+4 : magicBytes+4+saltBytes]
	aead, err := o.keys.fileAEAD(o.key, salt)
	if err != nil {
		return err
	}
	o.aead, o.header, o.prefix = aead, header, header[magicBytes+4+saltBytes:]
	return nil
}
