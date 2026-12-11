// Package filelink makes and checks the links through which the pods of a
// Job read and write the files their recipe names, on the worker's file
// port. A link names one Job, its attempt, one file of the recipe and one
// direction, in or out, and, for an input that must match its stamp, the
// stamp name it must match; it works until the Job's deadline. The worker signs
// each link with a key only it holds (HMAC-SHA256), so a pod cannot make a
// link to another Job's file or change one it was given. Which pod may use a
// link is checked by its caller: only a pod of the link's Job.
package filelink

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// Path is the path of the worker's file port under which each link's token
// is served: <file port URL><Path><token>.
const Path = "/files/"

// Link is what one link allows: the pods of Job, which runs Attempt, read
// (Out false) or write (Out true) the recipe's file File until Expires. A
// link to an input that never changes carries the recipe's CacheKey, so the
// worker serves it from the copy it keeps. A link to an input a container
// with a secret reads is Stamped: the worker serves the input only once its
// stamp was made under the recipe's stamp name StampName (domain/stamp).
type Link struct {
	Job       string
	Attempt   string
	File      string
	Out       bool
	CacheKey  string
	Expires   time.Time
	Stamped   bool
	StampName recipe.StampName
}

// fields is how many fields a link's token holds.
const fields = 9

// ErrRefused is the error, wrapped, of a link that was not made by this
// worker, was changed, or does not say what the caller needs.
var ErrRefused = errors.New("the link is refused")

// ErrExpired is the error, wrapped, of a link whose time has passed.
var ErrExpired = errors.New("the link has expired")

// KeyBytes is the size of a signing key.
const KeyBytes = 32

// Signer makes and checks links with one key.
type Signer struct {
	key []byte
}

// NewKey returns a new random signing key.
func NewKey() ([]byte, error) {
	key := make([]byte, KeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("make the file link key: %w", err)
	}
	return key, nil
}

// NewSigner returns a Signer with key, which must be KeyBytes long.
func NewSigner(key []byte) (Signer, error) {
	if len(key) != KeyBytes {
		return Signer{}, fmt.Errorf("a file link key is %d bytes, not %d", KeyBytes, len(key))
	}
	return Signer{key: append([]byte(nil), key...)}, nil
}

// Token returns the link's token: its fields and their signature, in a form
// that fits one path segment of a URL. The deadline counts in whole seconds.
func (s Signer) Token(l Link) string {
	body := encode(l)
	enc := base64.RawURLEncoding
	return enc.EncodeToString(body) + "." + enc.EncodeToString(s.sign(body))
}

// encode writes l's fields, each as its length, ':' and its bytes, so no
// field's content can be read as another's.
func encode(l Link) []byte {
	var b strings.Builder
	for _, field := range []string{l.Job, l.Attempt, l.File, strconv.FormatBool(l.Out), l.CacheKey,
		strconv.FormatInt(l.Expires.Unix(), 10), strconv.FormatBool(l.Stamped), l.StampName.Release, l.StampName.Path} {
		b.WriteString(strconv.Itoa(len(field)))
		b.WriteByte(':')
		b.WriteString(field)
	}
	return []byte(b.String())
}

// decode reads what encode wrote.
func decode(body []byte) (Link, bool) {
	rest := string(body)
	read := make([]string, 0, fields)
	for rest != "" {
		size, after, ok := strings.Cut(rest, ":")
		n, err := strconv.Atoi(size)
		if !ok || err != nil || n < 0 || n > len(after) {
			return Link{}, false
		}
		read, rest = append(read, after[:n]), after[n:]
	}
	if len(read) != fields {
		return Link{}, false
	}
	out, errOut := strconv.ParseBool(read[3])
	expires, errExpires := strconv.ParseInt(read[5], 10, 64)
	stamped, errStamped := strconv.ParseBool(read[6])
	if errOut != nil || errExpires != nil || errStamped != nil {
		return Link{}, false
	}
	return Link{Job: read[0], Attempt: read[1], File: read[2], Out: out, CacheKey: read[4],
		Expires: time.Unix(expires, 0).UTC(), Stamped: stamped, StampName: recipe.StampName{Release: read[7], Path: read[8]}}, true
}

func (s Signer) sign(body []byte) []byte {
	mac := hmac.New(sha256.New, s.key)
	mac.Write(body)
	return mac.Sum(nil)
}

// Check returns the link of token at now: ErrRefused for a token this signer
// did not make or that was changed, ErrExpired for one past its time.
func (s Signer) Check(token string, now time.Time) (Link, error) {
	enc := base64.RawURLEncoding
	b64Body, b64Sig, ok := strings.Cut(token, ".")
	if !ok {
		return Link{}, fmt.Errorf("%w: it is not a link", ErrRefused)
	}
	body, err := enc.DecodeString(b64Body)
	if err != nil {
		return Link{}, fmt.Errorf("%w: it is not a link", ErrRefused)
	}
	sig, err := enc.DecodeString(b64Sig)
	if err != nil || !hmac.Equal(sig, s.sign(body)) {
		return Link{}, fmt.Errorf("%w: this worker did not make it, or it was changed", ErrRefused)
	}
	l, ok := decode(body)
	if !ok {
		return Link{}, fmt.Errorf("%w: it is not a link", ErrRefused)
	}
	if !now.Before(l.Expires) {
		return Link{}, fmt.Errorf("%w: it worked until %s", ErrExpired, l.Expires.Format(time.RFC3339))
	}
	return l, nil
}
