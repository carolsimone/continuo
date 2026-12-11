// Package stamp makes and checks the worker's stamps. A stamp is an
// HMAC-SHA256 code, with a key only the worker holds, over a file's bytes,
// the worker's tenant (the one its certificate names) and the file's stamp
// name (recipe.StampName: the release it belongs to and its path among that
// release's files). The worker stamps every file a Job of its cluster
// produces as it stages it out, and checks the stamp of a file before a
// container with a secret reads it, so a file changed on continuo's side, one
// of another release or path, or one stamped with another key does not
// match. continuo's side keeps each stamp beside its file but cannot make one.
package stamp

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// KeyBytes is the size of a stamp key.
const KeyBytes = 32

// domain opens every code, so a stamp is never the code of other text the
// key signs.
const domain = "continuo-stamp-v1"

// NewKey returns a new random stamp key.
func NewKey() ([]byte, error) {
	key := make([]byte, KeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("make the stamp key: %w", err)
	}
	return key, nil
}

// Made is a stamp the worker made of an output: of the whole file, Member
// empty, or of the member Member of an output that is an archive.
type Made struct {
	Member string
	Stamp  string
}

// Stamper makes and checks stamps with one key, for one tenant.
type Stamper struct {
	key    []byte
	tenant string
}

// NewStamper returns the Stamper of key, which must be KeyBytes long, for the
// tenant, which must be named.
func NewStamper(key []byte, tenant string) (Stamper, error) {
	switch {
	case len(key) != KeyBytes:
		return Stamper{}, fmt.Errorf("a stamp key is %d bytes, not %d", KeyBytes, len(key))
	case tenant == "":
		return Stamper{}, errors.New("a stamper needs the worker's tenant")
	}
	return Stamper{key: append([]byte(nil), key...), tenant: tenant}, nil
}

// Make returns the stamp of the bytes body holds, under name: HMAC-SHA256 in
// lowercase hex. An error is body's.
func (s Stamper) Make(name recipe.StampName, body io.Reader) (string, error) {
	mac := hmac.New(sha256.New, s.key)
	for _, part := range []string{domain, s.tenant, name.Release, name.Path} {
		// Each part is written as its length, ':' and its bytes, so no part's
		// content can be read as another's.
		_, _ = io.WriteString(mac, strconv.Itoa(len(part))+":"+part)
	}
	if _, err := io.Copy(mac, body); err != nil {
		return "", fmt.Errorf("read the file to stamp: %w", err)
	}
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// Matches reports whether stamp is the stamp of the bytes body holds under
// name. An error is body's.
func (s Stamper) Matches(name recipe.StampName, stamp string, body io.Reader) (bool, error) {
	made, err := s.Make(name, body)
	if err != nil {
		return false, err
	}
	return hmac.Equal([]byte(made), []byte(stamp)), nil
}

// Equal reports whether s and other make the same stamps.
func (s Stamper) Equal(other Stamper) bool {
	return s.tenant == other.tenant && hmac.Equal(s.key, other.key)
}

// Keyring holds the worker's current Stamper. The connector sets it whenever
// it loads the worker's identity, so a registration, which makes a new key,
// replaces it, and clears it when it cannot make a Stamper of that identity;
// the files service reads it for every file it stamps or checks. It is safe
// for concurrent use.
type Keyring struct {
	mu      sync.Mutex
	stamper Stamper
	set     bool
}

// Set makes s the current Stamper.
func (k *Keyring) Set(s Stamper) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.stamper, k.set = s, true
}

// Clear forgets the current Stamper.
func (k *Keyring) Clear() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.stamper, k.set = Stamper{}, false
}

// Stamper returns the current Stamper, and false while none is set.
func (k *Keyring) Stamper() (Stamper, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.stamper, k.set
}
