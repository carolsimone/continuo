package config

import (
	"encoding/base64"
	"strings"
)

// ObjectEncryptionKeyBytes is the length of the install key every tenant's
// sealed files are keyed from (pkg/objectstore/sealed).
const ObjectEncryptionKeyBytes = 32

// objectEncryptionKeyVar is the credential that holds the install key.
const objectEncryptionKeyVar = "OBJECT_ENCRYPTION_KEY"

// LoadObjectEncryptionKey reads the install key every tenant's sealed files
// are keyed from, as a credential: OBJECT_ENCRYPTION_KEY or the file
// OBJECT_ENCRYPTION_KEY_FILE names, standard base64 of 32 bytes. Without it,
// or with a value that is no such key, it records a problem on v, which never
// quotes the value, so the component refuses to start; it then returns nil.
func LoadObjectEncryptionKey(v *Validator) []byte {
	secret := v.RequireSecret(objectEncryptionKeyVar)
	if !secret.IsSet() {
		return nil
	}
	encoded, err := secret.Value()
	if err != nil {
		v.Add(objectEncryptionKeyVar + " (its file cannot be read)")
		return nil
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(key) != ObjectEncryptionKeyBytes {
		v.Add(objectEncryptionKeyVar + " (not standard base64 of 32 bytes)")
		return nil
	}
	return key
}
