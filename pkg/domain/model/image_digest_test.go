package model_test

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

func TestValidateImageDigest_AcceptsASha256DigestOf64LowercaseHexDigits(t *testing.T) {
	digest := "sha256:" + strings.Repeat("0123456789abcdef", 4)
	if err := model.ValidateImageDigest(digest); err != nil {
		t.Fatalf("ValidateImageDigest(%q) = %v, want nil", digest, err)
	}
}

// An empty digest names none, which a release may do.
func TestValidateImageDigest_AcceptsNoDigest(t *testing.T) {
	if err := model.ValidateImageDigest(""); err != nil {
		t.Fatalf("ValidateImageDigest(\"\") = %v, want nil", err)
	}
}

func TestValidateImageDigest_RefusesEveryOtherValue(t *testing.T) {
	hex := strings.Repeat("0123456789abcdef", 4)
	for _, digest := range []string{
		hex,                              // no algorithm
		"sha256:" + hex[:63],             // one digit short
		"sha256:" + hex + "0",            // one digit too many
		"sha256:" + strings.ToUpper(hex), // capitals
		"sha512:" + hex + hex,            // another algorithm
		"sha256:" + hex[:62] + "zz",      // not hex
		"image@sha256:" + hex,            // a whole reference
		" sha256:" + hex,                 // whitespace
	} {
		err := model.ValidateImageDigest(digest)
		if err == nil {
			t.Errorf("ValidateImageDigest(%q) = nil, want an error", digest)
			continue
		}
		if !strings.Contains(err.Error(), "sha256:") {
			t.Errorf("ValidateImageDigest(%q) = %q, want a message naming the sha256: form", digest, err)
		}
	}
}
