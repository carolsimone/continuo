package model

import (
	"fmt"
	"regexp"
)

// imageDigestPattern is the one digest form continuo accepts for an image:
// the sha256 algorithm and 64 lowercase hex digits, as a registry reports it.
var imageDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ValidateImageDigest reports whether digest is an image digest a release may
// name: "sha256:" followed by 64 lowercase hex digits, or empty, which names
// none. A project's release may name its image's digest beside its tag, and a
// Job then pulls the image by that digest (image@sha256:…), which no moved
// tag can change; without one it pulls the image by tag.
func ValidateImageDigest(digest string) error {
	if digest != "" && !imageDigestPattern.MatchString(digest) {
		return fmt.Errorf("image_digest %q is not an image digest: sha256: followed by 64 lowercase hex digits", digest)
	}
	return nil
}
