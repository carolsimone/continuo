package release

import "fmt"

// Image is the image a project's nodes run in: its tag and its digest
// (sha256:<64 hex>). A Job runs the image by digest when it has one and by tag
// otherwise, so the two always travel together. A release or a fix's release
// check of a project that runs its image always names the digest
// (RequireDigest); a production pointer recorded before digests were required
// may still hold a tag alone.
type Image struct {
	Tag    string
	Digest string
}

// RequireDigest refuses the image of project when the project's kind runs its
// image in Jobs and the image names no digest, so a Job never runs a project's
// image by a tag that can be moved to other content. The error names the
// project; the caller adds what the submitter must send.
func (i Image) RequireDigest(project string, kind ManifestKind) error {
	if kind.RunsImage() && i.Digest == "" {
		return fmt.Errorf("project %q names its image without a digest", project)
	}
	return nil
}

// ImageTags returns the tag of each project's image.
func ImageTags(images map[string]Image) map[string]string {
	tags := make(map[string]string, len(images))
	for project, image := range images {
		tags[project] = image.Tag
	}
	return tags
}

// ImageDigests returns the digest of each project whose image has one; a
// project without a digest is absent.
func ImageDigests(images map[string]Image) map[string]string {
	digests := map[string]string{}
	for project, image := range images {
		if image.Digest != "" {
			digests[project] = image.Digest
		}
	}
	return digests
}
