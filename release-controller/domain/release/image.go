package release

// Image is the image a project's nodes run in: its tag and, when the project's
// release named one, its digest (sha256:<64 hex>). A Job runs the image by
// digest when it has one and by tag otherwise, so the two always travel
// together.
type Image struct {
	Tag    string
	Digest string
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
