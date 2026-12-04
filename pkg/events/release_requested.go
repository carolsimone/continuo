package events

import (
	"encoding/json"
	"fmt"
)

// ManifestKey names one project's artifact in a release.requested:v1 payload.
// Kind is "dbt", "python" or "ontology" and is always written; a reader
// treats an absent kind as "dbt".
type ManifestKey struct {
	Project string `json:"project"`
	S3URI   string `json:"s3_uri"`
	Kind    string `json:"kind"`
}

// ReleaseRequested is the payload of a release.requested:v1 entry: the release
// topology-controller resolves, the artifact to fetch for each project, and
// the image each project's nodes run in: its tag in ImageTags and, for a
// project whose image has one, its digest (sha256:<64 hex>) in ImageDigests.
// topology-controller joins both onto every node of the candidate topology it
// writes, and a Job runs a node's image by its digest when it has one.
//
// The stream carries this JSON as its single "payload" field, with no envelope
// fields beside it.
type ReleaseRequested struct {
	ReleaseID    string            `json:"release_id"`
	ManifestKeys []ManifestKey     `json:"manifest_keys"`
	ImageTags    map[string]string `json:"image_tags"`
	ImageDigests map[string]string `json:"image_digests"`
}

// ReleaseRequestedPayload renders p as the payload of one release.requested:v1
// entry. manifest_keys is always a list, and image_tags and image_digests
// always objects, so a reader never meets a null.
func ReleaseRequestedPayload(p ReleaseRequested) ([]byte, error) {
	if p.ManifestKeys == nil {
		p.ManifestKeys = []ManifestKey{}
	}
	if p.ImageTags == nil {
		p.ImageTags = map[string]string{}
	}
	if p.ImageDigests == nil {
		p.ImageDigests = map[string]string{}
	}
	b, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal release.requested payload: %w", err)
	}
	return b, nil
}
