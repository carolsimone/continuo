// execution-controller/adapters/redis/compile_requested_parser_test.go
package redis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compileRequestedPayload builds a valid compile.requested:v1 payload body.
func compileRequestedPayload() map[string]any {
	return map[string]any{
		"release_id": "rel-compile-789",
		"project":    "finance",
		"image_tag":  "sha-compile-abc",
		"bucket":     "my-artifacts-bucket",
	}
}

// compileRequestedMsg builds a compile.requested:v1 entry whose "payload"
// field holds the marshaled JSON body beside its envelope.
func compileRequestedMsg(t *testing.T, payload map[string]any, outboxEntryID string) goredis.XMessage {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	return legRequestMsg(t, "5-0", legTenant, body, outboxEntryID)
}

func TestParseCompileRequested_HappyPath(t *testing.T) {
	outboxEntryID := uuid.New()
	msg := compileRequestedMsg(t, compileRequestedPayload(), outboxEntryID.String())

	evt, err := ParseCompileRequested(msg)
	require.NoError(t, err)

	assert.Equal(t, outboxEntryID, evt.OutboxEntryID)
	assert.Equal(t, "rel-compile-789", evt.ReleaseID)
	assert.Equal(t, "finance", evt.Project)
	assert.Equal(t, "sha-compile-abc", evt.ImageTag)
	assert.Equal(t, "my-artifacts-bucket", evt.Bucket)
}

// A release whose project's image has a digest names it beside the tag; a
// request without one names none.
func TestParseCompileRequested_ReadsTheImageDigest(t *testing.T) {
	p := compileRequestedPayload()
	p["image_digest"] = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	evt, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "sha256:6553655365536553655365536553655365536553655365536553655365536553", evt.ImageDigest)

	evt, err = ParseCompileRequested(compileRequestedMsg(t, compileRequestedPayload(), ""))
	require.NoError(t, err)
	assert.Empty(t, evt.ImageDigest)
}

// A digest that is not one can never name an image: the request is refused.
func TestParseCompileRequested_AMalformedImageDigestIsError(t *testing.T) {
	p := compileRequestedPayload()
	p["image_digest"] = "sha256:abc"
	_, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sha256:abc")
}

func TestParseCompileRequested_OutboxEntryIDAbsentIsNilUUID(t *testing.T) {
	msg := compileRequestedMsg(t, compileRequestedPayload(), "")
	evt, err := ParseCompileRequested(msg)
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, evt.OutboxEntryID)
}

func TestParseCompileRequested_OutboxEntryIDInvalidIsError(t *testing.T) {
	msg := compileRequestedMsg(t, compileRequestedPayload(), "not-a-uuid")
	_, err := ParseCompileRequested(msg)
	require.Error(t, err)
}

func TestParseCompileRequested_MissingPayloadIsError(t *testing.T) {
	_, err := ParseCompileRequested(goredis.XMessage{ID: "5-0", Values: map[string]interface{}{}})
	require.Error(t, err)
}

func TestParseCompileRequested_MalformedPayloadIsError(t *testing.T) {
	_, err := ParseCompileRequested(goredis.XMessage{ID: "5-0", Values: map[string]interface{}{
		"payload": "{not json",
	}})
	require.Error(t, err)
}

func TestParseCompileRequested_MissingReleaseID(t *testing.T) {
	p := compileRequestedPayload()
	delete(p, "release_id")
	_, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseCompileRequested_MissingProject(t *testing.T) {
	p := compileRequestedPayload()
	delete(p, "project")
	_, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseCompileRequested_MissingImageTag(t *testing.T) {
	p := compileRequestedPayload()
	delete(p, "image_tag")
	_, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseCompileRequested_MissingBucket(t *testing.T) {
	p := compileRequestedPayload()
	delete(p, "bucket")
	_, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.Error(t, err)
}

func TestParseCompileRequested_CandidateSchemaPresent(t *testing.T) {
	p := compileRequestedPayload()
	p["candidate_schema"] = "_candidate_x"
	evt, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "_candidate_x", evt.CandidateSchema)
}

func TestParseCompileRequested_CandidateSchemaAbsentIsEmpty(t *testing.T) {
	p := compileRequestedPayload()
	evt, err := ParseCompileRequested(compileRequestedMsg(t, p, ""))
	require.NoError(t, err)
	assert.Equal(t, "", evt.CandidateSchema)
}

func TestParseCompileRequested_SourceOverlayURI(t *testing.T) {
	msg := legRequestMsg(t, "1-0", legTenant,
		[]byte(`{"release_id":"r","project":"svc","image_tag":"t","bucket":"b","candidate_schema":"c","source_overlay_uri":"s3://b/svc/r/source-overlay.tar.gz"}`), "")
	evt, err := ParseCompileRequested(msg)
	require.NoError(t, err)
	assert.Equal(t, "s3://b/svc/r/source-overlay.tar.gz", evt.SourceOverlayURI)
}
