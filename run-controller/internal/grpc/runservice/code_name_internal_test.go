package runservice

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
)

// Every status code's name is the canonical one, which a client reads back
// as the same code.
func TestCodeName_IsTheCanonicalNameOfEveryCode(t *testing.T) {
	for c := codes.OK; c <= codes.Unauthenticated; c++ {
		var back codes.Code
		assert.NoError(t, back.UnmarshalJSON([]byte(`"`+codeName(c)+`"`)), c.String())
		assert.Equal(t, c, back, c.String())
	}
	assert.Equal(t, "NOT_FOUND", codeName(codes.NotFound))
	assert.Equal(t, "FAILED_PRECONDITION", codeName(codes.FailedPrecondition))
}
