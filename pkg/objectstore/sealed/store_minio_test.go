//go:build integration

package sealed_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// The sealed store over the real client and a real MinIO, the stack's.
func TestTheSealedStoreOverMinIO(t *testing.T) {
	runStoreContract(t, func(t *testing.T) sealed.Inner { return objectstoretest.MinIO(t) })
}
