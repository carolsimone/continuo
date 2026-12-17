package sealed_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/objectstore/objectstoretest"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
)

// The sealed store over the in-memory store every adapter test uses.
func TestTheSealedStoreOverMemory(t *testing.T) {
	runStoreContract(t, func(*testing.T) sealed.Inner { return objectstoretest.NewMemory("continuo") })
}
