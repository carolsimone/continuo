package diskspool_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/diskspool"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/spooltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheSpoolKeepsTheContract(t *testing.T) {
	spooltest.RunContract(t, func(t *testing.T) ports.LogSpool {
		s, err := diskspool.New(t.TempDir())
		require.NoError(t, err)
		return s
	})
}

// A key that would leave the spool's folder is refused.
func TestAKeyOutsideTheFolderIsRefused(t *testing.T) {
	s, err := diskspool.New(t.TempDir())
	require.NoError(t, err)
	for _, key := range []string{"", "../secret", "/etc/passwd", "a/../../b", "a//b", "job-1/a-1/dbt-job.log.partial"} {
		_, err := s.Create(key)
		assert.Error(t, err, "%q", key)
	}
}
