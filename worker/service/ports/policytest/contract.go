package policytest

import (
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Source is a ports.Policy with the ways a test changes the ConfigMap it
// reads, as the customer would.
type Source interface {
	ports.Policy
	// Write makes the ConfigMap hold a file of the roles, creating it when
	// it is missing.
	Write(t testing.TB, roles map[string][]policy.Entry)
	// WriteUnreadable makes the ConfigMap hold a file that cannot be read.
	WriteUnreadable(t testing.TB)
	// Delete removes the ConfigMap.
	Delete(t testing.TB)
}

// changeWait is how long a change of the ConfigMap may take to reach
// Current: within seconds, so a change applies with no restart.
const changeWait = 10 * time.Second

// image is an image of the repository the files of the contract name.
const image = "registry.acme.com/sales@sha256:4be1000000000000000000000000000000000000000000000000000000000000"

// RunContract holds the source newSource builds, whose ConfigMap is
// missing, to the behaviour every ports.Policy shares: a missing ConfigMap
// is a *PolicyError with no Err, a written file is read within seconds and
// signalled on Changed, and so is a change to it, a deletion and a file that
// cannot be read, a *PolicyError whose Err says why.
func RunContract(t *testing.T, newSource func(t *testing.T) Source) {
	t.Run("a missing ConfigMap is missing", func(t *testing.T) {
		s := newSource(t)
		_, err := s.Current()
		var missing *ports.PolicyError
		require.ErrorAs(t, err, &missing)
		assert.NoError(t, missing.Err)
		assert.Contains(t, err.Error(), "is missing")
	})

	t.Run("a written file, a change, a deletion and an unreadable file arrive within seconds", func(t *testing.T) {
		s := newSource(t)
		drain(s)
		run := []string{"dbt", "run"}
		s.Write(t, map[string][]policy.Entry{"warehouse": {{Image: "registry.acme.com/sales", Commands: [][]string{run}}}})
		allows(t, s, run, policy.Allowed)
		changed(t, s)

		s.Write(t, map[string][]policy.Entry{"warehouse": {{Image: "registry.acme.com/sales", Commands: [][]string{{"dbt", "seed"}}}}})
		allows(t, s, run, policy.CommandNotListed)
		changed(t, s)

		s.Delete(t)
		require.Eventually(t, func() bool {
			_, err := s.Current()
			var e *ports.PolicyError
			return errors.As(err, &e) && e.Err == nil
		}, changeWait, 20*time.Millisecond, "the deletion never arrived")
		changed(t, s)

		s.WriteUnreadable(t)
		require.Eventually(t, func() bool {
			_, err := s.Current()
			var e *ports.PolicyError
			return errors.As(err, &e) && e.Err != nil
		}, changeWait, 20*time.Millisecond, "the unreadable file never arrived")
		_, err := s.Current()
		assert.Contains(t, err.Error(), "cannot be read")
		changed(t, s)
	})
}

// allows waits until the source's file gives the command in image the
// verdict want for the warehouse role.
func allows(t *testing.T, s Source, command []string, want policy.Verdict) {
	t.Helper()
	require.Eventually(t, func() bool {
		f, err := s.Current()
		return err == nil && f.Allows(pkgmodel.SecretRoleWarehouse, image, command) == want
	}, changeWait, 20*time.Millisecond, "the file never gave %v the verdict %v", command, want)
}

// changed checks that Changed holds a value, and takes it.
func changed(t *testing.T, s Source) {
	t.Helper()
	select {
	case <-s.Changed():
	case <-time.After(changeWait):
		t.Fatal("Changed received nothing after the change")
	}
	drain(s)
}

// drain takes a value Changed holds, if any.
func drain(s Source) {
	select {
	case <-s.Changed():
	default:
	}
}
