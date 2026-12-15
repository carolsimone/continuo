package policytest_test

import (
	"errors"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/require"
)

// fakeSource drives the fake as the contract drives a ConfigMap.
type fakeSource struct{ *policytest.Fake }

func (f fakeSource) Write(t testing.TB, roles map[string][]policy.Entry) {
	file, err := policy.New(roles)
	require.NoError(t, err)
	f.Hold(file)
}

func (f fakeSource) WriteUnreadable(testing.TB) {
	f.Unreadable(errors.New("yaml: line 1: did not find expected node content"))
}

func (f fakeSource) Delete(testing.TB) { f.Missing() }

func TestTheFakeKeepsTheContract(t *testing.T) {
	policytest.RunContract(t, func(*testing.T) policytest.Source {
		return fakeSource{policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")}
	})
}
