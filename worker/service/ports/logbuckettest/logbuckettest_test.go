package logbuckettest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	logbuckettest.RunContract(t, func(*testing.T) ports.LogBucket { return logbuckettest.NewFake() })
}
