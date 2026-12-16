package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

func TestFakeWorkerCheckRequests_KeepsTheContract(t *testing.T) {
	portstest.RunWorkerCheckRequestsContract(t, func(*testing.T) portstest.CheckRequests { return fakes.NewFakeWorkerCheckRequests() })
}
