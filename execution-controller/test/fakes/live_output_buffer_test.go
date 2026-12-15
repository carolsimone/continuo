package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake live output buffer holds the behaviour every
// ports.LiveOutputBuffer shares, as the Redis adapter does
// (TestLiveOutputBuffer_HoldsTheLiveOutputBufferContract).
func TestFakeLiveOutputBuffer_HoldsTheLiveOutputBufferContract(t *testing.T) {
	portstest.RunLiveOutputBufferContract(t, func(_ *testing.T, maxBytes int) ports.LiveOutputBuffer {
		return fakes.NewFakeLiveOutputBuffer(maxBytes)
	})
}
