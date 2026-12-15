package grpccarrier_test

import (
	"testing"
	"time"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/require"
)

// BenchmarkAnIntentReachesTheWorker times one intent from execution-controller
// to the worker on a real gRPC connection over mutual TLS (the fake
// execution-controller of carrier_test.go): from the moment the fake sends a
// Stop on the control stream to the moment the worker's stream hands it over.
// One operation is one intent. idle times it on a connection that carries
// nothing else; during_output_flood while 50 containers send their output as
// fast as they can on the same connection, which the fake reads slowly (the
// loud tasks of the worker benchmark, W3).
//
// Run it with:
//
//	cd worker && go test ./adapters/grpccarrier/ -run '^$' -bench AnIntentReachesTheWorker -count 10 -benchmem
func BenchmarkAnIntentReachesTheWorker(b *testing.B) {
	b.Run("idle", func(b *testing.B) {
		benchIntents(b, func(*testing.B, *fakeEC, ports.Stream) {})
	})
	b.Run("during_output_flood", func(b *testing.B) {
		benchIntents(b, func(b *testing.B, f *fakeEC, stream ports.Stream) {
			f.outputs.mu.Lock()
			f.outputs.readEvery = 10 * time.Millisecond
			f.outputs.mu.Unlock()
			flood(b, stream, 50)
			time.Sleep(500 * time.Millisecond) // the windows are full
		})
	})
}

// benchIntents opens a welcomed stream to a fake execution-controller, lets
// load put its work on the connection, then times b.N intents, one at a time.
func benchIntents(b *testing.B, load func(*testing.B, *fakeEC, ports.Stream)) {
	f := startFakeEC(b)
	f.push = make(chan *workerv1.ToWorker, 1)
	stream, _ := openStream(b, f)
	require.NoError(b, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv() // Welcome
	require.NoError(b, err)
	_, err = stream.Recv() // the fake's heartbeat
	require.NoError(b, err)
	load(b, f, stream)

	b.ResetTimer()
	for i := range b.N {
		f.push <- &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{
			Number: uint64(i) + 1, Epoch: 1, Kind: &workerv1.Intent_Stop{Stop: &workerv1.Stop{Attempt: "a-1"}}}}}
		in, err := stream.Recv()
		if err != nil || in.Intent == nil {
			b.Fatalf("intent %d: %v %+v", i, err, in)
		}
	}
}
