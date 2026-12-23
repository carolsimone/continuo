package workergrpc

import (
	"sync"
	"time"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// timedStream is a control stream that sets the times of execution-controller's
// heartbeats, Welcome's included, as each leaves: when it leaves, on the
// database's clock now tells, and the worker's last Hello or Heartbeat it
// answers, with the time it left the worker and the time it arrived here. The
// worker measures its clock's offset from them (worker.v1.Heartbeat), so a time
// is taken at the wire, never as a message is queued or handled. A worker whose
// messages carry no time gets only when each heartbeat leaves.
type timedStream struct {
	workerv1.WorkerConnection_AttemptsServer
	now func() time.Time

	// mu guards the message to answer: Recv sets it and Send reads it, each
	// on a goroutine of its own.
	mu           sync.Mutex
	workerSentAt *timestamppb.Timestamp
	// arrived is when that message came, on the local clock: the time passed
	// since is the same on every clock, whatever the database's says meanwhile.
	arrived time.Time
}

func (s *timedStream) Recv() (*workerv1.FromWorker, error) {
	m, err := s.WorkerConnection_AttemptsServer.Recv()
	if err != nil {
		return nil, err
	}
	arrived := time.Now()
	sentAt := m.GetHeartbeat().GetSentAt()
	if h := m.GetHello(); h != nil {
		sentAt = h.GetSentAt()
	}
	if sentAt != nil {
		s.mu.Lock()
		s.workerSentAt, s.arrived = sentAt, arrived
		s.mu.Unlock()
	}
	return m, nil
}

func (s *timedStream) Send(m *workerv1.ToWorker) error {
	hb := m.GetHeartbeat()
	if a := m.GetWelcome().GetAccepted(); a != nil {
		hb = a.GetHeartbeat()
	}
	if hb != nil {
		s.stamp(hb)
	}
	return s.WorkerConnection_AttemptsServer.Send(m)
}

func (s *timedStream) stamp(hb *workerv1.Heartbeat) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent := s.now()
	hb.SentAt = timestamppb.New(sent)
	if s.workerSentAt != nil {
		hb.WorkerSentAt, hb.ReceivedAt = s.workerSentAt, timestamppb.New(sent.Add(-time.Since(s.arrived)))
	}
}
