package workergrpc

import (
	"context"
	"net"

	"golang.org/x/time/rate"
)

// limitedListener accepts new connections no faster than its limiter allows.
// A connection over the limit waits in the listen queue, so its TLS handshake
// starts only once its turn comes.
type limitedListener struct {
	net.Listener
	limiter *rate.Limiter
	ctx     context.Context
	cancel  context.CancelFunc
}

func newLimitedListener(l net.Listener, perSecond float64, burst int) *limitedListener {
	ctx, cancel := context.WithCancel(context.Background())
	return &limitedListener{Listener: l, limiter: rate.NewLimiter(rate.Limit(perSecond), burst), ctx: ctx, cancel: cancel}
}

// Accept waits for the limit, then accepts the next connection. Once the
// listener is closed it returns net.ErrClosed.
func (l *limitedListener) Accept() (net.Conn, error) {
	if err := l.limiter.Wait(l.ctx); err != nil {
		return nil, net.ErrClosed
	}
	return l.Listener.Accept()
}

// Close ends a wait for the limit and closes the listener.
func (l *limitedListener) Close() error {
	l.cancel()
	return l.Listener.Close()
}
