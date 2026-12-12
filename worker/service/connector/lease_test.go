package connector_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func waitClosed(t *testing.T, s *fakeStream, why string) {
	t.Helper()
	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal(why)
	}
}

// An intent whose epoch is older than the Welcome of its connection is not
// acted on: the worker logs it and closes the connection.
func TestAnIntentWithAnOlderEpochClosesItsConnection(t *testing.T) {
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(logs, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 5})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- protocol.Incoming{Intent: &protocol.Intent{Number: 1, Epoch: 4}}

	waitClosed(t, s, "the worker kept a connection that carried an older epoch")
	out := logs.String()
	assert.Contains(t, out, "older epoch")
	assert.Contains(t, out, "number=1")
}

// The highest epoch outlives the connection: a later Welcome older than an
// epoch seen before is refused, and the connection closes.
func TestAWelcomeOlderThanAnEpochSeenBeforeClosesItsConnection(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithObserver(obs))
	first := newFakeStream(protocol.Welcome{Epoch: 5})
	h.carrier.streams <- first
	run(t, h)
	recvHello(t, first)
	first.incoming <- protocol.Incoming{Intent: &protocol.Intent{Number: 1, Epoch: 7}}
	require.Eventually(t, func() bool { return obs.snapshot().intents == 1 }, 5*time.Second, 5*time.Millisecond,
		"the worker takes the intent at epoch 7 before its first connection closes")
	second := newFakeStream(protocol.Welcome{Epoch: 6})
	h.carrier.streams <- second
	first.Close()

	recvHello(t, second)

	waitClosed(t, second, "the worker kept a connection whose Welcome is older than an epoch it saw")
	select {
	case m := <-second.sent:
		t.Fatalf("the worker sent %+v on a connection it refused", m)
	default:
	}
}

// An intent at the epoch of its connection's Welcome keeps the connection.
func TestAnIntentAtTheCurrentEpochKeepsItsConnection(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 5})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- protocol.Incoming{Intent: &protocol.Intent{Number: 1, Epoch: 5}}

	recvHeartbeat(t, s)
	recvHeartbeat(t, s)
	select {
	case <-s.closed:
		t.Fatal("the worker closed a connection whose intent carried the current epoch")
	default:
	}
}

// Before Welcome the worker knows no epoch for the connection, so an intent
// that arrives first is not acted on: the worker logs it and closes the
// connection, and sends no heartbeat on it.
func TestAnIntentBeforeWelcomeClosesItsConnection(t *testing.T) {
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(logs, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 5})
	s.beforeWelcome = []protocol.Incoming{{Intent: &protocol.Intent{Number: 3, Epoch: 9}}}
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	waitClosed(t, s, "the worker kept a connection whose intent arrived before Welcome")
	assert.Contains(t, logs.String(), "before Welcome")
	select {
	case m := <-s.sent:
		t.Fatalf("the worker sent %+v after an intent that came before Welcome", m)
	default:
	}
	assert.Equal(t, time.Duration(500*time.Millisecond), <-h.delays, "a refused connection is a failed one")
}

// Leave closes the connection, and the worker connects again after the delay
// Leave names instead of its own wait; a delay above the longest reconnect
// wait is cut to it.
func TestLeaveReconnectsAfterTheDelayItNames(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	first := newFakeStream(protocol.Welcome{Epoch: 1})
	second := newFakeStream(protocol.Welcome{Epoch: 2})
	h.carrier.streams <- first
	h.carrier.streams <- second
	run(t, h)
	recvHello(t, first)

	first.incoming <- protocol.Incoming{Leave: &protocol.Leave{ReconnectAfter: 3 * time.Second, Reason: "connection_max_age"}}

	waitClosed(t, first, "the worker kept the connection after Leave")
	assert.Equal(t, 3*time.Second, <-h.delays)
	recvHello(t, second)
	second.incoming <- protocol.Incoming{Leave: &protocol.Leave{ReconnectAfter: time.Hour, Reason: "shutdown"}}
	assert.Equal(t, 60*time.Second, <-h.delays)
}

// The worker always closes its old connection before it opens a new one, so
// a message on an old connection after a newer one took the worker's lease
// can only come from a second process holding its key.
func TestTheOldConnectionClosesBeforeANewOneOpens(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	var mu sync.Mutex
	var events []string
	record := func(e string) { mu.Lock(); events = append(events, e); mu.Unlock() }
	h.carrier.onOpen = func() { record("open") }
	first := newFakeStream(protocol.Welcome{Epoch: 1})
	first.onClose = func() { record("close first") }
	second := newFakeStream(protocol.Welcome{Epoch: 2})
	h.carrier.streams <- first
	h.carrier.streams <- second
	run(t, h)
	recvHello(t, first)

	first.incoming <- protocol.Incoming{Leave: &protocol.Leave{ReconnectAfter: time.Second, Reason: "shutdown"}}
	recvHello(t, second)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"open", "close first", "open"}, events)
}

// selfSigned makes a key and a certificate for it, naming worker and the
// tenant acme, valid from notBefore to notAfter.
func selfSigned(t *testing.T, worker string, notBefore, notAfter time.Time) identity.Identity {
	t.Helper()
	return selfSignedFor(t, worker, []string{"acme"}, notBefore, notAfter)
}

// selfSignedFor makes a key and a certificate for it, naming worker and the
// organizations, valid from notBefore to notAfter: the certificate names a
// tenant only when it names one organization.
func selfSignedFor(t *testing.T, worker string, organizations []string, notBefore, notAfter time.Time) identity.Identity {
	t.Helper()
	keyPEM, err := identity.NewKey()
	require.NoError(t, err)
	block, _ := pem.Decode(keyPEM)
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	require.NoError(t, err)
	key := parsed.(*ecdsa.PrivateKey)
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, NotBefore: notBefore, NotAfter: notAfter.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: pkix.Name{CommonName: worker, Organization: organizations}, NotBefore: notBefore, NotAfter: notAfter}, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	return identity.Identity{Key: keyPEM, Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// A worker whose certificate is near its expiry renews it on the connection:
// it sends a certificate request signed by the key it keeps, and saves the
// certificate it gets beside that key, without registering again.
func TestTheCertificateIsRenewedOnTheConnection(t *testing.T) {
	now := time.Now()
	id := selfSigned(t, "worker", now.Add(-20*time.Hour), now.Add(4*time.Hour))
	store := &memoryStore{id: id}
	h := newHarnessLogging(t, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	atHello, _ := store.Load(context.Background())
	keyAtHello := atHello.StampKey

	var renew *protocol.Renew
	deadline := time.After(5 * time.Second)
	for renew == nil {
		select {
		case m := <-s.sent:
			renew = m.Renew
		case <-deadline:
			t.Fatal("the worker never asked to renew its certificate")
		}
	}
	block, _ := pem.Decode(renew.CertificateRequest)
	require.NotNil(t, block)
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	require.NoError(t, err)
	require.NoError(t, csr.CheckSignature())
	assert.Equal(t, "worker", csr.Subject.CommonName)

	s.incoming <- protocol.Incoming{Certificate: &protocol.Certificate{Issued: &protocol.Registered{Certificate: []byte("renewed")}}}

	require.Eventually(t, func() bool {
		got, _ := store.Load(context.Background())
		return string(got.Certificate) == "renewed"
	}, 5*time.Second, 10*time.Millisecond)
	got, _ := store.Load(context.Background())
	assert.Equal(t, id.Key, got.Key, "renewal keeps the worker's key")
	assert.Len(t, got.StampKey, stamp.KeyBytes)
	assert.Equal(t, keyAtHello, got.StampKey, "renewal keeps the worker's stamp key")
	assert.Zero(t, h.carrier.registerCount())
}

// A refused renewal is logged and not asked again on the same connection.
func TestARefusedRenewalIsNotAskedAgainOnItsConnection(t *testing.T) {
	now := time.Now()
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{id: selfSigned(t, "worker", now.Add(-20*time.Hour), now.Add(4*time.Hour))}, nil,
		slog.New(slog.NewTextHandler(logs, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	renews := func() int {
		n := 0
		for {
			select {
			case m := <-s.sent:
				if m.Renew != nil {
					n++
				}
			default:
				return n
			}
		}
	}
	require.Eventually(t, func() bool { return renews() == 1 }, 5*time.Second, 10*time.Millisecond)

	s.incoming <- protocol.Incoming{Certificate: &protocol.Certificate{Refusal: &protocol.Refusal{Reason: "worker_removed", Message: "removed"}}}

	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "worker_removed") }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, renews(), "a refused renewal is not asked again on the connection")
}

// An open-source worker whose certificate expired while it was down
// registers again with the standing token by itself, keeping its key.
func TestAnExpiredWorkerRegistersAgainByItself(t *testing.T) {
	now := time.Now()
	id := selfSigned(t, "worker", now.Add(-48*time.Hour), now.Add(-24*time.Hour))
	store := &memoryStore{id: id}
	h := newHarnessLogging(t, store, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	recvHello(t, s)

	assert.Equal(t, 1, h.carrier.registerCount())
	got, _ := store.Load(context.Background())
	assert.Equal(t, id.Key, got.Key)
	assert.Equal(t, []byte("cert-1"), got.Certificate)
}

// A renewal that gets no answer within the silence limit is asked again on
// the same connection: execution-controller answers nothing when it fails on
// its own side.
func TestARenewalWithNoAnswerIsAskedAgain(t *testing.T) {
	now := time.Now()
	h := newHarnessLogging(t, &memoryStore{id: selfSigned(t, "worker", now.Add(-20*time.Hour), now.Add(4*time.Hour))}, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	stop := make(chan struct{})
	defer close(stop)
	go func() { // execution-controller's heartbeats keep the connection open
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				select {
				case s.incoming <- protocol.Incoming{Heartbeat: &protocol.Heartbeat{SentAt: time.Now()}}:
				case <-stop:
					return
				}
			}
		}
	}()

	renews := 0
	deadline := time.After(5 * time.Second)
	for renews < 2 {
		select {
		case m := <-s.sent:
			if m.Renew != nil {
				renews++
			}
		case <-deadline:
			t.Fatalf("the worker asked %d times, want a second ask after the silence limit", renews)
		}
	}
}
