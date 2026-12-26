package otlpexport_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/worker/adapters/otlpexport"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/spanreceivertest"
)

func TestTheSenderKeepsTheContract(t *testing.T) {
	spanreceivertest.RunContract(t, func(t *testing.T) spanreceivertest.Receiver {
		to := newAddress(t, answers(200, ""))
		return scripted{Sender: newSender(t, to.URL, ""), t: t, address: to}
	})
}

// send sends one trace of three spans: the attempt, a query that failed and one that did not.
func send(t *testing.T, s *otlpexport.Sender) (int, error) {
	t.Helper()
	return s.Send(t.Context(), []telemetryexport.Trace{spanreceivertest.Trace(1, 3)})
}

// What OpenTelemetry over HTTP asks of a sender, read from the bytes that arrive.
func TestARequestIsOpenTelemetryOverHTTP(t *testing.T) {
	for _, base := range []string{"", "/", "/otlp"} {
		to := newAddress(t, answers(200, ""))
		_, err := send(t, newSender(t, to.URL+base, ""))
		require.NoError(t, err)

		require.Len(t, to.requests(), 1)
		got := to.requests()[0]
		assert.Equal(t, map[string]string{"": "/v1/traces", "/": "/v1/traces", "/otlp": "/otlp/v1/traces"}[base], got.URL.Path)
		assert.Equal(t, http.MethodPost, got.Method)
		assert.Equal(t, "application/x-protobuf", got.Header.Get("Content-Type"))
		assert.Empty(t, got.Header.Get("Content-Encoding"))

		var data tracepb.TracesData
		require.NoError(t, proto.Unmarshal(got.body, &data))
		resource := data.GetResourceSpans()[0].GetResource().GetAttributes()
		require.Len(t, resource, 1)
		assert.Equal(t, "service.name=continuo", resource[0].GetKey()+"="+resource[0].GetValue().GetStringValue())

		spans := spansOf(t, got.body)
		require.Len(t, spans, 3)
		attempt, failed, query := spans[0], spans[1], spans[2]
		assert.Empty(t, attempt.GetParentSpanId(), "the attempt is the root")
		assert.Equal(t, attempt.GetSpanId(), query.GetParentSpanId())
		assert.Equal(t, uint64(1_800_000_000_000_000_005), attempt.GetStartTimeUnixNano())
		assert.Equal(t, tracepb.Span_SPAN_KIND_INTERNAL, attempt.GetKind())
		assert.Equal(t, tracepb.Span_SPAN_KIND_CLIENT, query.GetKind())
		assert.Nil(t, query.GetStatus())
		assert.Equal(t, tracepb.Status_STATUS_CODE_ERROR, failed.GetStatus().GetCode())
		assert.Empty(t, failed.GetStatus().GetMessage(), "node telemetry never holds an error message")
	}
}

// OpenTelemetry's rule: these four are worth another try, and no other answer is.
func TestOnlyAnAnswerThatSaysSoIsWorthAnotherTry(t *testing.T) {
	for _, status := range []int{200, 202, 204, 301, 307, 400, 401, 403, 404, 408, 413, 429, 500, 501, 502, 503, 504, 505} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			to := newAddress(t, answers(status, "", "Location", "http://127.0.0.1:1/elsewhere"))
			_, err := send(t, newSender(t, to.URL, ""))
			switch status {
			case 200, 202, 204:
				require.NoError(t, err)
			case 429, 502, 503, 504:
				require.Error(t, err)
				require.NotErrorIs(t, err, ports.ErrSpansRefused)
				assert.ErrorContains(t, err, fmt.Sprint(status))
			default:
				require.ErrorIs(t, err, ports.ErrSpansRefused)
				assert.ErrorContains(t, err, fmt.Sprint(status))
			}
			assert.Len(t, to.requests(), 1)
		})
	}
}

func TestABusyAddressSaysWhenInSecondsOrAsATime(t *testing.T) {
	for given, want := range map[string]time.Duration{"120": 2 * time.Minute, "0": 0, "": 0, "soon": 0, "-3": 0, "99999999999999999999": 0,
		time.Now().Add(time.Hour).UTC().Format(http.TimeFormat): time.Hour, time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat): 0} {
		_, err := send(t, newSender(t, newAddress(t, answers(429, "", "Retry-After", given)).URL, ""))
		require.Error(t, err)
		var later *ports.SendLaterError
		if want == 0 {
			assert.NotErrorAs(t, err, &later, "Retry-After: %s", given)
			continue
		}
		require.ErrorAs(t, err, &later, "Retry-After: %s", given)
		assert.InDelta(t, want, later.After, float64(5*time.Second), "Retry-After: %s", given)
	}
}

// An answer 200 counts as taken whatever else it says, unless it says in protobuf that
// spans were refused, and then no more than there were.
func TestAnAnswerIsReadForTheSpansItRefused(t *testing.T) {
	for body, want := range map[string]int{"": 0, oneRefused: 1, "{}": 0, "\x0a\x00": 0, "\x0a\x02\x08\x02": 2, "\x0a\x03\x08\xe7\x07": 3,
		"\x0a\x0b\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01": 0, "\x1a\x01x\x0a\x02\x08\x01": 1, "\x0a\x7f": 0, "\x0a": 0, "\x08\x05": 0} {
		refused, err := send(t, newSender(t, newAddress(t, answers(200, body)).URL, ""))
		require.NoError(t, err, "%q", body)
		assert.Equal(t, want, refused, "%q", body)
	}
}

// folder is the folder Kubernetes mounts a Secret at: each key is a link to a file of
// the folder "..data", which is itself a link that a change of the Secret replaces.
func folder(t *testing.T, secret map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, dir, "..1", secret)
	require.NoError(t, os.Symlink("..1", filepath.Join(dir, "..data")))
	for key := range secret {
		require.NoError(t, os.Symlink(filepath.Join("..data", key), filepath.Join(dir, key)))
	}
	return dir
}

func write(t *testing.T, dir, version string, secret map[string]string) {
	t.Helper()
	require.NoError(t, os.Mkdir(filepath.Join(dir, version), 0o750))
	for key, value := range secret {
		require.NoError(t, os.WriteFile(filepath.Join(dir, version, key), []byte(value), 0o600))
	}
}

func TestEveryRequestHasTheHeadersTheSecretHoldsNow(t *testing.T) {
	to := newAddress(t, answers(200, ""))
	dir := folder(t, map[string]string{"DD-API-KEY": "first\n", "authorization": "Bearer a b"})
	s := newSender(t, to.URL, dir)
	_, err := send(t, s)
	require.NoError(t, err)

	write(t, dir, "..2", map[string]string{"DD-API-KEY": "second", "authorization": "Bearer c"})
	require.NoError(t, os.Symlink("..2", filepath.Join(dir, "..new")))
	require.NoError(t, os.Rename(filepath.Join(dir, "..new"), filepath.Join(dir, "..data")))
	_, err = send(t, s)
	require.NoError(t, err)

	var got []string
	for _, r := range to.requests() {
		got = append(got, r.Header.Get("DD-API-KEY")+"|"+r.Header.Get("Authorization"))
	}
	assert.Equal(t, []string{"first|Bearer a b", "second|Bearer c"}, got, "a new key is used with no restart")
}

// A header of the Secret goes to the address the tenant set and to no other.
func TestTheHeadersFollowNoRedirect(t *testing.T) {
	elsewhere := newAddress(t, answers(200, ""))
	to := newAddress(t, answers(307, "", "Location", elsewhere.URL))
	_, err := send(t, newSender(t, to.URL, folder(t, map[string]string{"Api-Key": "k"})))
	require.ErrorIs(t, err, ports.ErrSpansRefused)
	assert.Empty(t, elsewhere.requests())
}

// An address that repeats what it was sent, a key included, says it where an error of
// Go's quotes it: in an answer that is no HTTP, and in a redirect to nowhere.
func TestNoErrorHoldsWhatTheAddressAnswered(t *testing.T) {
	key := folder(t, map[string]string{"Api-Key": "s3cret"})

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if assert.NoError(t, err) {
			_, _ = io.WriteString(conn, "bad-key:"+r.Header.Get("Api-Key")+"\r\n\r\n")
			_ = conn.Close()
		}
	}))
	t.Cleanup(broken.Close)
	_, err := send(t, newSender(t, broken.URL, key))
	require.Error(t, err)
	require.NotErrorIs(t, err, ports.ErrSpansRefused)
	assert.NotContains(t, err.Error(), "s3cret")

	astray := newAddress(t, answers(302, "", "Location", "http://[s3cret"))
	_, err = send(t, newSender(t, astray.URL, key))
	require.ErrorIs(t, err, ports.ErrSpansRefused)
	assert.NotContains(t, err.Error(), "s3cret")
}

// raw is an address that answers a request with exactly these bytes. bySender then waits
// until the connection is closed, and tells whether the sender did it: the address
// itself does after 5 seconds.
func raw(t *testing.T, answer string) (to string, bySender func() bool) {
	t.Helper()
	closed := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := http.NewResponseController(w).Hijack()
		if !assert.NoError(t, err) {
			return
		}
		assert.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, _ = io.WriteString(conn, answer)
		_, err = io.Copy(io.Discard, conn)
		_ = conn.Close()
		closed <- !errors.Is(err, os.ErrDeadlineExceeded)
	}))
	t.Cleanup(server.Close)
	return server.URL, func() bool {
		select {
		case it := <-closed:
			return it
		case <-time.After(20 * time.Second):
			return false
		}
	}
}

// An address can send a header's value after an answer that is complete, and Go's own
// HTTP client writes in the process's log what comes on a connection it keeps.
func TestTheLogHoldsNothingThatComesAfterAnAnswer(t *testing.T) {
	for name, answer := range map[string]string{
		"a refusal longer than it says":   "HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\n\r\nno, invalid key s3cret",
		"a refusal that says it is empty": "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\ninvalid key s3cret",
		"a success longer than it says":   "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nthe key was s3cret",
	} {
		t.Run(name, func(t *testing.T) {
			var written bytes.Buffer
			log.SetOutput(&written)
			t.Cleanup(func() { log.SetOutput(os.Stderr) })
			to, closedBySender := raw(t, answer)

			_, _ = send(t, newSender(t, to, ""))

			assert.True(t, closedBySender(), "the sender closes the connection")
			assert.Empty(t, written.String())
		})
	}
}

// An address that changes to another protocol says no more in HTTP, so there is
// nothing to wait for.
func TestAnAnswerThatChangesTheProtocolEndsTheRequest(t *testing.T) {
	to, closedBySender := raw(t, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: other\r\n\r\n")
	_, err := send(t, newSender(t, to, ""))
	require.ErrorIs(t, err, ports.ErrSpansRefused)
	assert.True(t, closedBySender(), "the sender closes the connection")
}

// An address that cannot be reached answered nothing, so the error says all of it.
func TestAnErrorSaysWhyTheAddressCannotBeReached(t *testing.T) {
	gone := newAddress(t, answers(200, ""))
	gone.Close()
	_, err := send(t, newSender(t, gone.URL, ""))
	require.ErrorContains(t, err, "connection refused")

	silent := newAddress(t, func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w.(*noting).ResponseWriter).Hijack()
		if assert.NoError(t, err) {
			_ = conn.Close()
		}
	})
	_, err = send(t, newSender(t, silent.URL, ""))
	require.ErrorContains(t, err, "EOF")
}

func TestASecretThatHoldsNoHeadersKeepsTheSenderFromStarting(t *testing.T) {
	for name, secret := range map[string]map[string]string{
		"no key":                       {},
		"a line break inside a value":  {"Api-Key": "s3cret\nX-Other: 1"},
		"an empty value":               {"Api-Key": "\n"},
		"a header the request has":     {"Content-Type": "s3cret"},
		"a header of the connection":   {"transfer-encoding": "s3cret"},
		"a key that is no header name": {"api key": "s3cret"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := otlpexport.New("http://collector:4318", folder(t, secret))
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "s3cret")
			for key := range secret {
				assert.ErrorContains(t, err, key)
			}
		})
	}
	_, err := otlpexport.New("http://collector:4318", filepath.Join(t.TempDir(), "gone"))
	assert.Error(t, err)
}

// The keys of a Secret tell upper case from lower case, and the names of headers do not.
// So two keys can name one header, and only one of the two values would go out.
func TestASecretThatNamesAHeaderTwiceKeepsTheSenderFromStarting(t *testing.T) {
	probe := t.TempDir()
	for _, name := range []string{"key", "KEY"} {
		require.NoError(t, os.WriteFile(filepath.Join(probe, name), nil, 0o600))
	}
	files, err := os.ReadDir(probe)
	require.NoError(t, err)
	if len(files) == 1 {
		t.Skip("this file system, such as the one of macOS, holds one file for the two names")
	}

	_, err = otlpexport.New("http://collector:4318", folder(t, map[string]string{"Authorization": "s3cret", "authorization": "s3cret too"}))

	require.ErrorContains(t, err, "Authorization")
	assert.NotContains(t, err.Error(), "s3cret")
}

// A Secret that is changed to something the sender cannot use costs no spans while
// somebody corrects it.
func TestHeadersThatCannotBeReadAreWorthAnotherTry(t *testing.T) {
	to := newAddress(t, answers(200, ""))
	dir := folder(t, map[string]string{"Api-Key": "k"})
	s := newSender(t, to.URL, dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "..1", "Api-Key"), []byte("two\nlines"), 0o600))

	_, err := send(t, s)

	require.Error(t, err)
	require.NotErrorIs(t, err, ports.ErrSpansRefused)
	assert.Empty(t, to.requests(), "nothing is sent without its headers")
}
