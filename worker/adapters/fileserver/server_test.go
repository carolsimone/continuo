package fileserver_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/fileserver"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// svc answers by token: "ok" serves or takes "body", any other token the
// error of that name.
type svc struct {
	peer     string
	received string
}

var errsByToken = map[string]error{
	"refused":     fmt.Errorf("%w: only a pod of Job x may use its links", filelink.ErrRefused),
	"expired":     filelink.ErrExpired,
	"absent":      ports.ErrFileAbsent,
	"large":       ports.ErrTooLarge,
	"unavailable": ports.ErrFileUnavailable,
	"changed":     fmt.Errorf("%w: the input candidate must match the stamp of release rel-42", ports.ErrStampMismatch),
}

func (s *svc) OpenInput(_ context.Context, token, peer string) (io.ReadCloser, error) {
	s.peer = peer
	switch token {
	case "ok":
		return io.NopCloser(strings.NewReader("body")), nil
	case "cut":
		return io.NopCloser(io.MultiReader(strings.NewReader(strings.Repeat("x", 64<<10)), failingReader{})), nil
	}
	return nil, errsByToken[token]
}

func (s *svc) ReceiveOutput(_ context.Context, token, peer string, body io.Reader) error {
	s.peer = peer
	if token != "ok" {
		return errsByToken[token]
	}
	data, err := io.ReadAll(body)
	s.received = string(data)
	return err
}

func TestTheFilePortServesAnInputAndTakesAnOutput(t *testing.T) {
	s := &svc{}
	srv := httptest.NewServer(fileserver.Handler(s, slog.New(slog.DiscardHandler)))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/files/ok")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "body", string(body))
	assert.Equal(t, "127.0.0.1", s.peer, "the service judges the caller by its address")

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/files/ok", strings.NewReader("{}"))
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.Equal(t, "{}", s.received)
}

func TestTheFilePortAnswersEachFailureWithItsStatus(t *testing.T) {
	srv := httptest.NewServer(fileserver.Handler(&svc{}, slog.New(slog.DiscardHandler)))
	defer srv.Close()
	for token, want := range map[string]int{
		"refused": http.StatusForbidden, "expired": http.StatusForbidden, "absent": http.StatusNotFound,
		"large": http.StatusRequestEntityTooLarge, "unavailable": http.StatusServiceUnavailable,
		"changed": http.StatusUnprocessableEntity,
	} {
		method := http.MethodGet
		if token == "large" {
			method = http.MethodPut
		}
		req, _ := http.NewRequest(method, srv.URL+"/files/"+token, strings.NewReader("x"))
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		msg, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		assert.Equal(t, want, resp.StatusCode, token)
		assert.Contains(t, string(msg), errsByToken[token].Error(), token)
	}
	resp, err := http.Post(srv.URL+"/files/ok", "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("execution-controller's stream broke")
}

// A file whose transfer breaks halfway reaches the pod as a broken response,
// never as a whole file, so the stage-in step does not stage half of it.
func TestAnInputCutOffHalfwayIsABrokenResponse(t *testing.T) {
	srv := httptest.NewServer(fileserver.Handler(&svc{}, slog.New(slog.DiscardHandler)))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/files/cut")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err, "the pod sees the transfer break")
}
