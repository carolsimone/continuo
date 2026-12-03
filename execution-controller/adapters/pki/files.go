package pki

import (
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// The files of the worker PKI folder, the keys of the chart's worker PKI
// Secret.
const (
	caCertFile = "ca.crt"
	caKeyFile  = "ca.key"
	certFile   = "tls.crt"
	keyFile    = "tls.key"
	tokenFile  = "token"
)

// WorkerPort is what the worker port needs: the worker certificate
// authority, the port's TLS settings and the standing registration token.
type WorkerPort struct {
	Authority *Authority
	TLS       *tls.Config
	Token     StandingToken
}

// LoadWorkerPort reads the worker PKI folder dir (ca.crt, ca.key, tls.crt,
// tls.key and token) and returns what the worker port needs, with the
// standing token registering workers for tenant. A missing or unreadable
// file, or an empty token, is an error that names it.
func LoadWorkerPort(dir, tenant string) (WorkerPort, error) {
	read := func(name string) ([]byte, error) {
		b, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: dir is WORKER_PKI_DIR, an operator-set config path, and name one of the five fixed file names.
		if err != nil {
			return nil, fmt.Errorf("worker PKI: %w", err)
		}
		return b, nil
	}
	files := map[string][]byte{}
	for _, name := range []string{caCertFile, caKeyFile, certFile, keyFile, tokenFile} {
		b, err := read(name)
		if err != nil {
			return WorkerPort{}, err
		}
		files[name] = b
	}
	token := strings.TrimSpace(string(files[tokenFile]))
	if token == "" {
		return WorkerPort{}, errors.New("worker PKI: " + filepath.Join(dir, tokenFile) + " is empty")
	}
	authority, err := LoadAuthority(files[caCertFile], files[caKeyFile])
	if err != nil {
		return WorkerPort{}, err
	}
	tlsCfg, err := ServerTLS(files[certFile], files[keyFile], files[caCertFile])
	if err != nil {
		return WorkerPort{}, err
	}
	return WorkerPort{Authority: authority, TLS: tlsCfg, Token: NewStandingToken(token, tenant)}, nil
}
