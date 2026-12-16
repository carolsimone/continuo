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
// Secret. Beside them, each file tenantTokenPrefix+<tenant> is the standing
// token of that tenant.
const (
	caCertFile        = "ca.crt"
	caKeyFile         = "ca.key"
	certFile          = "tls.crt"
	keyFile           = "tls.key"
	tokenFile         = "token"
	tenantTokenPrefix = "token."
)

// WorkerPort is what the worker port needs: the worker certificate
// authority, the port's TLS settings and the standing registration tokens.
type WorkerPort struct {
	Authority *Authority
	TLS       *tls.Config
	Tokens    StandingTokens
}

// LoadWorkerPort reads the worker PKI folder dir (ca.crt, ca.key, tls.crt,
// tls.key and token) and returns what the worker port needs, with the
// standing token in token registering workers for defaultTenant, and the one
// in each file token.<tenant> of the folder registering workers for that
// tenant. A missing or unreadable file, an empty token, a tenant that is not
// a lowercase DNS label, defaultTenant named again in a token.<tenant> file,
// and a token two tenants share are errors that name the file.
func LoadWorkerPort(dir, defaultTenant string) (WorkerPort, error) {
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
	tokens, err := loadTokens(dir, defaultTenant, token)
	if err != nil {
		return WorkerPort{}, err
	}
	authority, err := LoadAuthority(files[caCertFile], files[caKeyFile])
	if err != nil {
		return WorkerPort{}, err
	}
	tlsCfg, err := ServerTLS(files[certFile], files[keyFile], files[caCertFile])
	if err != nil {
		return WorkerPort{}, err
	}
	return WorkerPort{Authority: authority, TLS: tlsCfg, Tokens: tokens}, nil
}

// loadTokens returns defaultToken as the standing token of defaultTenant and
// the token of each file token.<tenant> of dir as that tenant's, and refuses a
// token file it cannot use with an error that names it. A folder of dir, such
// as the ..data folder of a mounted Secret, is no token file.
func loadTokens(dir, defaultTenant, defaultToken string) (StandingTokens, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return StandingTokens{}, fmt.Errorf("worker PKI: %w", err)
	}
	byTenant := map[string]string{defaultTenant: defaultToken}
	fileOf := map[string]string{defaultToken: filepath.Join(dir, tokenFile)}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, tenantTokenPrefix) || e.IsDir() {
			continue
		}
		path := filepath.Join(dir, name)
		tenant := strings.TrimPrefix(name, tenantTokenPrefix)
		if tenant == defaultTenant {
			return StandingTokens{}, fmt.Errorf("worker PKI: %s names tenant %s, whose token is %s", path, tenant, fileOf[defaultToken])
		}
		b, err := os.ReadFile(path) //nolint:gosec // G304: dir is WORKER_PKI_DIR, an operator-set config path, and name one of its token.<tenant> files.
		if err != nil {
			return StandingTokens{}, fmt.Errorf("worker PKI: %w", err)
		}
		token := strings.TrimSpace(string(b))
		if _, err := NewStandingTokens(map[string]string{tenant: token}); err != nil {
			return StandingTokens{}, fmt.Errorf("worker PKI: %s: %w", path, err)
		}
		if other, taken := fileOf[token]; taken {
			return StandingTokens{}, fmt.Errorf("worker PKI: %s holds the same token as %s", path, other)
		}
		byTenant[tenant], fileOf[token] = token, path
	}
	return NewStandingTokens(byTenant)
}
