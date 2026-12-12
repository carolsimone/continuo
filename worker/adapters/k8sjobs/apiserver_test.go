//go:build integration

package k8sjobs_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// The adapter's tests against a real Kubernetes API server: etcd and
// kube-apiserver, the two programs envtest runs, each in a container on one
// Docker network. They start on the first test that asks for them and stop
// when the package's tests end. No controller manager and no kubelet run, so
// no controller creates a Job's pods or finishes a foreground deletion: each
// test sees exactly the objects it writes. The adapter runs as the worker's
// ServiceAccount, bound to the Role the chart gives the worker, so a call that
// Role does not allow fails here as it would in a cluster.

const (
	// versionsFile names the Kubernetes version of the e2e kind cluster
	// (KUBERNETES_VERSION), the version the API server here runs, and the
	// etcd it keeps its objects in (ETCD_VERSION).
	versionsFile = "../../../scripts/lib/versions.sh"
	// chartWorkerTemplate is the chart's template of the worker, which holds
	// the worker's Role.
	chartWorkerTemplate = "../../../deploy/continuo/templates/worker/deployment.yaml"
	// serverFiles is where the API server's certificate, keys and token file
	// are copied in its container.
	serverFiles = "/etc/kubernetes/test"
)

// apiServer is the package's API server: its containers, its address and the
// certificate it serves.
var apiServer struct {
	once sync.Once
	// adminToken is the static token, made for each run, of the user in
	// system:masters that sets up each test's namespace.
	adminToken string
	network    *testcontainers.DockerNetwork
	containers []testcontainers.Container
	host       string
	caPEM      []byte
	err        error
}

// TestMain stops the API server once the package's tests end, so its
// containers are removed where Ryuk, the reaper of testcontainers, is off
// (TESTCONTAINERS_RYUK_DISABLED, as on macOS with colima).
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer stopAPIServer()
	return m.Run()
}

// stopAPIServer removes the API server's containers and network. Nothing they
// hold outlives the tests, so they get no time to stop gracefully.
func stopAPIServer() {
	ctx := context.Background()
	for _, c := range apiServer.containers {
		if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
			fmt.Fprintln(os.Stderr, "terminate a container of the test API server:", err)
		}
	}
	if apiServer.network != nil {
		if err := apiServer.network.Remove(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "remove the network of the test API server:", err)
		}
	}
}

// adminClient returns a client of the package's API server as a user in
// system:masters, starting the server on the first call.
func adminClient(t testing.TB) kubernetes.Interface {
	t.Helper()
	apiServer.once.Do(func() { apiServer.err = startAPIServer() })
	if apiServer.err != nil {
		testdeps.Unavailable(t, "the test Kubernetes API server did not start: %v", apiServer.err)
	}
	cs, err := kubernetes.NewForConfig(clientConfig(apiServer.adminToken))
	require.NoError(t, err)
	return cs
}

func clientConfig(token string) *rest.Config {
	return &rest.Config{Host: apiServer.host, BearerToken: token, TLSClientConfig: rest.TLSClientConfig{CAData: apiServer.caPEM},
		QPS: 50, Burst: 100}
}

func startAPIServer() error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	versions, err := readVersions()
	if err != nil {
		return err
	}
	files, caPEM, err := apiServerFiles()
	if err != nil {
		return err
	}
	nw, err := network.New(ctx)
	if err != nil {
		return fmt.Errorf("create the API server's network: %w", err)
	}
	apiServer.network = nw

	etcd, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      "registry.k8s.io/etcd:" + versions.etcd,
			Entrypoint: []string{"/usr/local/bin/etcd"},
			Cmd: []string{"--data-dir=/var/lib/etcd", "--listen-client-urls=http://0.0.0.0:2379",
				"--advertise-client-urls=http://etcd:2379", "--unsafe-no-fsync"},
			Tmpfs:          map[string]string{"/var/lib/etcd": "rw"},
			Networks:       []string{nw.Name},
			NetworkAliases: map[string][]string{nw.Name: {"etcd"}},
			WaitingFor:     wait.ForLog("ready to serve client requests").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	apiServer.containers = appendStarted(apiServer.containers, etcd)
	if err != nil {
		return fmt.Errorf("start etcd: %w", err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	server, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      "registry.k8s.io/kube-apiserver:" + versions.kubernetes,
			Entrypoint: []string{"/usr/local/bin/kube-apiserver"},
			Cmd: []string{
				"--etcd-servers=http://etcd:2379",
				"--bind-address=0.0.0.0",
				"--secure-port=6443",
				"--tls-cert-file=" + serverFiles + "/serving.crt",
				"--tls-private-key-file=" + serverFiles + "/serving.key",
				"--token-auth-file=" + serverFiles + "/tokens.csv",
				"--service-account-issuer=https://kubernetes.default.svc.cluster.local",
				"--service-account-key-file=" + serverFiles + "/service-account.pub",
				"--service-account-signing-key-file=" + serverFiles + "/service-account.key",
				"--authorization-mode=RBAC",
				"--service-cluster-ip-range=10.96.0.0/16",
			},
			Files:        files,
			ExposedPorts: []string{"6443/tcp"},
			// Published on the loopback interface only.
			HostConfigModifier: func(hc *container.HostConfig) {
				hc.PortBindings = dockernetwork.PortMap{dockernetwork.MustParsePort("6443/tcp"): {
					{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"},
				}}
			},
			Networks:       []string{nw.Name},
			NetworkAliases: map[string][]string{nw.Name: {"kube-apiserver"}},
			// /readyz answers 200 once the server's post-start hooks ran, the
			// RBAC bootstrap roles included.
			WaitingFor: wait.ForHTTP("/readyz").WithPort("6443/tcp").
				WithTLS(true, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}).
				WithStartupTimeout(2 * time.Minute),
		},
		Started: true,
	})
	apiServer.containers = appendStarted(apiServer.containers, server)
	if err != nil {
		return fmt.Errorf("start kube-apiserver %s: %w", versions.kubernetes, err)
	}
	host, err := server.Host(ctx)
	if err != nil {
		return err
	}
	if host == "localhost" {
		host = "127.0.0.1"
	}
	port, err := server.MappedPort(ctx, "6443/tcp")
	if err != nil {
		return err
	}
	apiServer.host = "https://" + net.JoinHostPort(host, port.Port())
	apiServer.caPEM = caPEM
	return nil
}

// appendStarted adds c to the containers to terminate; a start that failed
// may still return a container, which must be terminated too.
func appendStarted(containers []testcontainers.Container, c testcontainers.Container) []testcontainers.Container {
	if c == nil {
		return containers
	}
	return append(containers, c)
}

// versions are the image tags of the API server and of etcd.
type versions struct {
	kubernetes, etcd string
}

// readVersions reads KUBERNETES_VERSION and ETCD_VERSION from the versions
// file.
func readVersions() (versions, error) {
	raw, err := os.ReadFile(versionsFile)
	if err != nil {
		return versions{}, fmt.Errorf("read the Kubernetes and etcd versions: %w", err)
	}
	read := func(name string) (string, error) {
		m := regexp.MustCompile(`(?m)^` + name + `="([^"$]+)"$`).FindSubmatch(raw)
		if m == nil {
			return "", fmt.Errorf("%s names no %s", versionsFile, name)
		}
		return string(m[1]), nil
	}
	var v versions
	if v.kubernetes, err = read("KUBERNETES_VERSION"); err != nil {
		return versions{}, err
	}
	if v.etcd, err = read("ETCD_VERSION"); err != nil {
		return versions{}, err
	}
	return v, nil
}

// apiServerFiles makes the API server's files: a serving certificate for
// 127.0.0.1 and localhost (also the certificate clients trust, returned as
// caPEM), the key it signs ServiceAccount tokens with, and the token file
// that names the admin user with a random token of this run.
func apiServerFiles() (files []testcontainers.ContainerFile, caPEM []byte, err error) {
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return nil, nil, err
	}
	apiServer.adminToken = hex.EncodeToString(token)
	servingKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kube-apiserver"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &servingKey.PublicKey, servingKey)
	if err != nil {
		return nil, nil, err
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	servingKeyDER, err := x509.MarshalECPrivateKey(servingKey)
	if err != nil {
		return nil, nil, err
	}
	signingKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	signingKeyDER, err := x509.MarshalECPrivateKey(signingKey)
	if err != nil {
		return nil, nil, err
	}
	signingPubDER, err := x509.MarshalPKIXPublicKey(&signingKey.PublicKey)
	if err != nil {
		return nil, nil, err
	}
	contents := map[string][]byte{
		"serving.crt":         caPEM,
		"serving.key":         pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: servingKeyDER}),
		"service-account.key": pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: signingKeyDER}),
		"service-account.pub": pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: signingPubDER}),
		"tokens.csv":          []byte(apiServer.adminToken + `,test-admin,test-admin,"system:masters"` + "\n"),
	}
	for name, content := range contents {
		files = append(files, testcontainers.ContainerFile{Reader: bytes.NewReader(content),
			ContainerFilePath: serverFiles + "/" + name, FileMode: 0o600})
	}
	return files, caPEM, nil
}

// namespaces counts the namespaces the tests made, so each test has its own.
var namespaces atomic.Int64

// workerFixture is the adapter of one test and what the test reads it with.
type workerFixture struct {
	// jobs is the adapter, running as the worker's ServiceAccount under the
	// chart's Role, with client-go's default rate limit, as the worker's own
	// client runs.
	jobs *k8sjobs.Jobs
	// admin is a client as a user in system:masters.
	admin kubernetes.Interface
	// settings are the adapter's settings; their namespace is the test's own.
	settings k8sjobs.Settings
	// requests counts every request the adapter sends the API server.
	requests *requestLog
}

// newWorkerFixture returns the fixture of a test: the adapter in a namespace of the
// test's own, which also holds the ServiceAccount the Jobs' pods run under.
func newWorkerFixture(t testing.TB) workerFixture {
	t.Helper()
	admin := adminClient(t)
	ctx := context.Background()
	settings := k8sjobs.Settings{Namespace: fmt.Sprintf("worker-%d", namespaces.Add(1)), WorkerID: "worker",
		JobServiceAccount: "continuo-job", JobTTL: 30 * time.Minute, Steps: goldenSettings(t).Steps, ScratchSizeLimitBytes: 10 << 30,
		Rules: rules.Rules{SecretRoles: goldenSecretRoles}}
	ns := settings.Namespace
	_, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	for _, sa := range []string{"worker", settings.JobServiceAccount} {
		_, err := admin.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: sa}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	_, err = admin.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "worker"}, Rules: chartWorkerRules(t)},
		metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "worker"},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "worker", Namespace: ns}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "worker"}}, metav1.CreateOptions{})
	require.NoError(t, err)
	expiry := int64(time.Hour.Seconds())
	token, err := admin.CoreV1().ServiceAccounts(ns).CreateToken(ctx, "worker",
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: &expiry}}, metav1.CreateOptions{})
	require.NoError(t, err)
	probe, err := kubernetes.NewForConfig(clientConfig(token.Status.Token))
	require.NoError(t, err)
	// The authorizer learns of a new RoleBinding a moment after it is created.
	require.Eventually(t, func() bool {
		_, err := probe.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{})
		return !k8serrors.IsForbidden(err) && !k8serrors.IsUnauthorized(err)
	}, 30*time.Second, 100*time.Millisecond, "the worker's ServiceAccount never got the chart's Role in %s", ns)

	// Every request the adapter makes must be allowed: an informer whose watch
	// is forbidden falls back to listing again and again, so a missing verb
	// would show in no result, only in the API server's answer.
	refused, requests := &refusals{}, &requestLog{}
	cfg := clientConfig(token.Status.Token)
	// The worker's own client sets no rate limit, so client-go's default
	// applies (worker/main.go).
	cfg.QPS, cfg.Burst = 0, 0
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper { return requests.recording(refused.recording(rt)) }
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.Empty(t, refused.list(), "requests of the worker the chart's Role does not allow")
	})
	return workerFixture{jobs: k8sjobs.New(worker, settings), admin: admin, settings: settings, requests: requests}
}

// requestLog counts the requests a client sends the API server, by verb and
// resource, as Kubernetes' audit log names them: "get jobs", "list pods",
// "watch pods", "patch jobs", "get pods/log".
type requestLog struct {
	mu     sync.Mutex
	counts map[string]int
	// sent are the paths of the requests, in the order they were sent.
	sent []string
}

func (r *requestLog) recording(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		r.mu.Lock()
		if r.counts == nil {
			r.counts = map[string]int{}
		}
		r.counts[requestOf(req)]++
		r.sent = append(r.sent, req.URL.Path)
		r.mu.Unlock()
		return next.RoundTrip(req)
	})
}

// counted returns the requests counted since the last reset.
func (r *requestLog) counted() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.counts)
}

// total returns how many requests were counted since the last reset.
func (r *requestLog) total() int {
	n := 0
	for _, c := range r.counted() {
		n += c
	}
	return n
}

// paths returns the paths of the requests sent since the last reset, in
// order.
func (r *requestLog) paths() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

func (r *requestLog) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts, r.sent = map[string]int{}, nil
}

// requestOf names a request by its verb and resource: the path is
// /api/v1/namespaces/<namespace>/<resource>[/<name>[/<subresource>]], or
// /apis/<group>/<version>/namespaces/... for a resource of a group.
func requestOf(req *http.Request) string {
	segments := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	at := slices.Index(segments, "namespaces")
	if at < 0 || at+2 >= len(segments) {
		return req.Method + " " + req.URL.Path
	}
	rest := segments[at+2:]
	resource, named := rest[0], len(rest) > 1
	if len(rest) > 2 {
		resource += "/" + rest[2]
	}
	verb := map[string]string{http.MethodPost: "create", http.MethodPut: "update", http.MethodPatch: "patch",
		http.MethodDelete: "delete"}[req.Method]
	switch {
	case req.Method == http.MethodGet && req.URL.Query().Get("watch") == "true":
		verb = "watch"
	case req.Method == http.MethodGet && named:
		verb = "get"
	case req.Method == http.MethodGet:
		verb = "list"
	}
	return verb + " " + resource
}

// refusals records the requests the API server refused for want of
// authentication or authorization.
type refusals struct {
	mu      sync.Mutex
	refused []string
}

func (r *refusals) recording(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		resp, err := next.RoundTrip(req)
		if err == nil && (resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusUnauthorized) {
			r.mu.Lock()
			r.refused = append(r.refused, fmt.Sprintf("%s %s: %d", req.Method, req.URL.Path, resp.StatusCode))
			r.mu.Unlock()
		}
		return resp, err
	})
}

func (r *refusals) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.refused)
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// templateExpr is one Helm template expression.
var templateExpr = regexp.MustCompile(`\{\{[^}]*\}\}`)

// chartWorkerRules returns the rules of the Role the chart gives the worker,
// read from the chart's template, each template expression in them (the
// names of the worker's two Secrets) replaced by a name of its own.
func chartWorkerRules(t testing.TB) []rbacv1.PolicyRule {
	t.Helper()
	raw, err := os.ReadFile(chartWorkerTemplate)
	require.NoError(t, err)
	role := regexp.MustCompile(`(?m)^kind: Role$`)
	for _, doc := range strings.Split(string(raw), "\n---\n") {
		if !role.MatchString(doc) {
			continue
		}
		at := strings.Index(doc, "\nrules:\n")
		require.GreaterOrEqual(t, at, 0, "the worker's Role in %s has no rules", chartWorkerTemplate)
		var parsed struct {
			Rules []rbacv1.PolicyRule `json:"rules"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(templateExpr.ReplaceAllString(doc[at+1:], `"secret-name"`)), &parsed))
		require.NotEmpty(t, parsed.Rules, "the worker's Role in %s has no rules", chartWorkerTemplate)
		return parsed.Rules
	}
	t.Fatalf("%s holds no Role", chartWorkerTemplate)
	return nil
}
