//go:build integration

// Package apiservertest runs a real Kubernetes API server for the worker's
// adapters' integration tests: etcd and kube-apiserver, the two programs
// envtest runs, each in a container, at the Kubernetes version of the e2e kind
// cluster and the etcd version kubeadm pairs with it (KUBERNETES_VERSION and
// ETCD_VERSION in scripts/lib/versions.sh). kube-apiserver runs in the network
// of etcd's container, so the two publish one port together. They start
// on the first test that asks for them, and a package's TestMain calls Stop
// once its tests end. No controller manager and no kubelet run, so each test
// sees exactly the objects it writes. WorkerConfig runs a client as the
// worker's ServiceAccount, bound to the Role the chart gives the worker, so a
// call that Role does not allow fails the test as it would fail in a cluster.
package apiservertest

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
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/pkg/testdeps/testcontainer"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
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

// repositoryRoot is the root of the repository, found from this file's own
// path, so the package reads the same files from every test package that
// uses it.
var repositoryRoot = func() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "..")
}()

var (
	// versionsFile names the Kubernetes version of the e2e kind cluster
	// (KUBERNETES_VERSION), the version the API server here runs, and the
	// etcd it keeps its objects in (ETCD_VERSION).
	versionsFile = filepath.Join(repositoryRoot, "scripts", "lib", "versions.sh")
	// chartWorkerTemplate is the file of the worker's objects in the library
	// chart continuo-lib, which both charts render the worker from: it holds
	// the worker's Role.
	chartWorkerTemplate = filepath.Join(repositoryRoot, "deploy", "continuo", "charts", "continuo-lib", "templates", "_worker-objects.tpl")
)

// serverPort is where the API server listens.
const serverPort = "6443/tcp"

// serverFiles is where the API server's certificate, keys and token file are
// copied in its container.
const serverFiles = "/etc/kubernetes/test"

// apiServer is the package's API server: its containers, its address and the
// certificate it serves.
var apiServer struct {
	once sync.Once
	// adminToken is the static token, made for each run, of the user in
	// system:masters that sets up each test's namespace.
	adminToken string
	containers []testcontainers.Container
	host       string
	caPEM      []byte
	err        error
}

// Stop removes the API server's containers, so they are removed where Ryuk,
// the reaper of testcontainers, is off (TESTCONTAINERS_RYUK_DISABLED, as on
// macOS with colima). Nothing they hold outlives the tests, so they get no time
// to stop gracefully.
func Stop() {
	ctx := context.Background()
	for _, c := range apiServer.containers {
		if err := c.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
			fmt.Fprintln(os.Stderr, "terminate a container of the test API server:", err)
		}
	}
}

// Admin returns a client of the API server as a user in system:masters,
// starting the server on the first call.
func Admin(t testing.TB) kubernetes.Interface {
	t.Helper()
	apiServer.once.Do(func() { apiServer.err = startAPIServer() })
	if apiServer.err != nil {
		testdeps.Unavailable(t, "the test Kubernetes API server did not start: %v", apiServer.err)
	}
	cs, err := kubernetes.NewForConfig(Config(apiServer.adminToken))
	require.NoError(t, err)
	return cs
}

// Config is the client configuration of the API server for the bearer token.
func Config(token string) *rest.Config {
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
	etcd, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:      "registry.k8s.io/etcd:" + versions.etcd,
		Entrypoint: []string{"/usr/local/bin/etcd"},
		Cmd: []string{"--data-dir=/var/lib/etcd", "--listen-client-urls=http://127.0.0.1:2379",
			"--advertise-client-urls=http://127.0.0.1:2379", "--unsafe-no-fsync"},
		Tmpfs: map[string]string{"/var/lib/etcd": "rw"},
		// The API server's port, on the loopback interface only. A request
		// that names no port would publish every port of the image.
		ExposedPorts: []string{serverPort},
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.PortBindings = dockernetwork.PortMap{dockernetwork.MustParsePort(serverPort): {
				{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"},
			}}
		},
		WaitingFor: wait.ForLog("ready to serve client requests").WithStartupTimeout(time.Minute),
	})
	apiServer.containers = appendStarted(apiServer.containers, etcd)
	if err != nil {
		return fmt.Errorf("start etcd: %w", err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)
	server, err := testcontainer.Start(ctx, testcontainers.ContainerRequest{
		Image:      "registry.k8s.io/kube-apiserver:" + versions.kubernetes,
		Entrypoint: []string{"/usr/local/bin/kube-apiserver"},
		Cmd: []string{
			"--etcd-servers=http://127.0.0.1:2379",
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
			// As kubeadm, and so kind, starts it: a privileged container
			// passes the API server's own validation and meets only the
			// cluster's admission policies.
			"--allow-privileged=true",
		},
		Files: files,
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.NetworkMode = container.NetworkMode("container:" + etcd.GetContainerID())
		},
		// /readyz answers 200 once the server's post-start hooks ran, the
		// RBAC bootstrap roles included.
		WaitingFor: atPortOf{etcd, wait.ForHTTP("/readyz").WithPort(serverPort).
			WithTLS(true, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}).
			WithStartupTimeout(2 * time.Minute)},
	})
	apiServer.containers = appendStarted(apiServer.containers, server)
	if err != nil {
		return fmt.Errorf("start kube-apiserver %s: %w", versions.kubernetes, err)
	}
	host, err := etcd.Host(ctx)
	if err != nil {
		return err
	}
	if host == "localhost" {
		host = "127.0.0.1"
	}
	port, err := etcd.MappedPort(ctx, serverPort)
	if err != nil {
		return err
	}
	apiServer.host = "https://" + net.JoinHostPort(host, port.Port())
	apiServer.caPEM = caPEM
	return nil
}

// atPortOf waits, with strategy, for a container that runs in the network of
// publisher, whose container publishes the ports of both.
type atPortOf struct {
	publisher testcontainers.Container
	strategy  wait.Strategy
}

func (w atPortOf) WaitUntilReady(ctx context.Context, target wait.StrategyTarget) error {
	return w.strategy.WaitUntilReady(ctx, portsOf{target, w.publisher})
}

// portsOf is the container StrategyTarget with the ports publisher publishes.
type portsOf struct {
	wait.StrategyTarget
	publisher testcontainers.Container
}

func (t portsOf) MappedPort(ctx context.Context, port string) (dockernetwork.Port, error) {
	return t.publisher.MappedPort(ctx, port)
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

// KubernetesVersion is the Kubernetes version the API server runs, the e2e
// kind cluster's (KUBERNETES_VERSION, such as v1.37.0).
func KubernetesVersion(t testing.TB) string {
	t.Helper()
	v, err := readVersions()
	require.NoError(t, err)
	return v.kubernetes
}

// readVersions reads KUBERNETES_VERSION and ETCD_VERSION from the versions
// file.
func readVersions() (versions, error) {
	raw, err := os.ReadFile(versionsFile) //nolint:gosec // G304: a fixed file under the repository root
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

// Namespace returns a name for a namespace of the test's own, which starts
// with prefix.
func Namespace(prefix string) string { return fmt.Sprintf("%s-%d", prefix, namespaces.Add(1)) }

// WorkerConfig creates the namespace ns, the ServiceAccounts worker and
// others in it, and the chart's Role of the worker (ChartWorkerRules, names
// giving the name of each object the Role names) bound to worker, and returns
// a client configuration as that ServiceAccount, with the worker's default
// rate limit (config.DefaultKubeClientQPS and DefaultKubeClientBurst), as the
// worker's own client runs, and its transport wrapped by
// wrap when wrap is set. Every request sent with it must be allowed: once
// the test ends, it fails naming each request the API server refused for want
// of authentication or authorization, since an informer whose watch is
// forbidden falls back to listing again and again, which shows in no result,
// only in the API server's answer.
func WorkerConfig(t testing.TB, ns string, names map[string]string, others []string, wrap func(http.RoundTripper) http.RoundTripper) *rest.Config {
	t.Helper()
	admin := Admin(t)
	ctx := context.Background()
	_, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	for _, sa := range append([]string{"worker"}, others...) {
		_, err := admin.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: sa}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	BindRole(t, ns, "worker", ChartWorkerRules(t, names))
	token := Token(t, ns, "worker")
	probe, err := kubernetes.NewForConfig(Config(token))
	require.NoError(t, err)
	// The authorizer learns of a new RoleBinding a moment after it is created.
	require.Eventually(t, func() bool {
		_, err := probe.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{})
		return !k8serrors.IsForbidden(err) && !k8serrors.IsUnauthorized(err)
	}, 30*time.Second, 100*time.Millisecond, "the worker's ServiceAccount never got the chart's Role in %s", ns)

	refused := &refusals{}
	cfg := Config(token)
	cfg.QPS, cfg.Burst = config.DefaultKubeClientQPS, config.DefaultKubeClientBurst
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		rt = refused.recording(rt)
		if wrap != nil {
			rt = wrap(rt)
		}
		return rt
	}
	t.Cleanup(func() {
		assert.Empty(t, refused.list(), "requests of the worker the chart's Role does not allow")
	})
	return cfg
}

// BindRole creates, in namespace ns, a Role named name that holds rules, and
// binds it to the ServiceAccount name of ns.
func BindRole(t testing.TB, ns, name string, rules []rbacv1.PolicyRule) {
	t.Helper()
	admin := Admin(t)
	ctx := context.Background()
	_, err := admin.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: ns}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// Token returns a token of the ServiceAccount name of namespace ns, valid
// for an hour.
func Token(t testing.TB, ns, name string) string {
	t.Helper()
	return mint(t, ns, name, authenticationv1.TokenRequestSpec{})
}

// PodToken returns a token of pod's ServiceAccount for audience, bound to pod
// and valid for an hour, as the kubelet asks for one when it fills a projected
// volume of the pod.
func PodToken(t testing.TB, pod *corev1.Pod, audience string) string {
	t.Helper()
	return mint(t, pod.Namespace, pod.Spec.ServiceAccountName, authenticationv1.TokenRequestSpec{Audiences: []string{audience},
		BoundObjectRef: &authenticationv1.BoundObjectReference{APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: pod.UID}})
}

// mint asks the API server for the token of the ServiceAccount name of
// namespace ns that spec describes, valid for an hour.
func mint(t testing.TB, ns, name string, spec authenticationv1.TokenRequestSpec) string {
	t.Helper()
	expiry := int64(time.Hour.Seconds())
	spec.ExpirationSeconds = &expiry
	token, err := Admin(t).CoreV1().ServiceAccounts(ns).CreateToken(context.Background(), name,
		&authenticationv1.TokenRequest{Spec: spec}, metav1.CreateOptions{})
	require.NoError(t, err)
	return token.Status.Token
}

// refusals records the requests the API server refused for want of
// authentication or authorization.
type refusals struct {
	mu      sync.Mutex
	refused []string
}

func (r *refusals) recording(next http.RoundTripper) http.RoundTripper {
	return RoundTripper(func(req *http.Request) (*http.Response, error) {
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

// RoundTripper is a function that sends a request.
type RoundTripper func(*http.Request) (*http.Response, error)

// RoundTrip sends req with f.
func (f RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// nameExpr is one Helm template expression that names an object by a helper
// of the chart: {{ include "<helper>" . | quote }}.
var nameExpr = regexp.MustCompile(`\{\{-?\s*include\s+"([^"]+)"[^}]*\}\}`)

// templateExpr is any other Helm template expression.
var templateExpr = regexp.MustCompile(`\{\{[^}]*\}\}`)

// ChartWorkerRules returns the rules of the Role the chart gives the worker,
// read from the chart's template. A template expression that names an object
// by a helper of the chart becomes the name names gives that helper, or
// "secret-name" when it gives none; any other expression becomes
// "secret-name" too.
func ChartWorkerRules(t testing.TB, names map[string]string) []rbacv1.PolicyRule {
	t.Helper()
	raw, err := os.ReadFile(chartWorkerTemplate) //nolint:gosec // G304: a fixed file under the repository root
	require.NoError(t, err)
	role := regexp.MustCompile(`(?m)^kind: Role$`)
	for _, doc := range strings.Split(string(raw), "\n---\n") {
		if !role.MatchString(doc) {
			continue
		}
		at := strings.Index(doc, "\nrules:\n")
		require.GreaterOrEqual(t, at, 0, "the worker's Role in %s has no rules", chartWorkerTemplate)
		rules := nameExpr.ReplaceAllStringFunc(doc[at+1:], func(expr string) string {
			if name, ok := names[nameExpr.FindStringSubmatch(expr)[1]]; ok {
				return `"` + name + `"`
			}
			return `"secret-name"`
		})
		var parsed struct {
			Rules []rbacv1.PolicyRule `json:"rules"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(templateExpr.ReplaceAllString(rules, `"secret-name"`)), &parsed))
		require.NotEmpty(t, parsed.Rules, "the worker's Role in %s has no rules", chartWorkerTemplate)
		return parsed.Rules
	}
	t.Fatalf("%s holds no Role", chartWorkerTemplate)
	return nil
}
