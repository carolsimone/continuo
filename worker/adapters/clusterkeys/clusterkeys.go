// Package clusterkeys reads the keys with which the worker's cluster signs its
// tokens from the Kubernetes API server, and checks a token's signature with
// them. Kubernetes lets every ServiceAccount read the two pages, through its own
// ClusterRole system:service-account-issuer-discovery.
package clusterkeys

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

const (
	// issuerPath is the page that names the cluster's issuer, and keysPath the
	// one with its public keys. The issuer's own page can lie outside the
	// cluster, so the worker reads the API server's.
	issuerPath = "/.well-known/openid-configuration"
	keysPath   = "/openid/v1/jwks"
)

// algorithms are the ones Kubernetes signs its tokens with.
var algorithms = []jose.SignatureAlgorithm{jose.RS256, jose.ES256, jose.ES384, jose.ES512}

// Keys implements ports.TokenKeys on the Kubernetes API.
type Keys struct{ api rest.Interface }

var _ ports.TokenKeys = (*Keys)(nil)

// New returns the reader of the keys of clientset's cluster.
func New(clientset kubernetes.Interface) *Keys { return &Keys{api: clientset.Discovery().RESTClient()} }

// Read implements ports.TokenKeys: one request for each page.
func (k *Keys) Read(ctx context.Context) (ports.KeySet, error) {
	var about struct {
		Issuer string `json:"issuer"`
	}
	if err := k.page(ctx, issuerPath, &about); err != nil {
		return nil, err
	}
	if about.Issuer == "" {
		return nil, fmt.Errorf("read %s: the page names no issuer", issuerPath)
	}
	set := &keySet{issuer: about.Issuer}
	if err := k.page(ctx, keysPath, &set.keys); err != nil {
		return nil, err
	}
	if len(set.keys.Keys) == 0 {
		return nil, fmt.Errorf("read %s: the page names no key", keysPath)
	}
	return set, nil
}

// page reads the page at path into out.
func (k *Keys) page(ctx context.Context, path string, out any) error {
	raw, err := k.api.Get().AbsPath(path).Do(ctx).Raw()
	if k8serrors.IsForbidden(err) || k8serrors.IsUnauthorized(err) {
		return fmt.Errorf("read %s: %w: the worker's ServiceAccount needs the ClusterRole system:service-account-issuer-discovery, which Kubernetes gives every ServiceAccount", path, err)
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

// keySet implements ports.KeySet.
type keySet struct {
	issuer string
	keys   jose.JSONWebKeySet
}

func (s *keySet) Issuer() string { return s.issuer }

// podClaims are the claims Kubernetes adds to a token it made for a pod.
type podClaims struct {
	Kubernetes struct {
		Namespace string `json:"namespace"`
		Pod       struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"pod"`
	} `json:"kubernetes.io"`
}

// Open implements ports.KeySet.
func (s *keySet) Open(token string) (telemetry.Claims, *telemetry.Refusal) {
	signed, err := jwt.ParseSigned(token, algorithms)
	if err != nil {
		return telemetry.Claims{}, telemetry.Refuse(telemetry.ReasonBadToken, "the token is none that Kubernetes signs")
	}
	id := signed.Headers[0].KeyID
	keys := s.keys.Key(id)
	if len(keys) == 0 {
		return telemetry.Claims{}, telemetry.Refuse(telemetry.ReasonUnknownKey, "the cluster publishes no key %q", id)
	}
	var common jwt.Claims
	var own podClaims
	if err := signed.Claims(keys[0].Key, &common, &own); err != nil {
		return telemetry.Claims{}, telemetry.Refuse(telemetry.ReasonBadToken, "the token was not signed with the cluster's key %q", id)
	}
	return telemetry.Claims{Issuer: common.Issuer, Audiences: common.Audience, NotBefore: timeOf(common.NotBefore), Expires: timeOf(common.Expiry),
		Pod: telemetry.Pod{Namespace: own.Kubernetes.Namespace, Name: own.Kubernetes.Pod.Name, UID: own.Kubernetes.Pod.UID}}, nil
}

// timeOf is the time a claim gives, zero for a claim that is not there.
func timeOf(claim *jwt.NumericDate) time.Time {
	if claim == nil {
		return time.Time{}
	}
	return claim.Time()
}
