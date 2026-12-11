// Package k8ssecrets keeps the worker's identity in its identity Secret and
// reads its registration token and the worker certificate authority from its
// registration Secret, both by name in the worker's namespace. The worker's
// Role allows it exactly that: get and update on the first, get on the
// second.
package k8ssecrets

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/service/ports"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// The keys of the identity Secret and of the registration Secret.
const (
	KeyKey         = "tls.key"
	CertificateKey = "tls.crt"
	TokenKey       = "token"
	CAKey          = "ca.crt"
	// FileLinkKey holds the key the worker signs its Jobs' file links with.
	FileLinkKey = "file-link-key"
	// StampKey holds the key the worker stamps files with, which every
	// registration makes anew.
	StampKey = "stamp-key"
)

// Secrets reads and writes the worker's two Secrets.
type Secrets struct {
	client       kubernetes.Interface
	namespace    string
	identityName string
	registration string
}

var (
	_ ports.IdentityStore      = (*Secrets)(nil)
	_ ports.RegistrationSource = (*RegistrationSecret)(nil)
)

// New returns the Secrets of namespace whose identity Secret is identityName
// and whose registration Secret is registrationName.
func New(client kubernetes.Interface, namespace, identityName, registrationName string) *Secrets {
	return &Secrets{client: client, namespace: namespace, identityName: identityName, registration: registrationName}
}

// Load returns the identity the identity Secret holds, empty when it holds
// none yet. The Secret itself must exist: the chart creates it.
func (s *Secrets) Load(ctx context.Context) (identity.Identity, error) {
	sec, err := s.client.CoreV1().Secrets(s.namespace).Get(ctx, s.identityName, metav1.GetOptions{})
	if err != nil {
		return identity.Identity{}, fmt.Errorf("read the identity Secret %s/%s: %w", s.namespace, s.identityName, err)
	}
	return identity.Identity{Key: sec.Data[KeyKey], Certificate: sec.Data[CertificateKey], StampKey: sec.Data[StampKey]}, nil
}

// Save writes id into the identity Secret, keeping any other key it holds.
func (s *Secrets) Save(ctx context.Context, id identity.Identity) error {
	secrets := s.client.CoreV1().Secrets(s.namespace)
	sec, err := secrets.Get(ctx, s.identityName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read the identity Secret %s/%s: %w", s.namespace, s.identityName, err)
	}
	if sec.Data == nil {
		sec.Data = map[string][]byte{}
	}
	sec.Data[KeyKey], sec.Data[CertificateKey], sec.Data[StampKey] = id.Key, id.Certificate, id.StampKey
	if _, err := secrets.Update(ctx, sec, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("write the identity Secret %s/%s: %w", s.namespace, s.identityName, err)
	}
	return nil
}

// FileLinkKey returns the key the worker signs its Jobs' file links with,
// kept in the identity Secret so a restarted worker keeps checking the links
// of the Jobs already running. The first call makes it (newKey) and writes
// it, keeping every other key of the Secret; a write that loses a race with
// another writer reads the Secret again.
func (s *Secrets) FileLinkKey(ctx context.Context, newKey func() ([]byte, error)) ([]byte, error) {
	secrets := s.client.CoreV1().Secrets(s.namespace)
	for try := 0; ; try++ {
		sec, err := secrets.Get(ctx, s.identityName, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("read the identity Secret %s/%s: %w", s.namespace, s.identityName, err)
		}
		if key := sec.Data[FileLinkKey]; len(key) > 0 {
			return key, nil
		}
		key, err := newKey()
		if err != nil {
			return nil, err
		}
		if sec.Data == nil {
			sec.Data = map[string][]byte{}
		}
		sec.Data[FileLinkKey] = key
		_, err = secrets.Update(ctx, sec, metav1.UpdateOptions{})
		switch {
		case err == nil:
			return key, nil
		case k8serrors.IsConflict(err) && try < 3:
			continue
		}
		return nil, fmt.Errorf("write the file link key into the identity Secret %s/%s: %w", s.namespace, s.identityName, err)
	}
}

// RegistrationSecret is the RegistrationSource of these Secrets.
type RegistrationSecret struct{ s *Secrets }

// Registration returns the RegistrationSource that reads the registration
// Secret.
func (s *Secrets) Registration() *RegistrationSecret { return &RegistrationSecret{s: s} }

// Load reads the registration token and the worker certificate authority.
func (r *RegistrationSecret) Load(ctx context.Context) (ports.Registration, error) {
	s := r.s
	sec, err := s.client.CoreV1().Secrets(s.namespace).Get(ctx, s.registration, metav1.GetOptions{})
	if err != nil {
		return ports.Registration{}, fmt.Errorf("read the registration Secret %s/%s: %w", s.namespace, s.registration, err)
	}
	return registrationOf(sec)
}

func registrationOf(sec *corev1.Secret) (ports.Registration, error) {
	token := strings.TrimSpace(string(sec.Data[TokenKey]))
	ca := sec.Data[CAKey]
	var missing []string
	if token == "" {
		missing = append(missing, TokenKey)
	}
	if len(ca) == 0 {
		missing = append(missing, CAKey)
	}
	if len(missing) > 0 {
		return ports.Registration{}, errors.New("the registration Secret " + sec.Namespace + "/" + sec.Name +
			" has no " + strings.Join(missing, " and no "))
	}
	return ports.Registration{Token: token, CA: ca}, nil
}
