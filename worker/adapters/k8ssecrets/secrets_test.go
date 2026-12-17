package k8ssecrets_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/k8ssecrets"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/identitytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func secret(name string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}, Data: data}
}

// The identity Secret starts empty; a saved identity is what the next pod
// loads, and the Secret's other keys stay.
func TestIdentityIsKeptInTheIdentitySecret(t *testing.T) {
	client := fake.NewClientset(secret("worker-identity", map[string][]byte{"note": []byte("kept")}))
	s := k8ssecrets.New(client, "ns", "worker-identity", "worker-registration")
	ctx := context.Background()

	empty, err := s.Load(ctx)
	require.NoError(t, err)
	assert.Equal(t, identity.Identity{}, empty)

	saved := identity.Identity{Key: []byte("KEY"), Certificate: []byte("CERT"), StampKey: []byte("STAMP")}
	require.NoError(t, s.Save(ctx, saved))

	got, err := k8ssecrets.New(client, "ns", "worker-identity", "worker-registration").Load(ctx)
	require.NoError(t, err)
	assert.Equal(t, saved, got)
	sec, err := client.CoreV1().Secrets("ns").Get(ctx, "worker-identity", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, []byte("kept"), sec.Data["note"])
	assert.Equal(t, []byte("STAMP"), sec.Data[k8ssecrets.StampKey], "the stamp key is kept under its own key")

	renewed := saved
	renewed.Certificate = []byte("RENEWED")
	require.NoError(t, s.Save(ctx, renewed))
	got, err = s.Load(ctx)
	require.NoError(t, err)
	assert.Equal(t, renewed, got, "a renewal that changes only the certificate keeps the stamp key")
}

func TestAMissingIdentitySecretIsAnErrorNamingIt(t *testing.T) {
	s := k8ssecrets.New(fake.NewClientset(), "ns", "worker-identity", "worker-registration")
	_, err := s.Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ns/worker-identity")
}

func TestTheRegistrationSecretGivesTheTokenAndTheAuthority(t *testing.T) {
	client := fake.NewClientset(secret("worker-registration", map[string][]byte{"token": []byte("tok\n"), "ca.crt": []byte("CA")}))
	reg, err := k8ssecrets.New(client, "ns", "worker-identity", "worker-registration").Registration().Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "tok", reg.Token)
	assert.Equal(t, []byte("CA"), reg.CA)

	client = fake.NewClientset(secret("worker-registration", map[string][]byte{"token": []byte(" ")}))
	_, err = k8ssecrets.New(client, "ns", "worker-identity", "worker-registration").Registration().Load(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no token and no ca.crt")
}

// The file link key is made once and kept in the identity Secret beside its
// other keys: a restarted worker reads the same key, and saving its identity
// keeps it.
func TestTheFileLinkKeyIsMadeOnceAndKept(t *testing.T) {
	client := fake.NewClientset(secret("worker-identity", map[string][]byte{"note": []byte("kept")}))
	s := k8ssecrets.New(client, "ns", "worker-identity", "worker-registration")
	ctx := context.Background()
	made := 0
	newKey := func() ([]byte, error) {
		made++
		return []byte("0123456789abcdef0123456789abcdef"), nil
	}

	key, err := s.FileLinkKey(ctx, newKey)
	require.NoError(t, err)
	require.NoError(t, s.Save(ctx, identity.Identity{Key: []byte("KEY"), Certificate: []byte("CERT")}))
	again, err := k8ssecrets.New(client, "ns", "worker-identity", "worker-registration").FileLinkKey(ctx, newKey)
	require.NoError(t, err)
	assert.Equal(t, key, again)
	assert.Equal(t, 1, made, "the key is made once")
	sec, err := client.CoreV1().Secrets("ns").Get(ctx, "worker-identity", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, []byte("kept"), sec.Data["note"])
	assert.Equal(t, key, sec.Data[k8ssecrets.FileLinkKey])

	_, err = k8ssecrets.New(client, "ns", "missing", "worker-registration").FileLinkKey(ctx, newKey)
	require.ErrorContains(t, err, "ns/missing")
}

func TestTheAdapterKeepsTheIdentityContract(t *testing.T) {
	identitytest.RunContract(t, func(*testing.T) ports.IdentityStore {
		return k8ssecrets.New(fake.NewClientset(secret("worker-identity", nil)), "ns", "worker-identity", "worker-registration")
	})
}
