//go:build integration

package k8sjobs_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Kubernetes' own API refuses the pod token: a token of the Job's
// ServiceAccount, asked for as the pod asks for it, signs nobody in. A token of
// the same ServiceAccount and lifetime for the API's own audience does, so the
// audience is what the API refuses.
func TestTheKubernetesAPIRefusesThePodToken(t *testing.T) {
	admin := apiservertest.Admin(t)
	ctx := context.Background()
	ns := apiservertest.Namespace("pod-token")
	job := k8sjobs.JobOf(goldenSettingsIn(t, ns), readGoldenRecipe(t, "dbt-run"), goldenAttempt, goldenIntent, goldenNow)
	account := job.Spec.Template.Spec.ServiceAccountName
	_, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = admin.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: account}}, metav1.CreateOptions{})
	require.NoError(t, err)
	volumes := projectedVolumes(job)
	require.Len(t, volumes, 1)
	asked := volumes[0].Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, asked)

	signIn := func(audience string) error {
		token, err := admin.CoreV1().ServiceAccounts(ns).CreateToken(ctx, account, &authenticationv1.TokenRequest{
			Spec: authenticationv1.TokenRequestSpec{Audiences: []string{audience}, ExpirationSeconds: asked.ExpirationSeconds}}, metav1.CreateOptions{})
		require.NoError(t, err)
		cs, err := kubernetes.NewForConfig(apiservertest.Config(token.Status.Token))
		require.NoError(t, err)
		_, err = cs.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
		return err
	}
	assert.NoError(t, signIn(kubernetesAudience), "a token for the Kubernetes API")
	err = signIn(asked.Audience)
	assert.True(t, k8serrors.IsUnauthorized(err), "the pod token: %v", err)
}
