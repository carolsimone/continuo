package config_test

import (
	"strings"
	"testing"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/worker/config"
	"github.com/stretchr/testify/assert"
)

func setRequired(t *testing.T) {
	t.Setenv("EXECUTION_CONTROLLER_ADDR", "execution-controller:50057")
	t.Setenv("K8S_NAMESPACE", "continuo")
	t.Setenv("WORKER_IDENTITY_SECRET", "worker-identity")
	t.Setenv("WORKER_REGISTRATION_SECRET", "worker-registration")
	t.Setenv("EXECUTION_CONTROLLER_SERVER_NAME", "")
	t.Setenv("WORKER_ID", "")
	t.Setenv("WORKER_JOB_CAPACITY", "")
}

func TestLoad_Defaults(t *testing.T) {
	setRequired(t)
	v := &pkgconfig.Validator{}
	cfg := config.Load(v)
	assert.Empty(t, v.Missing())
	assert.Equal(t, "execution-controller", cfg.ExecutionControllerServerName, "the server name defaults to the address's host")
	assert.Equal(t, "worker", cfg.WorkerID)
	assert.Equal(t, uint32(50), cfg.JobCapacity)
	assert.Equal(t, "8097", cfg.HTTPPort)
}

func TestLoad_RequiresTheAddressNamespaceAndSecrets(t *testing.T) {
	for _, key := range []string{"EXECUTION_CONTROLLER_ADDR", "K8S_NAMESPACE", "WORKER_IDENTITY_SECRET", "WORKER_REGISTRATION_SECRET"} {
		t.Run(key, func(t *testing.T) {
			setRequired(t)
			t.Setenv(key, "")
			v := &pkgconfig.Validator{}
			config.Load(v)
			assert.Contains(t, v.Missing(), key)
		})
	}
}

func TestLoad_RefusesABadAddressOrCapacity(t *testing.T) {
	setRequired(t)
	t.Setenv("EXECUTION_CONTROLLER_ADDR", "no-port")
	t.Setenv("WORKER_JOB_CAPACITY", "0")
	v := &pkgconfig.Validator{}
	config.Load(v)
	joined := strings.Join(v.Missing(), " ")
	assert.Contains(t, joined, "EXECUTION_CONTROLLER_ADDR")
	assert.Contains(t, joined, "WORKER_JOB_CAPACITY")
}
