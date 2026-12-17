package model_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// A tenant with a quota of its own gets it; every other tenant gets the
// install's default.
func TestTenantQuotas_ATenantGetsItsOwnQuotaOrTheDefault(t *testing.T) {
	def := model.TenantQuota{FileStreams: 8, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 64 << 20}
	acme := model.TenantQuota{FileStreams: 2, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 1 << 10}
	quotas := model.NewTenantQuotas(def, map[string]model.TenantQuota{"acme": acme})

	assert.Equal(t, acme, quotas.Of("acme"))
	assert.Equal(t, def, quotas.Of("globex"))
}
