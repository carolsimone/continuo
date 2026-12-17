package accesstest_test

import (
	"testing"

	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/ports/accesstest"
)

func TestTheFakeKeepsTheContract(t *testing.T) {
	accesstest.RunContract(t, func(*testing.T) accesstest.Namespace {
		return accesstest.NewFake(checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration",
			PolicyConfigMap: "continuo-worker-policy", SettingsConfigMap: "continuo-worker-settings"})
	})
}
