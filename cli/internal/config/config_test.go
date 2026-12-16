package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestResolve_DefaultsWhenEmpty(t *testing.T) {
	cfg := Resolve(Inputs{})
	assert.Equal(t, "localhost:20051", cfg.RunControllerEndpoint)
	assert.Equal(t, 10*time.Second, cfg.Timeout)
	assert.False(t, cfg.Human)
}

func TestResolve_EnvOverridesDefault(t *testing.T) {
	cfg := Resolve(Inputs{
		EnvRunControllerAddr: "run-controller.cluster:50051",
		EnvTimeout:           "30s",
	})
	assert.Equal(t, "run-controller.cluster:50051", cfg.RunControllerEndpoint)
	assert.Equal(t, 30*time.Second, cfg.Timeout)
}

func TestResolve_FlagOverridesEnv(t *testing.T) {
	cfg := Resolve(Inputs{
		FlagEndpoint:         "override:9999",
		FlagTimeout:          "5s",
		EnvRunControllerAddr: "run-controller.cluster:50051",
		EnvTimeout:           "30s",
	})
	assert.Equal(t, "override:9999", cfg.RunControllerEndpoint)
	assert.Equal(t, 5*time.Second, cfg.Timeout)
}

func TestResolve_InvalidTimeoutFallsBackToDefault(t *testing.T) {
	cfg := Resolve(Inputs{EnvTimeout: "not-a-duration"})
	assert.Equal(t, 10*time.Second, cfg.Timeout)
}

func TestResolve_ActorFromEnv(t *testing.T) {
	cfg := Resolve(Inputs{EnvActor: "agent-chat-llm"})
	assert.Equal(t, "agent-chat-llm", cfg.Actor)
}

func TestResolve_ActorEmptyByDefault(t *testing.T) {
	cfg := Resolve(Inputs{})
	assert.Equal(t, "", cfg.Actor)
}

func TestResolve_DeadLetterEndpointPrecedence(t *testing.T) {
	if got := Resolve(Inputs{}).DeadLetterEndpoint; got != "localhost:20055" {
		t.Fatalf("default = %q", got)
	}
	if got := Resolve(Inputs{EnvDeadLetterAddr: "env:1"}).DeadLetterEndpoint; got != "env:1" {
		t.Fatalf("env = %q", got)
	}
	if got := Resolve(Inputs{EnvDeadLetterAddr: "env:1", FlagDeadLetterEndpoint: "flag:2"}).DeadLetterEndpoint; got != "flag:2" {
		t.Fatalf("flag = %q", got)
	}
}

func TestResolve_ReleaseEndpoint(t *testing.T) {
	if got := Resolve(Inputs{}).ReleaseControllerEndpoint; got != "localhost:20056" {
		t.Fatalf("default = %q", got)
	}
	if got := Resolve(Inputs{EnvReleaseControllerAddr: "env:1"}).ReleaseControllerEndpoint; got != "env:1" {
		t.Fatalf("env = %q", got)
	}
	if got := Resolve(Inputs{EnvReleaseControllerAddr: "env:1", FlagReleaseEndpoint: "flag:2"}).ReleaseControllerEndpoint; got != "flag:2" {
		t.Fatalf("flag = %q", got)
	}
}

func TestResolve_ExecutionControllerEndpoint(t *testing.T) {
	if got := Resolve(Inputs{}).ExecutionControllerEndpoint; got != "localhost:20058" {
		t.Fatalf("default = %q", got)
	}
	if got := Resolve(Inputs{EnvExecutionControllerAddr: "env:1"}).ExecutionControllerEndpoint; got != "env:1" {
		t.Fatalf("env = %q", got)
	}
	if got := Resolve(Inputs{EnvExecutionControllerAddr: "env:1", FlagExecutionEndpoint: "flag:2"}).ExecutionControllerEndpoint; got != "flag:2" {
		t.Fatalf("flag = %q", got)
	}
}

func TestResolve_AgentRemediationEndpoint(t *testing.T) {
	if got := Resolve(Inputs{}).AgentRemediationEndpoint; got != "localhost:20054" {
		t.Fatalf("default = %q", got)
	}
	if got := Resolve(Inputs{EnvAgentRemediationAddr: "env:1"}).AgentRemediationEndpoint; got != "env:1" {
		t.Fatalf("env = %q", got)
	}
	if got := Resolve(Inputs{EnvAgentRemediationAddr: "env:1", FlagAgentRemediationEndpoint: "flag:2"}).AgentRemediationEndpoint; got != "flag:2" {
		t.Fatalf("flag = %q", got)
	}
}
