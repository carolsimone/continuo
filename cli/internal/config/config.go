// Package config resolves CLI configuration from flags, environment, and defaults.
package config

import "time"

// The default endpoints are the host ports docker-compose.yml publishes each
// component's gRPC port on, which are also the local ports the docs forward a
// cluster's services to.
const (
	defaultRunControllerEndpoint = "localhost:20051"
	defaultCatalogEndpoint       = "localhost:20052"
	defaultDeadLetterEndpoint    = "localhost:20055"
	defaultReleaseEndpoint       = "localhost:20056"
	defaultTimeout               = 10 * time.Second
)

// Config is the resolved configuration a command uses at runtime.
type Config struct {
	RunControllerEndpoint string
	CatalogEndpoint       string
	DeadLetterEndpoint    string
	// ReleaseControllerEndpoint is the gRPC address of release-controller.
	ReleaseControllerEndpoint string
	Timeout                   time.Duration
	Human                     bool
	// Actor labels who is performing an action (e.g. schedule cancel's
	// cancelled_by). Sourced from CONTINUO_ACTOR; empty means "let the server
	// record its system identity". Env-only: there is no flag for it.
	Actor string
}

// Inputs carries raw strings from flags and environment. Empty strings mean "not set".
type Inputs struct {
	FlagEndpoint             string
	FlagCatalogEndpoint      string
	FlagDeadLetterEndpoint   string
	FlagReleaseEndpoint      string
	FlagTimeout              string
	FlagHuman                bool
	EnvRunControllerAddr     string
	EnvCatalogAddr           string
	EnvDeadLetterAddr        string
	EnvReleaseControllerAddr string
	EnvTimeout               string
	EnvActor                 string
}

// Resolve applies precedence: flag > env > default. Invalid durations fall back silently to the default.
func Resolve(in Inputs) Config {
	cfg := Config{
		RunControllerEndpoint:     defaultRunControllerEndpoint,
		CatalogEndpoint:           defaultCatalogEndpoint,
		DeadLetterEndpoint:        defaultDeadLetterEndpoint,
		ReleaseControllerEndpoint: defaultReleaseEndpoint,
		Timeout:                   defaultTimeout,
		Human:                     in.FlagHuman,
	}
	if in.EnvRunControllerAddr != "" {
		cfg.RunControllerEndpoint = in.EnvRunControllerAddr
	}
	if in.FlagEndpoint != "" {
		cfg.RunControllerEndpoint = in.FlagEndpoint
	}
	if in.EnvCatalogAddr != "" {
		cfg.CatalogEndpoint = in.EnvCatalogAddr
	}
	if in.FlagCatalogEndpoint != "" {
		cfg.CatalogEndpoint = in.FlagCatalogEndpoint
	}
	if in.EnvDeadLetterAddr != "" {
		cfg.DeadLetterEndpoint = in.EnvDeadLetterAddr
	}
	if in.FlagDeadLetterEndpoint != "" {
		cfg.DeadLetterEndpoint = in.FlagDeadLetterEndpoint
	}
	if in.EnvReleaseControllerAddr != "" {
		cfg.ReleaseControllerEndpoint = in.EnvReleaseControllerAddr
	}
	if in.FlagReleaseEndpoint != "" {
		cfg.ReleaseControllerEndpoint = in.FlagReleaseEndpoint
	}
	if d, err := time.ParseDuration(in.EnvTimeout); err == nil {
		cfg.Timeout = d
	}
	if d, err := time.ParseDuration(in.FlagTimeout); err == nil {
		cfg.Timeout = d
	}
	cfg.Actor = in.EnvActor
	return cfg
}
