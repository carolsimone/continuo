package redis

import (
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	goredis "github.com/redis/go-redis/v9"
)

// legRequestBody reads the envelope of a release check leg request entry
// (compile.requested:v1, seed.build.requested:v1 or validation.requested:v1) and
// returns the tenant it names with the entry's JSON body. An entry with no
// envelope, or whose envelope names no tenant, is an error: a leg runs only for
// the tenant that asked for it.
func legRequestBody(msg goredis.XMessage) (tenantID string, body []byte, err error) {
	env, body, err := pkgevents.DecodeReleaseLeg(stringFields(msg.Values))
	if err != nil {
		return "", nil, err
	}
	return env.TenantID, body, nil
}
