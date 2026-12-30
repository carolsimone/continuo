package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// MaxJobSizeToldSchemaVersion is the schema_version of
// worker.max_job_size.told:v1 entries.
const MaxJobSizeToldSchemaVersion = 1

// MaxJobSizeTold is the payload of a worker.max_job_size.told:v1 entry: the
// maximum Job size a tenant's worker told execution-controller, and when
// execution-controller stored it, on its database's clock. Entries of one
// tenant may arrive in any order, so a reader keeps the one with the latest
// ToldAt.
type MaxJobSizeTold struct {
	ToldAt      time.Time
	MaxJobSizes model.MaxJobSizes
}

type maxJobSizeToldJSON struct {
	ToldAt      time.Time       `json:"told_at"`
	MaxJobSizes json.RawMessage `json:"max_job_sizes"`
}

type maxJobSizesJSON struct {
	Default  jobAmountsJSON            `json:"default"`
	Projects map[string]jobAmountsJSON `json:"projects,omitempty"`
}

type jobAmountsJSON struct {
	MemoryBytes   int64 `json:"memory_bytes,omitempty"`
	CPUMillicores int64 `json:"cpu_millicores,omitempty"`
}

// MarshalJSON renders p as the entry's payload, which is also how an outbox row
// stores it until it is published.
func (p MaxJobSizeTold) MarshalJSON() ([]byte, error) {
	return json.Marshal(maxJobSizeToldJSON{ToldAt: p.ToldAt.UTC(), MaxJobSizes: EncodeMaxJobSizes(p.MaxJobSizes)})
}

// UnmarshalJSON reads the payload MarshalJSON writes. It refuses one with no
// told_at and one whose maximum Job size DecodeMaxJobSizes refuses.
func (p *MaxJobSizeTold) UnmarshalJSON(raw []byte) error {
	var in maxJobSizeToldJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return err
	}
	if in.ToldAt.IsZero() {
		return errors.New("no told_at")
	}
	if len(in.MaxJobSizes) == 0 {
		return errors.New("no max_job_sizes")
	}
	most, err := DecodeMaxJobSizes(in.MaxJobSizes)
	if err != nil {
		return err
	}
	p.ToldAt, p.MaxJobSizes = in.ToldAt.UTC(), most
	return nil
}

// EncodeMaxJobSizes renders m as the JSON document the event carries and the
// databases of execution-controller and release-controller keep:
// {"default": {"memory_bytes", "cpu_millicores"}, "projects": {"<name>": {...}}},
// a value of 0 left out.
func EncodeMaxJobSizes(m model.MaxJobSizes) []byte {
	out := maxJobSizesJSON{Default: jobAmountsJSON(m.Default)}
	if len(m.Projects) > 0 {
		out.Projects = make(map[string]jobAmountsJSON, len(m.Projects))
		for name, most := range m.Projects {
			out.Projects[name] = jobAmountsJSON(most)
		}
	}
	raw, _ := json.Marshal(out) // numbers under string keys always marshal
	return raw
}

// DecodeMaxJobSizes reads the JSON document EncodeMaxJobSizes writes. It
// refuses a document that is no JSON object and a size below 0.
func DecodeMaxJobSizes(raw []byte) (model.MaxJobSizes, error) {
	var in *maxJobSizesJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return model.MaxJobSizes{}, fmt.Errorf("maximum Job size: %w", err)
	}
	if in == nil {
		return model.MaxJobSizes{}, errors.New("maximum Job size: null")
	}
	out := model.MaxJobSizes{Default: model.JobAmounts(in.Default)}
	if belowZero(in.Default) {
		return model.MaxJobSizes{}, errors.New("maximum Job size: the default is below 0")
	}
	for name, most := range in.Projects {
		if belowZero(most) {
			return model.MaxJobSizes{}, fmt.Errorf("maximum Job size: project %s is below 0", name)
		}
		if out.Projects == nil {
			out.Projects = make(map[string]model.JobAmounts, len(in.Projects))
		}
		out.Projects[name] = model.JobAmounts(most)
	}
	return out, nil
}

func belowZero(a jobAmountsJSON) bool { return a.MemoryBytes < 0 || a.CPUMillicores < 0 }

// MaxJobSizeToldFields renders p as the Redis fields of one
// worker.max_job_size.told:v1 entry. eventID is the id of the outbox row that
// carries the entry and tenantID the worker's tenant.
func MaxJobSizeToldFields(eventID, tenantID, producer string, occurredAt time.Time, p MaxJobSizeTold) (map[string]any, error) {
	env := Envelope{EventID: eventID, TenantID: tenantID, OccurredAt: occurredAt, Producer: producer, SchemaVersion: MaxJobSizeToldSchemaVersion}
	return env.Fields(p)
}

// DecodeMaxJobSizeTold reads one worker.max_job_size.told:v1 entry. Every error
// wraps ErrMalformedEnvelope: an unreadable envelope, another schema_version, no
// tenant, a payload that is not JSON, no told_at, or a maximum Job size
// DecodeMaxJobSizes refuses.
func DecodeMaxJobSizeTold(fields map[string]string) (Envelope, MaxJobSizeTold, error) {
	env, payload, err := ParseEnvelope(fields)
	if err != nil {
		return Envelope{}, MaxJobSizeTold{}, err
	}
	refuse := func(format string, args ...any) (Envelope, MaxJobSizeTold, error) {
		return Envelope{}, MaxJobSizeTold{}, fmt.Errorf("%w: "+format, append([]any{ErrMalformedEnvelope}, args...)...)
	}
	if env.SchemaVersion != MaxJobSizeToldSchemaVersion {
		return refuse("schema_version %d", env.SchemaVersion)
	}
	if env.TenantID == "" {
		return refuse("no tenant_id")
	}
	var told MaxJobSizeTold
	if err := json.Unmarshal(payload, &told); err != nil {
		return refuse("payload: %v", err)
	}
	return env, told, nil
}
