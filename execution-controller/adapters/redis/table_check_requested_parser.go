package redis

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

type tableCheckRequestedDTO struct {
	ReleaseID string                 `json:"release_id"`
	Project   string                 `json:"project"`
	Fix       bool                   `json:"fix"`
	Projects  []tableCheckProjectDTO `json:"projects"`
}

type tableCheckProjectDTO struct {
	ProjectName string               `json:"project_name"`
	Tables      []tableCheckTableDTO `json:"tables"`
}

type tableCheckTableDTO struct {
	UniqueID   string `json:"unique_id"`
	SchemaName string `json:"schema_name"`
	TableName  string `json:"table_name"`
}

// ParseTableCheckRequested reads one table.check.requested:v1 entry: its
// envelope's tenant and, per project, the tables to ask about as
// "<schema>.<table>". A request with no release, no project, a project with
// no name or no table, or a table with no schema or name is an error, which
// the binding makes permanent.
func ParseTableCheckRequested(msg goredis.XMessage) (events.TableCheckRequested, error) {
	tenantID, raw, err := legRequestBody(msg)
	if err != nil {
		return events.TableCheckRequested{}, err
	}
	var dto tableCheckRequestedDTO
	if err := json.Unmarshal(raw, &dto); err != nil {
		return events.TableCheckRequested{}, fmt.Errorf("unmarshal payload: %w", err)
	}
	switch {
	case dto.ReleaseID == "":
		return events.TableCheckRequested{}, fmt.Errorf("missing release_id")
	case len(dto.Projects) == 0:
		return events.TableCheckRequested{}, fmt.Errorf("release %s: a table check names no project", dto.ReleaseID)
	}
	evt := events.TableCheckRequested{TenantID: tenantID, ReleaseID: dto.ReleaseID, Project: dto.Project, Fix: dto.Fix}
	for _, p := range dto.Projects {
		if p.ProjectName == "" || len(p.Tables) == 0 {
			return events.TableCheckRequested{}, fmt.Errorf("release %s: a table check project needs a name and a table", dto.ReleaseID)
		}
		project := events.TableCheckProject{Project: p.ProjectName}
		for _, tb := range p.Tables {
			if tb.SchemaName == "" || tb.TableName == "" {
				return events.TableCheckRequested{}, fmt.Errorf("release %s: table %q of project %s names no schema or name",
					dto.ReleaseID, tb.UniqueID, p.ProjectName)
			}
			project.Tables = append(project.Tables, tb.SchemaName+"."+tb.TableName)
		}
		evt.Projects = append(evt.Projects, project)
	}
	if s := stringField(msg.Values, "outbox_entry_id"); s != "" {
		id, err := uuid.Parse(s)
		if err != nil {
			return events.TableCheckRequested{}, fmt.Errorf("invalid outbox_entry_id: %w", err)
		}
		evt.OutboxEntryID = id
	}
	return evt, nil
}
