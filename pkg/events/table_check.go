package events

// TableAnswer is whether production holds one table, as the login of the
// project that owns it saw it: one entry of a project's answer on
// table.check.completed:v1 (per_node[].tables), in the order it was asked.
type TableAnswer struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	Present bool   `json:"present"`
}
