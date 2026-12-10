package contractversion

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/carolsimone/continuo/pkg/warehouse"
)

// ErrUnsupportedEngine reports a warehouse engine with no server type.
var ErrUnsupportedEngine = errors.New("contractversion: unsupported warehouse engine")

// Server is the warehouse entry of a published contract's `servers` list, built
// from install settings. A Server with no Host stands for "no servers entry".
type Server struct {
	// Type is the ODCS server type: postgres, trino or duckdb.
	Type string
	Host string
	Port int
	// Database is the database name, or the catalog name when Type is trino.
	// On duckdb it is the database of the DuckLake catalog's Postgres, which
	// Host and Port reach; the entry publishes the three as the lake's attach
	// path.
	Database string
}

// ServerType maps a WAREHOUSE_ENGINE value to its ODCS server type: empty and
// postgres are postgres, trino is trino and duckdb is duckdb. Any other engine
// wraps ErrUnsupportedEngine.
func ServerType(engine string) (string, error) {
	switch engine {
	case "", "postgres":
		return "postgres", nil
	case "trino":
		return "trino", nil
	case "duckdb":
		return "duckdb", nil
	default:
		return "", fmt.Errorf("%w %q: expected one of %s", ErrUnsupportedEngine, engine, strings.Join(warehouse.Engines(), ", "))
	}
}

// Fingerprint identifies the published output of the settings: sum is applied
// to a canonical text of every setting a published file shows, so two Servers
// with equal fingerprints publish identical servers entries. A Server with no
// Host publishes no entry, so its other settings do not count.
func (s Server) Fingerprint(sum func([]byte) string) string {
	if s.Host == "" {
		return sum([]byte("server=none\n"))
	}
	return sum(fmt.Appendf(nil, "type=%q\nhost=%q\nport=%d\ndatabase=%q\n", s.Type, s.Host, s.Port, s.Database))
}

// PublishingFingerprint identifies the published output of every install
// setting a published file shows: the warehouse server (nil is a server with no
// host) and the base URL of the ontology links, which counts only when it is
// not empty. An install with no base URL keeps the fingerprint the server alone
// gives, so a folder written before the setting existed is current.
func PublishingFingerprint(server *Server, ontologyBaseURL string, sum func([]byte) string) string {
	s := Server{}
	if server != nil {
		s = *server
	}
	if ontologyBaseURL == "" {
		return s.Fingerprint(sum)
	}
	return s.Fingerprint(func(text []byte) string {
		return sum(fmt.Appendf(text, "ontologyBaseURL=%q\n", ontologyBaseURL))
	})
}

// entry is the server's `servers` list entry for a contract in schema, in the
// shape ODCS v3.2.0 gives its server type, whose Server object admits no key
// the type does not define: host, port and database on postgres, host, port
// and catalog (the database) on trino, and on duckdb only database, the
// DuckLake attach path (duckLakePath) that holds the host, port and database
// of the catalog's Postgres. An empty database or schema is left out.
func (s Server) entry(schema string) map[string]any {
	e := map[string]any{
		"server": "warehouse",
		"type":   s.Type,
	}
	switch s.Type {
	case "duckdb":
		e["database"] = s.duckLakePath()
	case "trino":
		e["host"], e["port"] = s.Host, s.Port
		if s.Database != "" {
			e["catalog"] = s.Database
		}
	default:
		e["host"], e["port"] = s.Host, s.Port
		if s.Database != "" {
			e["database"] = s.Database
		}
	}
	if schema != "" {
		e["schema"] = schema
	}
	return e
}

// duckLakePath is the path DuckDB attaches the DuckLake with,
// ducklake:postgres:dbname=<database> host=<host> port=<port>, its keywords
// those libpq reads; an empty database is left out.
func (s Server) duckLakePath() string {
	var keywords []string
	if s.Database != "" {
		keywords = append(keywords, "dbname="+libpqValue(s.Database))
	}
	keywords = append(keywords, "host="+libpqValue(s.Host), "port="+strconv.Itoa(s.Port))
	return "ducklake:postgres:" + strings.Join(keywords, " ")
}

// libpqValue writes v as a libpq connection-string value: as it is, or, when
// it is empty or holds a blank, a single quote or a backslash, in single
// quotes with each quote and backslash escaped by a backslash.
func libpqValue(v string) string {
	if v != "" && !strings.ContainsAny(v, " \t\n\r\f\v'\\") {
		return v
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// Provenance is the facts of the promotion that made a contract version
// current, which the published form carries beside the stored document.
type Provenance struct {
	ContractHash      string
	ContentHash       string
	ReleaseID         string
	ContinuoContracts string
	SourcePath        string
	// OntologyVersion names the ontology the contract was resolved against,
	// "<release_id>@sha256:<hex>"; it is empty when the promotion names none.
	OntologyVersion string
	PromotionSeq    int64
	PromotedAt      time.Time
}

// value is the provenance custom property's value. promotedAt is RFC 3339 UTC,
// and ontologyVersion is present only when the promotion names an ontology.
func (p Provenance) value() map[string]any {
	value := map[string]any{
		"contractHash":      p.ContractHash,
		"contentHash":       p.ContentHash,
		"releaseId":         p.ReleaseID,
		"promotionSeq":      p.PromotionSeq,
		"promotedAt":        p.PromotedAt.UTC().Format(time.RFC3339),
		"continuoContracts": p.ContinuoContracts,
		"sourcePath":        p.SourcePath,
	}
	if p.OntologyVersion != "" {
		value["ontologyVersion"] = p.OntologyVersion
	}
	return value
}

// ServerSchema is the schema of a published contract's `servers` entry:
// declared, the schema the node is declared in and builds in, when it is not
// empty, and otherwise the part of stored's id before its first dot ("" when
// the id has no dot), so a versioned dbt model's `schema.name.vN` keeps its
// schema. A contract id is lower case while a dbt schema can be quoted with
// capitals, so only the declared spelling names the schema the warehouse holds.
func ServerSchema(stored map[string]any, declared string) string {
	if declared != "" {
		return declared
	}
	id, _ := stored["id"].(string)
	schema, _, found := strings.Cut(id, ".")
	if !found {
		return ""
	}
	return schema
}

// OntologyLinkPrefix starts the `url` of an `authoritativeDefinitions` entry
// that links a stored contract to a thing or a field of the ontology, as in
// `continuo-ontology:Transaction.amount`.
const OntologyLinkPrefix = "continuo-ontology:"

// Published returns the published form of a stored contract: a copy whose
// `version` is the node's counter written as a string, whose `servers` list
// holds the install's warehouse entry when server has a host, and whose
// `customProperties` end with the continuo provenance property (any provenance
// the stored form carried is replaced). The schema of a servers entry is
// ServerSchema(stored, schema), where schema is the node's declared schema
// ("" when it has none); the contract id is not changed. When ontologyBaseURL is
// not empty, each ontology link of the contract, of its schema objects and of
// their columns (a url that starts with OntologyLinkPrefix) becomes an absolute
// link: the base URL, a slash and the rest of the link. stored is not changed,
// and the result shares nothing with it.
func Published(stored map[string]any, version int64, server *Server, schema string, prov Provenance, ontologyBaseURL string) map[string]any {
	out := cloneObject(stored)
	out["version"] = strconv.FormatInt(version, 10)
	if ontologyBaseURL != "" {
		absoluteOntologyLinks(out, ontologyBaseURL)
	}

	if server != nil && server.Host != "" {
		out["servers"] = []any{server.entry(ServerSchema(stored, schema))}
	}

	props, _ := out["customProperties"].([]any)
	kept := make([]any, 0, len(props)+1)
	for _, p := range props {
		if !isProvenanceProperty(p) {
			kept = append(kept, p)
		}
	}
	out["customProperties"] = append(kept, map[string]any{
		"vendor":   "continuo",
		"property": "provenance",
		"value":    prov.value(),
	})
	return out
}

// absoluteOntologyLinks rewrites, in place, the ontology links of doc, of each
// of its schema objects and of each of their columns to start with baseURL.
func absoluteOntologyLinks(doc map[string]any, baseURL string) {
	rewrite := func(node any) {
		object, _ := node.(map[string]any)
		definitions, _ := object["authoritativeDefinitions"].([]any)
		for _, d := range definitions {
			definition, _ := d.(map[string]any)
			if url, ok := definition["url"].(string); ok && strings.HasPrefix(url, OntologyLinkPrefix) {
				definition["url"] = baseURL + "/" + strings.TrimPrefix(url, OntologyLinkPrefix)
			}
		}
	}
	rewrite(doc)
	objects, _ := doc["schema"].([]any)
	for _, o := range objects {
		rewrite(o)
		object, _ := o.(map[string]any)
		columns, _ := object["properties"].([]any)
		for _, column := range columns {
			rewrite(column)
		}
	}
}

// IsEphemeral reports whether a stored contract describes an ephemeral model:
// its first schema object's physicalType is `ephemeral`. An ephemeral model
// creates no table, so it has no published file.
func IsEphemeral(stored map[string]any) bool {
	schema, _ := stored["schema"].([]any)
	if len(schema) == 0 {
		return false
	}
	first, _ := schema[0].(map[string]any)
	physicalType, _ := first["physicalType"].(string)
	return physicalType == "ephemeral"
}

func isProvenanceProperty(p any) bool {
	prop, ok := p.(map[string]any)
	return ok && prop["vendor"] == "continuo" && prop["property"] == "provenance"
}

func cloneObject(m map[string]any) map[string]any {
	out := make(map[string]any, len(m)+3)
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return cloneObject(t)
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = cloneValue(e)
		}
		return out
	default:
		return v
	}
}
