// Command gen-node-telemetry writes the Go names of node telemetry from the
// span list, pkg/nodetelemetry/spans.yaml:
//
//	gen-node-telemetry [-check] LIST NAMES
//
// It reads the span list LIST and writes its Go names to the file NAMES. With
// -check it writes nothing, and fails when NAMES is not what LIST gives: a
// change of the list without its Go names, or a hand edit of the names.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/format"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"text/template"

	"gopkg.in/yaml.v3"
)

// spanList is the span list: every name in node telemetry, and the contract
// of the worker's telemetry port.
type spanList struct {
	Spans      []span      `yaml:"spans"`
	Attributes []attribute `yaml:"attributes"`
	Events     []event     `yaml:"events"`
	Metrics    []metric    `yaml:"metrics"`
	Port       []rule      `yaml:"port"`
}

type span struct {
	Name string `yaml:"name"`
	// Form is how the name of such a span is made when it is not one fixed
	// name. Name is then only what the list calls the span.
	Form    string   `yaml:"form"`
	To      []string `yaml:"to"`
	Starts  string   `yaml:"starts"`
	Ends    string   `yaml:"ends"`
	Meaning string   `yaml:"meaning"`
	Missing string   `yaml:"missing"`
}

type attribute struct {
	Name string `yaml:"name"`
	// To names, for each receiver, the spans and events that carry the
	// attribute.
	To struct {
		Worker []string `yaml:"worker"`
		Tenant []string `yaml:"tenant"`
	} `yaml:"to"`
	Type string `yaml:"type"`
	Unit string `yaml:"unit"`
	// Values is every value the attribute can have, when they are a closed set.
	Values  []string `yaml:"values"`
	Meaning string   `yaml:"meaning"`
	Missing string   `yaml:"missing"`
}

type event struct {
	Name    string `yaml:"name"`
	Meaning string `yaml:"meaning"`
	Missing string `yaml:"missing"`
}

type metric struct {
	Name       string `yaml:"name"`
	Instrument string `yaml:"instrument"`
	Type       string `yaml:"type"`
	Unit       string `yaml:"unit"`
	Meaning    string `yaml:"meaning"`
	Missing    string `yaml:"missing"`
}

// rule is one rule of the telemetry port. Value is the text or the number
// both sides use, nil when the rule has none.
type rule struct {
	Name    string `yaml:"name"`
	Value   any    `yaml:"value"`
	Meaning string `yaml:"meaning"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "gen-node-telemetry:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("gen-node-telemetry", flag.ContinueOnError)
	check := flags.Bool("check", false, "write nothing, and fail when NAMES is not what LIST gives")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 2 {
		return errors.New("usage: gen-node-telemetry [-check] LIST NAMES")
	}
	listPath, namesPath := flags.Arg(0), flags.Arg(1)
	f, err := os.Open(listPath) //nolint:gosec // G304: the span list the caller names
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	list, err := read(f)
	if err != nil {
		return fmt.Errorf("%s: %w", listPath, err)
	}
	names, err := render(list)
	if err != nil {
		return err
	}
	if !*check {
		return os.WriteFile(namesPath, names, 0o600)
	}
	committed, err := os.ReadFile(namesPath) //nolint:gosec // G304: the names file the caller names
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if !bytes.Equal(committed, names) {
		return fmt.Errorf("%s is not what %s gives: run `go generate ./pkg/nodetelemetry/...` and commit the result", namesPath, listPath)
	}
	return nil
}

// read reads the span list, which is all of r: it refuses a field the list does
// not know and a second YAML document, where an entry would be neither checked
// nor written.
func read(r io.Reader) (spanList, error) {
	var list spanList
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	if err := dec.Decode(&list); err != nil {
		return spanList{}, err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return spanList{}, errors.New("more than one YAML document")
	}
	return list, list.check()
}

// check returns every reason the list is refused, nil when there is none.
func (l spanList) check() error {
	return errors.Join(slices.Concat(l.emptyFields(), l.namesOfText(), l.unknownReferences())...)
}

// entry is one entry of the list, as the checks of its name and its fields
// see it.
type entry struct {
	kind, name string
	// required are the fields it must have beside its name.
	required []field
}

type field struct{ name, value string }

// String names the entry in an error, such as "span attempt".
func (e entry) String() string {
	return strings.TrimSpace(e.kind + " " + e.name)
}

func (l spanList) entries() []entry {
	var entries []entry
	for _, s := range l.Spans {
		entries = append(entries, entry{"span", s.Name, []field{
			{"to", strings.Join(s.To, "")}, {"starts", s.Starts}, {"ends", s.Ends},
			{"meaning", s.Meaning}, {"missing", s.Missing},
		}})
	}
	for _, a := range l.Attributes {
		entries = append(entries, entry{"attribute", a.Name, []field{
			{"to", strings.Join(slices.Concat(a.To.Worker, a.To.Tenant), "")}, {"type", a.Type},
			{"meaning", a.Meaning}, {"missing", a.Missing},
		}})
	}
	for _, e := range l.Events {
		entries = append(entries, entry{"event", e.Name, []field{
			{"meaning", e.Meaning}, {"missing", e.Missing},
		}})
	}
	for _, m := range l.Metrics {
		entries = append(entries, entry{"metric", m.Name, []field{
			{"instrument", m.Instrument}, {"type", m.Type}, {"unit", m.Unit},
			{"meaning", m.Meaning}, {"missing", m.Missing},
		}})
	}
	for _, r := range l.Port {
		entries = append(entries, entry{"port rule", r.Name, []field{{"meaning", r.Meaning}}})
	}
	return entries
}

// emptyFields returns an error for each field an entry must have and leaves
// out.
func (l spanList) emptyFields() []error {
	var empty []error
	for _, e := range l.entries() {
		for _, f := range append([]field{{"name", e.name}}, e.required...) {
			if f.value == "" {
				empty = append(empty, fmt.Errorf("%s has no %s", e, f.name))
			}
		}
	}
	return empty
}

// textNames are the names OpenTelemetry gives to text, and what each holds.
// One that ends with a dot stands for every name that starts with it.
var textNames = []struct{ name, holds string }{
	{"db.query.text", "the query's SQL text"},
	{"db.query.summary", "a piece of the query's SQL text"},
	{"db.query.parameter.", "a value of the query"},
	{"db.statement", "the query's SQL text"},
	{"error.message", "a printed message"},
	{"exception.message", "a printed message"},
	{"exception.stacktrace", "a printed message"},
}

// namesOfText returns an error for each entry that has one of textNames.
func (l spanList) namesOfText() []error {
	var refused []error
	for _, e := range l.entries() {
		for _, text := range textNames {
			if e.name == text.name || strings.HasSuffix(text.name, ".") && strings.HasPrefix(e.name, text.name) {
				refused = append(refused, fmt.Errorf("%s holds %s, and node telemetry never carries SQL text or a printed message", e, text.holds))
			}
		}
	}
	return refused
}

// The two receivers of node telemetry.
const (
	worker = "worker"
	tenant = "tenant"
)

// Where an attribute can be besides on spans and events the list names.
const (
	everySpan = "every span"
	resource  = "resource"
)

// inForm finds the attributes the form of a span's name is made of.
var inForm = regexp.MustCompile(`\{([^}]*)\}`)

// unknownReferences returns an error for each entry that names something the
// list does not have: an attribute on a span or an event its receiver does not
// get, a span to a receiver there is not, or a span whose name is made of an
// attribute there is not.
func (l spanList) unknownReferences() []error {
	var unknown []error
	carriers := map[string][]string{worker: {everySpan, resource}, tenant: {everySpan, resource}}
	for _, s := range l.Spans {
		for _, receiver := range s.To {
			if receiver != worker && receiver != tenant {
				unknown = append(unknown, fmt.Errorf("span %s goes to %s, which is neither %s nor %s", s.Name, receiver, worker, tenant))
			}
			carriers[receiver] = append(carriers[receiver], s.Name)
		}
	}
	for _, e := range l.Events {
		carriers[worker] = append(carriers[worker], e.Name)
	}
	attributes := map[string]bool{}
	for _, a := range l.Attributes {
		attributes[a.Name] = true
		for receiver, on := range map[string][]string{worker: a.To.Worker, tenant: a.To.Tenant} {
			for _, carrier := range on {
				if !slices.Contains(carriers[receiver], carrier) {
					unknown = append(unknown, fmt.Errorf("attribute %s goes to the %s on %s, which the %s does not get", a.Name, receiver, carrier, receiver))
				}
			}
		}
	}
	for _, s := range l.Spans {
		for _, part := range inForm.FindAllStringSubmatch(s.Form, -1) {
			if !attributes[part[1]] {
				unknown = append(unknown, fmt.Errorf("span %s: its form names %s, which is no attribute of the list", s.Name, part[1]))
			}
		}
	}
	return unknown
}

const goFile = `// Code generated by gen-node-telemetry. DO NOT EDIT.
// Source: pkg/nodetelemetry/spans.yaml

package nodetelemetry

// The spans.
const (
{{- range .Spans }}
{{- $times := printf "It starts when %s and ends when %s." .Starts .Ends }}
{{- if .Form }}
	// The {{ .Name }} span has no constant, its name has a form: {{ .Form }}. {{ .Meaning }} {{ $times }} Missing: {{ .Missing }}
{{- else }}
	// {{ goName "Span" .Name }} — {{ .Meaning }} {{ $times }} Missing: {{ .Missing }}
	{{ goName "Span" .Name }} = {{ literal .Name }}
{{- end }}
{{- end }}
)

// The attributes.
const (
{{- range .Attributes }}
	// {{ goName "Attr" .Name }} ({{ .Type }}{{ with .Unit }}, {{ . }}{{ end }}) — {{ .Meaning }} Missing: {{ .Missing }}
	{{ goName "Attr" .Name }} = {{ literal .Name }}
{{- end }}
)
{{- range $attribute := .Attributes }}
{{- if .Values }}

// The values of {{ .Name }}.
const (
{{- range .Values }}
	{{ goName $attribute.Name . }} = {{ literal . }}
{{- end }}
)

// {{ goName .Name "Values" }} is every value {{ .Name }} can have.
var {{ goName .Name "Values" }} = []string{
{{- range .Values }}
	{{ goName $attribute.Name . }},
{{- end }}
}
{{- end }}
{{- end }}

// The events.
const (
{{- range .Events }}
	// {{ goName "Event" .Name }} — {{ .Meaning }} Missing: {{ .Missing }}
	{{ goName "Event" .Name }} = {{ literal .Name }}
{{- end }}
)

// The metrics.
const (
{{- range .Metrics }}
	// {{ goName "Metric" .Name }} ({{ .Instrument }}, {{ .Type }}, {{ .Unit }}) — {{ .Meaning }} Missing: {{ .Missing }}
	{{ goName "Metric" .Name }} = {{ literal .Name }}
{{- end }}
)

// The telemetry port. Its rules that have no value are in the list alone.
const (
{{- range .Port }}
{{- if ne .Value nil }}
	// {{ goName "Port" .Name }} — {{ .Meaning }}
	{{ goName "Port" .Name }} = {{ literal .Value }}
{{- end }}
{{- end }}
)
`

var goTemplate = template.Must(template.New("names").Funcs(template.FuncMap{
	"goName":  goName,
	"literal": func(v any) string { return fmt.Sprintf("%#v", v) },
}).Parse(goFile))

func render(list spanList) ([]byte, error) {
	var b strings.Builder
	if err := goTemplate.Execute(&b, list); err != nil {
		return nil, err
	}
	return format.Source([]byte(b.String()))
}

// initialisms are the words a Go name writes in capitals.
var initialisms = map[string]bool{"cpu": true, "db": true, "id": true, "k8s": true}

// goName is the Go name of parts, such as "Attr" and "continuo.run.id": every
// word of theirs with a capital, without the "continuo." a name of continuo's
// own starts with.
func goName(parts ...string) string {
	var b strings.Builder
	for _, part := range parts {
		words := strings.FieldsFunc(strings.TrimPrefix(part, "continuo."), func(r rune) bool { return strings.ContainsRune(". _", r) })
		for _, word := range words {
			word = strings.ToLower(word)
			if initialisms[word] {
				b.WriteString(strings.ToUpper(word))
			} else {
				b.WriteString(strings.ToUpper(word[:1]) + word[1:])
			}
		}
	}
	return b.String()
}
