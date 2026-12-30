package deploycheck

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// workerChartSharedValues maps each value of deploy/continuo-worker that the
// chart continuo also has to its path there: the same setting under the same
// name, but for the Job ServiceAccount and the finished-Job TTL, which the
// chart continuo keeps in its execution block. A path names the value and
// everything below it.
var workerChartSharedValues = map[string]string{
	"nameOverride":                         "nameOverride",
	"fullnameOverride":                     "fullnameOverride",
	"continuo-lib":                         "continuo-lib",
	"imagePullSecrets":                     "imagePullSecrets",
	"global.imageRegistry":                 "global.imageRegistry",
	"global.imageRepositoryPrefix":         "global.imageRepositoryPrefix",
	"global.imageTag":                      "global.imageTag",
	"global.imagePullPolicy":               "global.imagePullPolicy",
	"global.logLevel":                      "global.logLevel",
	"global.teamImagePrefix":               "global.teamImagePrefix",
	"global.terminationGracePeriodSeconds": "global.terminationGracePeriodSeconds",
	"validation.engine":                    "validation.engine",
	"validation.imageTag":                  "validation.imageTag",
	"networkPolicy":                        "networkPolicy",
	"metrics":                              "metrics",
	"worker.id":                            "worker.id",
	"worker.jobCapacity":                   "worker.jobCapacity",
	"worker.kubeClientQPS":                 "worker.kubeClientQPS",
	"worker.kubeClientBurst":               "worker.kubeClientBurst",
	"worker.resources":                     "worker.resources",
	"worker.jobSizes":                      "worker.jobSizes",
	"worker.projectJobSizes":               "worker.projectJobSizes",
	"worker.maxJobSize":                    "worker.maxJobSize",
	"worker.files":                         "worker.files",
	"worker.recipes":                       "worker.recipes",
	"worker.maskPatterns":                  "worker.maskPatterns",
	"worker.secretRoles":                   "worker.secretRoles",
	"worker.policy":                        "worker.policy",
	"worker.admissionPolicy":               "worker.admissionPolicy",
	"worker.paused":                        "worker.paused",
	"worker.proxy":                         "worker.proxy",
	"worker.logBucket":                     "worker.logBucket",
	"worker.nodeTelemetryExport":           "worker.nodeTelemetryExport",
	"worker.registration.existingSecret":   "worker.registration.existingSecret",
	"worker.jobServiceAccount":             "execution.jobServiceAccount",
	"worker.jobTTLMinutes":                 "execution.jobTTLMinutes",
}

// workerChartOwnValues are the values of deploy/continuo-worker that the chart
// continuo has no counterpart of: the worker's connection to a control plane
// outside its cluster, and its registration token and certificate authority,
// which the chart continuo generates.
var workerChartOwnValues = []string{
	"worker.executionController.address",
	"worker.executionController.serverName",
	"worker.registration.token",
	"worker.registration.caCert",
}

// A value the chart of the worker alone shares with the chart continuo holds
// the same JSON schema in both values.schema.json files, descriptions aside,
// and the same default in both values.yaml files, so a range, pattern or
// default cannot drift between the worker an operator installs beside the
// control plane and the one a customer installs alone. Every other value of
// the worker's chart is one it alone has.
func TestTheWorkerChartsSharedValuesHaveTheMainChartsSchema(t *testing.T) {
	workerSchema := loadSchema(t, "deploy", "continuo-worker", "values.schema.json")
	mainSchema := loadSchema(t, "deploy", "continuo", "values.schema.json")
	workerValues := loadValues(t, "deploy", "continuo-worker", "values.yaml")
	mainValues := loadValues(t, "deploy", "continuo", "values.yaml")

	for workerPath, mainPath := range workerChartSharedValues {
		w, ok := schemaAt(workerSchema, workerPath)
		if !ok {
			t.Errorf("deploy/continuo-worker/values.schema.json has no %s", workerPath)
			continue
		}
		m, ok := schemaAt(mainSchema, mainPath)
		if !ok {
			t.Errorf("deploy/continuo/values.schema.json has no %s", mainPath)
			continue
		}
		if !reflect.DeepEqual(withoutDescriptions(w), withoutDescriptions(m)) {
			t.Errorf("%s of deploy/continuo-worker/values.schema.json is not %s of deploy/continuo/values.schema.json:\n  continuo-worker: %s\n  continuo:        %s",
				workerPath, mainPath, compactJSON(withoutDescriptions(w)), compactJSON(withoutDescriptions(m)))
		}
		wd, wok := valueAt(workerValues, workerPath)
		md, mok := valueAt(mainValues, mainPath)
		if wok != mok || !reflect.DeepEqual(wd, md) {
			t.Errorf("the default of %s in deploy/continuo-worker/values.yaml is %s, and of %s in deploy/continuo/values.yaml %s",
				workerPath, compactJSON(wd), mainPath, compactJSON(md))
		}
	}

	known := append([]string{}, workerChartOwnValues...)
	for p := range workerChartSharedValues {
		known = append(known, p)
	}
	for _, leaf := range schemaLeaves(workerSchema, "") {
		if !coveredBy(leaf, known) {
			t.Errorf("deploy/continuo-worker/values.schema.json has %s, which is neither a value the chart continuo shares (workerChartSharedValues) nor one of the worker's chart alone (workerChartOwnValues)", leaf)
		}
	}
}

// loadSchema reads a values.schema.json with every $ref to its definitions
// written out in place.
func loadSchema(t *testing.T, rel ...string) map[string]any {
	t.Helper()
	var s map[string]any
	if err := json.Unmarshal([]byte(readRepoFile(t, rel...)), &s); err != nil {
		t.Fatalf("parse %s: %v", strings.Join(rel, "/"), err)
	}
	defs, _ := s["definitions"].(map[string]any)
	resolved, _ := resolveRefs(s, defs, 0).(map[string]any)
	delete(resolved, "definitions")
	return resolved
}

func resolveRefs(v any, defs map[string]any, depth int) any {
	if depth > 32 {
		return v
	}
	switch x := v.(type) {
	case map[string]any:
		if ref, ok := x["$ref"].(string); ok && strings.HasPrefix(ref, "#/definitions/") {
			merged := map[string]any{}
			if def, ok := defs[strings.TrimPrefix(ref, "#/definitions/")].(map[string]any); ok {
				for k, dv := range def {
					merged[k] = dv
				}
			}
			for k, xv := range x {
				if k != "$ref" {
					merged[k] = xv
				}
			}
			return resolveRefs(merged, defs, depth+1)
		}
		out := map[string]any{}
		for k, xv := range x {
			out[k] = resolveRefs(xv, defs, depth+1)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, xv := range x {
			out[i] = resolveRefs(xv, defs, depth+1)
		}
		return out
	}
	return v
}

// schemaAt returns the schema of the value at a dotted path.
func schemaAt(schema map[string]any, path string) (map[string]any, bool) {
	cur := schema
	for _, part := range strings.Split(path, ".") {
		props, ok := cur["properties"].(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := props[part].(map[string]any)
		if !ok {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// schemaLeaves lists the dotted path of every value a schema declares whose
// schema declares no properties of its own.
func schemaLeaves(schema map[string]any, prefix string) []string {
	props, ok := schema["properties"].(map[string]any)
	if !ok || len(props) == 0 {
		return []string{prefix}
	}
	var out []string
	for name, sub := range props {
		path := name
		if prefix != "" {
			path = prefix + "." + name
		}
		if m, ok := sub.(map[string]any); ok {
			out = append(out, schemaLeaves(m, path)...)
		}
	}
	sort.Strings(out)
	return out
}

// coveredBy reports whether path is one of the paths, or lies below one.
func coveredBy(path string, paths []string) bool {
	for _, p := range paths {
		if path == p || strings.HasPrefix(path, p+".") {
			return true
		}
	}
	return false
}

func withoutDescriptions(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, xv := range x {
			if k == "description" {
				continue
			}
			out[k] = withoutDescriptions(xv)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, xv := range x {
			out[i] = withoutDescriptions(xv)
		}
		return out
	}
	return v
}

func loadValues(t *testing.T, rel ...string) map[string]any {
	t.Helper()
	var v map[string]any
	if err := yaml.Unmarshal([]byte(readRepoFile(t, rel...)), &v); err != nil {
		t.Fatalf("parse %s: %v", strings.Join(rel, "/"), err)
	}
	return v
}

// valueAt returns the value at a dotted path of a values file.
func valueAt(values map[string]any, path string) (any, bool) {
	var cur any = values
	for _, part := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[part]; !ok {
			return nil, false
		}
	}
	return cur, true
}

func compactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "?"
	}
	return string(b)
}
