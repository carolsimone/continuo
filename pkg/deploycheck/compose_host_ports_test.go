package deploycheck

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// Linux hands out ports in this range for outgoing connections, and kind binds
// its API server to one of them. A host port docker-compose.yml publishes in
// it can be held by one of those when compose starts the container, which then
// fails with "address already in use".
const (
	ephemeralPortLow  = 32768
	ephemeralPortHigh = 60999
)

// composePorts is the part of docker-compose.yml the host port check reads:
// each service's ports, in the short syntax ("[ip:]host:container[/proto]") or
// the long one (a mapping with `published`).
type composePorts struct {
	Services map[string]struct {
		Ports []yaml.Node `yaml:"ports"`
	} `yaml:"services"`
}

// composeVariable is a compose interpolation, ${NAME:-default} or ${NAME}.
var composeVariable = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::?-([^}]*))?\}`)

// interpolateDefaults replaces each ${NAME:-default} with its default. A
// variable with no default cannot be checked, so it is an error.
func interpolateDefaults(s string) (string, error) {
	var missing []string
	out := composeVariable.ReplaceAllStringFunc(s, func(m string) string {
		parts := composeVariable.FindStringSubmatch(m)
		if !strings.Contains(m, "-") {
			missing = append(missing, parts[1])
			return m
		}
		return parts[2]
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("%s has no default, so its host port cannot be checked", strings.Join(missing, ", "))
	}
	return out, nil
}

// hostPorts returns the host ports one ports entry publishes: none when it
// publishes the container port on a port Docker picks, every port of a range.
func hostPorts(entry yaml.Node) ([]int, error) {
	var published string
	switch entry.Kind {
	case yaml.ScalarNode:
		spec, err := interpolateDefaults(entry.Value)
		if err != nil {
			return nil, err
		}
		spec, _, _ = strings.Cut(spec, "/")
		fields := strings.Split(spec, ":")
		switch len(fields) {
		case 1:
			return nil, nil
		case 2:
			published = fields[0]
		default:
			published = fields[len(fields)-2]
		}
	case yaml.MappingNode:
		var long struct {
			Published string `yaml:"published"`
		}
		if err := entry.Decode(&long); err != nil {
			return nil, err
		}
		spec, err := interpolateDefaults(long.Published)
		if err != nil {
			return nil, err
		}
		published = spec
	default:
		return nil, fmt.Errorf("unexpected ports entry at line %d", entry.Line)
	}
	if published == "" {
		return nil, nil
	}
	lowText, highText, isRange := strings.Cut(published, "-")
	low, err := strconv.Atoi(lowText)
	if err != nil {
		return nil, fmt.Errorf("host port %q is not a number", published)
	}
	high := low
	if isRange {
		if high, err = strconv.Atoi(highText); err != nil {
			return nil, fmt.Errorf("host port range %q is not two numbers", published)
		}
	}
	ports := make([]int, 0, high-low+1)
	for p := low; p <= high; p++ {
		ports = append(ports, p)
	}
	return ports, nil
}

func TestComposeHostPortsAreOutsideTheEphemeralRange(t *testing.T) {
	var compose composePorts
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "docker-compose.yml")), &compose); err != nil {
		t.Fatalf("parse docker-compose.yml: %v", err)
	}
	checked := 0
	for name, svc := range compose.Services {
		for _, entry := range svc.Ports {
			ports, err := hostPorts(entry)
			if err != nil {
				t.Errorf("service %q, line %d: %v", name, entry.Line, err)
				continue
			}
			for _, p := range ports {
				checked++
				if p >= ephemeralPortLow && p <= ephemeralPortHigh {
					t.Errorf("service %q publishes host port %d (line %d), inside Linux's ephemeral range %d-%d: publish it below %d",
						name, p, entry.Line, ephemeralPortLow, ephemeralPortHigh, ephemeralPortLow)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("docker-compose.yml publishes no host port: the check read nothing")
	}
}

func TestHostPortsReadsEveryComposeSyntax(t *testing.T) {
	cases := []struct {
		entry string
		want  []int
	}{
		{`"8082:8082"`, []int{8082}},
		{`"20051:50051"`, []int{20051}},
		{`"127.0.0.1:5001:5000"`, []int{5001}},
		{`"9000:9000/tcp"`, []int{9000}},
		{`"${PG_HOST_PORT:-5432}:5432"`, []int{5432}},
		{`"${PORT-7000}:7000"`, []int{7000}},
		{`"50051"`, nil},
		{`"7000-7002:7000-7002"`, []int{7000, 7001, 7002}},
		{`{target: 50051, published: "50051"}`, []int{50051}},
		{`{target: 80}`, nil},
	}
	for _, c := range cases {
		var node yaml.Node
		if err := yaml.Unmarshal([]byte(c.entry), &node); err != nil {
			t.Fatalf("parse %s: %v", c.entry, err)
		}
		got, err := hostPorts(*node.Content[0])
		if err != nil {
			t.Errorf("hostPorts(%s): %v", c.entry, err)
			continue
		}
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("hostPorts(%s) = %v, want %v", c.entry, got, c.want)
		}
	}

	var node yaml.Node
	if err := yaml.Unmarshal([]byte(`"${PORT}:80"`), &node); err != nil {
		t.Fatal(err)
	}
	if _, err := hostPorts(*node.Content[0]); err == nil {
		t.Error("hostPorts accepted a variable with no default, whose host port cannot be checked")
	}
}

// publishedHostPorts returns, for each service of docker-compose.yml, the host
// ports it publishes.
func publishedHostPorts(t *testing.T) map[string][]int {
	t.Helper()
	var compose composePorts
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "docker-compose.yml")), &compose); err != nil {
		t.Fatalf("parse docker-compose.yml: %v", err)
	}
	out := map[string][]int{}
	for name, svc := range compose.Services {
		for _, entry := range svc.Ports {
			ports, err := hostPorts(entry)
			if err != nil {
				t.Fatalf("service %q, line %d: %v", name, entry.Line, err)
			}
			out[name] = append(out[name], ports...)
		}
	}
	return out
}

// The continuo CLI and the ui server default to reaching each component on
// localhost, at the host port docker-compose.yml publishes its gRPC port on.
// A default that names another port reaches nothing on a host that runs the
// stack.
func TestLocalClientDefaultsAreComposeHostPorts(t *testing.T) {
	published := publishedHostPorts(t)
	sources := []struct {
		file    string
		pattern string
		service map[string]string
	}{
		{
			file:    "cli/internal/config/config.go",
			pattern: `(default\w+Endpoint)\s*=\s*"localhost:(\d+)"`,
			service: map[string]string{
				"defaultRunControllerEndpoint":    "run-controller",
				"defaultCatalogEndpoint":          "catalog",
				"defaultDeadLetterEndpoint":       "dead-letter-controller",
				"defaultReleaseEndpoint":          "release-controller",
				"defaultExecutionEndpoint":        "execution-controller",
				"defaultAgentRemediationEndpoint": "agent-remediation",
			},
		},
		{
			file:    "ui/src/server/index.ts",
			pattern: `process\.env\.(\w+_GRPC_ADDR) \|\| 'localhost:(\d+)'`,
			service: map[string]string{
				"RUN_CONTROLLER_GRPC_ADDR":       "run-controller",
				"CATALOG_GRPC_ADDR":              "catalog",
				"AGENT_CHAT_GRPC_ADDR":           "agent-chat",
				"REMEDIATION_GRPC_ADDR":          "agent-remediation",
				"EXECUTION_CONTROLLER_GRPC_ADDR": "execution-controller",
			},
		},
	}
	for _, src := range sources {
		found := map[string]bool{}
		for _, m := range regexp.MustCompile(src.pattern).FindAllStringSubmatch(readRepoFile(t, src.file), -1) {
			name, port := m[1], m[2]
			found[name] = true
			service, ok := src.service[name]
			if !ok {
				t.Errorf("%s: default %s names no compose service in this test; add it", src.file, name)
				continue
			}
			p, _ := strconv.Atoi(port)
			if !slices.Contains(published[service], p) {
				t.Errorf("%s: %s defaults to localhost:%d, but docker-compose.yml publishes %s on host ports %v",
					src.file, name, p, service, published[service])
			}
		}
		for name := range src.service {
			if !found[name] {
				t.Errorf("%s: no default named %s found; the test no longer reads the file it checks", src.file, name)
			}
		}
	}
}
