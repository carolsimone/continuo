package checks

import (
	"fmt"
	"strings"
)

// Access is one thing the worker does in its namespace through the Kubernetes
// API: a verb on a resource of an API group (empty for the core group), on
// one object when Name is set.
type Access struct {
	Verb        string
	Group       string
	Resource    string
	Subresource string
	Name        string
}

// String is the access as a person reads it: "create jobs", "get pods/log",
// "update secret worker-identity".
func (a Access) String() string {
	what := a.Resource
	if a.Subresource != "" {
		what += "/" + a.Subresource
	}
	if a.Name != "" {
		what = strings.TrimSuffix(what, "s") + " " + a.Name
	}
	return a.Verb + " " + what
}

// Objects are the objects the worker reaches by name in its namespace.
type Objects struct {
	IdentitySecret     string
	RegistrationSecret string
	PolicyConfigMap    string
	SettingsConfigMap  string
}

// Needed are the accesses the worker needs in its namespace: the Jobs it runs
// (create, get, list, watch, patch for its notes and adoptions, delete),
// their pods and the pods' logs, its identity Secret (get, update), its
// registration Secret (get), its policy and settings ConfigMaps (get, list,
// watch) and the namespace's ResourceQuotas (list), which the quota check
// reads.
func Needed(o Objects) []Access {
	var out []Access
	for _, v := range []string{"create", "get", "list", "watch", "patch", "delete"} {
		out = append(out, Access{Verb: v, Group: "batch", Resource: "jobs"})
	}
	for _, v := range []string{"get", "list", "watch"} {
		out = append(out, Access{Verb: v, Resource: "pods"})
	}
	out = append(out, Access{Verb: "get", Resource: "pods", Subresource: "log"},
		Access{Verb: "get", Resource: "secrets", Name: o.IdentitySecret},
		Access{Verb: "update", Resource: "secrets", Name: o.IdentitySecret},
		Access{Verb: "get", Resource: "secrets", Name: o.RegistrationSecret})
	for _, name := range []string{o.PolicyConfigMap, o.SettingsConfigMap} {
		for _, v := range []string{"get", "list", "watch"} {
			out = append(out, Access{Verb: v, Resource: "configmaps", Name: name})
		}
	}
	return append(out, Access{Verb: "list", Resource: "resourcequotas"})
}

// PermissionsProblem is why the permissions check failed, given which of
// needed Kubernetes allowed (allowed[i] answers needed[i]), or the empty text
// when every one is allowed: "cannot create jobs, delete jobs in namespace
// analytics".
func PermissionsProblem(namespace string, needed []Access, allowed []bool) string {
	var missing []string
	for i, a := range needed {
		if i >= len(allowed) || !allowed[i] {
			missing = append(missing, a.String())
		}
	}
	if len(missing) == 0 {
		return ""
	}
	return bounded(fmt.Sprintf("cannot %s in namespace %s", strings.Join(missing, ", "), namespace), maxProblemBytes)
}

// Quota is one limit of a ResourceQuota of the worker's namespace on a count
// the worker's Jobs add to: pods (the resource "pods" or "count/pods") or
// Jobs ("count/jobs.batch").
type Quota struct {
	// Name is the ResourceQuota's name, Resource the limited resource.
	Name     string
	Resource string
	// Hard is the limit, Used what Kubernetes counts against it now, and Own
	// how much of Used the worker's own Jobs, or their pods, hold.
	Hard, Used, Own int64
}

// QuotaProblem is why the quota check failed, or the empty text when every
// limit of quotas leaves room for capacity of the worker's Jobs beside what
// other workloads use: "the ResourceQuota team allows 10 pods, and 3 are used
// by other workloads; the worker offers a Job capacity of 50".
func QuotaProblem(quotas []Quota, capacity uint32) string {
	var problems []string
	for _, q := range quotas {
		others := max(q.Used-q.Own, 0)
		if q.Hard-others >= int64(capacity) {
			continue
		}
		what := "pods"
		if q.Resource == "count/jobs.batch" {
			what = "Jobs"
		}
		problems = append(problems, fmt.Sprintf("the ResourceQuota %s allows %d %s, and %d are used by other workloads; the worker offers a Job capacity of %d",
			q.Name, q.Hard, what, others, capacity))
	}
	return bounded(strings.Join(problems, "; "), maxProblemBytes)
}
