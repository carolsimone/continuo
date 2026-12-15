// Package imageref reads image references and the repositories the worker
// allows them from, the way a container runtime reads a reference: the
// registry host and the path on it. The worker's rules and the customer's
// policy file both match an image to a repository with it.
package imageref

import (
	"regexp"
	"strings"
)

// Ref is the repository of an image reference, read the way a container
// runtime reads it: the registry host (with its port) and the path on it.
type Ref struct {
	host, path string
}

var (
	// pathComponent is one component of a repository path, as the
	// distribution reference grammar spells it.
	pathComponent = regexp.MustCompile(`^[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*$`)
	// hostPart is a registry host with an optional port.
	hostPart = regexp.MustCompile(`^(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?)*(?::[0-9]+)?$`)
	// tagPart is a tag.
	tagPart = regexp.MustCompile(`^[\w][\w.-]{0,127}$`)
	// SHA256Digest is the only digest the worker accepts.
	SHA256Digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// dockerHub is the registry a name with no registry host lies on, and
// dockerHubLibrary the namespace of its single-word names.
const (
	dockerHub        = "docker.io"
	dockerHubLibrary = "library"
)

// Parse reads the repository of ref, host/path[:tag][@digest]; the digest
// is the caller's to read (SHA256Digest). A first component that holds a '.' or a ':', or is
// "localhost" in any case, is the registry host; otherwise
// the name lies on Docker Hub, under library/ when it is a single word, and
// index.docker.io is docker.io. It reports false for a reference that does not
// follow the grammar.
func Parse(ref string) (Ref, bool) {
	name, _, _ := strings.Cut(ref, "@")
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		if !tagPart.MatchString(name[i+1:]) {
			return Ref{}, false
		}
		name = name[:i]
	}
	host, path, ok := splitHost(name, true)
	if !ok {
		return Ref{}, false
	}
	return Ref{host: host, path: path}, true
}

// ParseRepository reads an allowed repository: a registry host, or a host and
// a path, or a Docker Hub namespace with no host ("acme" is docker.io/acme).
// Unlike an image name, a single word is a namespace, not a library image. It
// reports false for an entry that does not follow the grammar.
func ParseRepository(entry string) (Ref, bool) {
	entry = strings.TrimSuffix(entry, "/")
	if hostPart.MatchString(entry) && isHost(entry) {
		return Ref{host: normalHost(entry)}, true
	}
	host, path, ok := splitHost(entry, false)
	if !ok {
		return Ref{}, false
	}
	return Ref{host: host, path: path}, true
}

// ValidRepository reports whether entry is a repository the worker can allow
// images from (WORKER_ALLOWED_IMAGES, an image of the policy file): a registry host, a host and a path, or a Docker Hub namespace, with no
// scheme, tag or digest.
func ValidRepository(entry string) bool {
	_, ok := ParseRepository(entry)
	return ok
}

// splitHost splits name into its registry host and its repository path;
// library puts a single-word Docker Hub name under library/.
func splitHost(name string, library bool) (string, string, bool) {
	host, path := dockerHub, name
	if first, rest, found := strings.Cut(name, "/"); found && isHost(first) {
		if !hostPart.MatchString(first) {
			return "", "", false
		}
		host, path = normalHost(first), rest
	}
	if path == "" {
		return "", "", false
	}
	for c := range strings.SplitSeq(path, "/") {
		if !pathComponent.MatchString(c) {
			return "", "", false
		}
	}
	if library && host == dockerHub && !strings.Contains(path, "/") {
		path = dockerHubLibrary + "/" + path
	}
	return host, path, true
}

// isHost reports whether the first component of a name is a registry host.
func isHost(component string) bool {
	return strings.ContainsAny(component, ".:") || strings.EqualFold(component, "localhost")
}

// normalHost is host as one registry is named: in lower case, as a host name
// matches in any case, and index.docker.io is docker.io.
func normalHost(host string) string {
	host = strings.ToLower(host)
	if host == "index.docker.io" {
		return dockerHub
	}
	return host
}

// Under reports whether the image ref lies under the allowed repository
// allowed: on the same host and port, and in its path or below it, at a path
// boundary.
func (r Ref) Under(allowed Ref) bool {
	if r.host != allowed.host {
		return false
	}
	return allowed.path == "" || r.path == allowed.path || strings.HasPrefix(r.path, allowed.path+"/")
}

// String is the repository as one name: the host and the path, joined by a
// "/", or the host alone for a whole registry.
func (r Ref) String() string {
	if r.path == "" {
		return r.host
	}
	return r.host + "/" + r.path
}
