package rules

import (
	"regexp"
	"strings"
)

// imageRef is the repository of an image reference, read the way a container
// runtime reads it: the registry host (with its port) and the path on it.
type imageRef struct {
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
	// sha256Digest is the only digest the worker accepts.
	sha256Digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// dockerHub is the registry a name with no registry host lies on, and
// dockerHubLibrary the namespace of its single-word names.
const (
	dockerHub        = "docker.io"
	dockerHubLibrary = "library"
)

// parseImage reads the repository of ref, host/path[:tag][@digest]; Check
// reads the digest. A first component that holds a '.' or a ':', or is
// "localhost" in any case, is the registry host; otherwise
// the name lies on Docker Hub, under library/ when it is a single word, and
// index.docker.io is docker.io. It reports false for a reference that does not
// follow the grammar.
func parseImage(ref string) (imageRef, bool) {
	name, _, _ := strings.Cut(ref, "@")
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		if !tagPart.MatchString(name[i+1:]) {
			return imageRef{}, false
		}
		name = name[:i]
	}
	host, path, ok := splitHost(name, true)
	if !ok {
		return imageRef{}, false
	}
	return imageRef{host: host, path: path}, true
}

// parseRepository reads an allowed repository: a registry host, or a host and
// a path, or a Docker Hub namespace with no host ("acme" is docker.io/acme).
// Unlike an image name, a single word is a namespace, not a library image. It
// reports false for an entry that does not follow the grammar.
func parseRepository(entry string) (imageRef, bool) {
	entry = strings.TrimSuffix(entry, "/")
	if hostPart.MatchString(entry) && isHost(entry) {
		return imageRef{host: normalHost(entry)}, true
	}
	host, path, ok := splitHost(entry, false)
	if !ok {
		return imageRef{}, false
	}
	return imageRef{host: host, path: path}, true
}

// ValidRepository reports whether entry is a repository AllowedImages can
// hold: a registry host, a host and a path, or a Docker Hub namespace, with no
// scheme, tag or digest.
func ValidRepository(entry string) bool {
	_, ok := parseRepository(entry)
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

// under reports whether the image ref lies under the allowed repository
// allowed: on the same host and port, and in its path or below it, at a path
// boundary.
func (r imageRef) under(allowed imageRef) bool {
	if r.host != allowed.host {
		return false
	}
	return allowed.path == "" || r.path == allowed.path || strings.HasPrefix(r.path, allowed.path+"/")
}
