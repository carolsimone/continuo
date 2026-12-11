package deploycheck

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// workerProtocolHome is the one document that names the worker protocol's
// versions: the current one, which a worker's Hello must list on
// execution-controller's worker port, and what a worker of each older one
// lacks, which is why the port refuses it. Every other document links to it
// rather than naming a version, so raising the version changes one file.
const workerProtocolHome = "docs/arch/components/execution-controller.md"

// mentionGap is the space before a version's number: spaces, tabs and other
// space separators (a no-break space among them), with at most one line
// break, so a mention a hard-wrapped paragraph splits is found, while a
// number that opens the next paragraph is not.
const mentionGap = `[\t \p{Zs}]*(?:\n[\t \p{Zs}]*)?`

// wordGap is the space between two words of a mention: like mentionGap, but
// never empty.
const wordGap = `(?:[\t \p{Zs}]+(?:\n[\t \p{Zs}]*)?|\n[\t \p{Zs}]*)`

// workerProtocolVersionNamed matches a worker protocol version named by its
// number: "protocol 8", "Protocol 8 (", "protocol version 8", "the protocol's
// version 8", "protocol v8", "protocol (8)" and "version 8 of the worker
// protocol". The submatch that took part holds the number, dotted when the
// mention names another protocol's version, such as TLS protocol 1.3.
var workerProtocolVersionNamed = regexp.MustCompile(`(?i)` +
	`\bprotocols?(?:['’]s)?(?:` + wordGap + `version)?` + mentionGap + `\(?[\t \p{Zs}]*v?([0-9]+(?:\.[0-9]+)*)\b` +
	`|\bversion` + wordGap + `v?([0-9]+(?:\.[0-9]+)*)` + wordGap + `of` + wordGap + `the` + wordGap + `worker` + wordGap + `protocol\b`)

// namedVersion is a worker protocol version a text names, and the line its
// mention starts on.
type namedVersion struct {
	line    int
	version string
}

// workerProtocolVersionsNamed returns each worker protocol version text names,
// in order, leaving out a dotted number, which names another protocol's
// version.
func workerProtocolVersionsNamed(text string) []namedVersion {
	var named []namedVersion
	for _, m := range workerProtocolVersionNamed.FindAllStringSubmatchIndex(text, -1) {
		version := ""
		for g := 2; g+1 < len(m); g += 2 {
			if m[g] >= 0 {
				version = text[m[g]:m[g+1]]
				break
			}
		}
		if strings.Contains(version, ".") {
			continue
		}
		named = append(named, namedVersion{line: strings.Count(text[:m[0]], "\n") + 1, version: version})
	}
	return named
}

// protocolVersionFinding is a line of a document other than
// workerProtocolHome that names a worker protocol version, or, with
// HomeLacksCurrent, the current version workerProtocolHome does not name.
type protocolVersionFinding struct {
	File             string
	Line             int
	Version          string
	HomeLacksCurrent bool
}

func (f protocolVersionFinding) String() string {
	if f.HomeLacksCurrent {
		return fmt.Sprintf("%s: names no %q; state the worker protocol's current version (pkg/workerprotocol.ProtocolVersion) in this file",
			f.File, "protocol "+f.Version)
	}
	return fmt.Sprintf("%s:%d: names worker protocol %s; state the worker protocol's versions only in %s and link to it",
		f.File, f.Line, f.Version, workerProtocolHome)
}

// checkWorkerProtocolVersion returns every line of a tracked Markdown file
// under root, other than workerProtocolHome, on which a mention of a worker
// protocol version starts, with the first version named there, in file and
// line order, then a finding when workerProtocolHome does not name current.
// A changelog (releasedSectionFiles) is left out: each of its entries records
// the version a change moved to.
func checkWorkerProtocolVersion(root string, current uint32) ([]protocolVersionFinding, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	want := strconv.FormatUint(uint64(current), 10)
	homeNamesCurrent := false
	var findings []protocolVersionFinding
	for _, f := range files {
		if path.Ext(f) != ".md" || releasedSectionFiles[f] {
			continue
		}
		content, ok, err := readTrackedFile(root, f)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		reported := 0
		for _, n := range workerProtocolVersionsNamed(string(content)) {
			if f == workerProtocolHome {
				homeNamesCurrent = homeNamesCurrent || n.version == want
				continue
			}
			if n.line != reported {
				findings = append(findings, protocolVersionFinding{File: f, Line: n.line, Version: n.version})
				reported = n.line
			}
		}
	}
	if !homeNamesCurrent {
		findings = append(findings, protocolVersionFinding{File: workerProtocolHome, Version: want, HomeLacksCurrent: true})
	}
	return findings, nil
}
