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

// workerProtocolVersionNamed matches a worker protocol version named by its
// number, such as "protocol 8", "Protocol 8 (" or "protocol version 8"; its
// submatch is the number.
var workerProtocolVersionNamed = regexp.MustCompile(`(?i)\bprotocols?(?:\s+version)?\s+([0-9]+)\b`)

// protocolVersionFinding is a line of a document other than workerProtocolHome
// that names a worker protocol version, or, with no line, a workerProtocolHome
// that does not name the current version.
type protocolVersionFinding struct {
	File    string
	Line    int
	Version string
}

func (f protocolVersionFinding) String() string {
	if f.Line == 0 {
		return fmt.Sprintf("%s: names no %q; state the worker protocol's current version (pkg/workerprotocol.ProtocolVersion) in this file",
			f.File, "protocol "+f.Version)
	}
	return fmt.Sprintf("%s:%d: names worker protocol %s; state the worker protocol's versions only in %s and link to it",
		f.File, f.Line, f.Version, workerProtocolHome)
}

// checkWorkerProtocolVersion returns every line of a tracked Markdown file
// under root, other than workerProtocolHome, that names a worker protocol
// version, the first version it names, in file and line order, then a finding
// when workerProtocolHome does not name current. A changelog
// (releasedSectionFiles) is left out: each of its entries records the version
// a change moved to.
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
		for i, line := range strings.Split(string(content), "\n") {
			named := workerProtocolVersionNamed.FindAllStringSubmatch(line, -1)
			if len(named) == 0 {
				continue
			}
			if f != workerProtocolHome {
				findings = append(findings, protocolVersionFinding{File: f, Line: i + 1, Version: named[0][1]})
				continue
			}
			for _, m := range named {
				if m[1] == want {
					homeNamesCurrent = true
				}
			}
		}
	}
	if !homeNamesCurrent {
		findings = append(findings, protocolVersionFinding{File: workerProtocolHome, Version: want})
	}
	return findings, nil
}
