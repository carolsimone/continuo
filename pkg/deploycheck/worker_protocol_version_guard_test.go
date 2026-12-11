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

// workerContext is the word that ties a mention to the worker protocol, in any
// form ("worker", "workers", workerprotocol, WORKER_ID); a mention whose line,
// or the line before it, holds none names another protocol's version.
var workerContext = regexp.MustCompile(`(?i)worker`)

// anotherProtocolName is the name of another protocol written right before a
// mention's "protocol", such as HTTP, TLS or gRPC: an acronym of capitals.
var anotherProtocolName = regexp.MustCompile(`(?:^|[^\pL\pN])(?:[A-Z][A-Z0-9]+|gRPC)[\t \p{Zs}]*$`)

// markedCurrent is what follows a mention that states the current version:
// ", the current version" or "(`pkg/workerprotocol.ProtocolVersion`)".
var markedCurrent = regexp.MustCompile("^[\\t \\p{Zs}]*[,(][\\t \\p{Zs}]*(?:the current version|`?pkg/workerprotocol\\.ProtocolVersion)")

// namedVersion is a worker protocol version a text names, the line its
// mention starts on, and whether the mention states it as the current one.
type namedVersion struct {
	line    int
	version string
	current bool
}

// workerProtocolVersionsNamed returns each worker protocol version text names,
// in order. It leaves out a dotted number, which names another protocol's
// version, a mention with no worker in its line or the line before, and one
// whose "protocol" follows another protocol's name.
func workerProtocolVersionsNamed(text string) []namedVersion {
	lines := strings.Split(text, "\n")
	var named []namedVersion
	for _, m := range workerProtocolVersionNamed.FindAllStringSubmatchIndex(text, -1) {
		version, byWord := "", m[2] >= 0
		for g := 2; g+1 < len(m); g += 2 {
			if m[g] >= 0 {
				version = text[m[g]:m[g+1]]
				break
			}
		}
		if strings.Contains(version, ".") {
			continue
		}
		if byWord && anotherProtocolName.MatchString(text[strings.LastIndexByte(text[:m[0]], '\n')+1:m[0]]) {
			continue
		}
		first, last := strings.Count(text[:m[0]], "\n"), strings.Count(text[:m[1]], "\n")
		if !workerContext.MatchString(strings.Join(lines[max(first-1, 0):last+1], "\n")) {
			continue
		}
		named = append(named, namedVersion{line: first + 1, version: version, current: markedCurrent.MatchString(text[m[1]:])})
	}
	return named
}

// protocolFindingKind is what a protocolVersionFinding reports.
type protocolFindingKind int

const (
	// namedOutsideHome is a worker protocol version a document other than
	// workerProtocolHome names.
	namedOutsideHome protocolFindingKind = iota
	// homeStatesAnotherCurrent is a mention of workerProtocolHome that states
	// a version other than pkg/workerprotocol.ProtocolVersion as the current one.
	homeStatesAnotherCurrent
	// homeStatesNoCurrent is a workerProtocolHome that states no version as
	// the current one.
	homeStatesNoCurrent
)

// protocolVersionFinding is one finding of the guard: Version is the version
// a mention names, or, for homeStatesNoCurrent, the current one; Want is the
// current one.
type protocolVersionFinding struct {
	Kind    protocolFindingKind
	File    string
	Line    int
	Version string
	Want    string
}

func (f protocolVersionFinding) String() string {
	switch f.Kind {
	case homeStatesAnotherCurrent:
		return fmt.Sprintf("%s:%d: states protocol %s as the current version; pkg/workerprotocol.ProtocolVersion is %s",
			f.File, f.Line, f.Version, f.Want)
	case homeStatesNoCurrent:
		return fmt.Sprintf("%s: states no %q as the current version; write %q or %q right after it",
			f.File, "protocol "+f.Want, ", the current version", "(pkg/workerprotocol.ProtocolVersion)")
	default:
		return fmt.Sprintf("%s:%d: names worker protocol %s; state the worker protocol's versions only in %s and link to it",
			f.File, f.Line, f.Version, workerProtocolHome)
	}
}

// checkWorkerProtocolVersion returns every line of a tracked Markdown file
// under root, other than workerProtocolHome, on which a mention of a worker
// protocol version starts, with the first version named there, in file and
// line order. It then checks workerProtocolHome: every mention that states a
// version as the current one must name current, and one must. A changelog
// (releasedSectionFiles) is left out: each of its entries records the version
// a change moved to.
func checkWorkerProtocolVersion(root string, current uint32) ([]protocolVersionFinding, error) {
	files, err := trackedFiles(root)
	if err != nil {
		return nil, err
	}
	want := strconv.FormatUint(uint64(current), 10)
	homeStatesCurrent := false
	var findings, homeFindings []protocolVersionFinding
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
			switch {
			case f == workerProtocolHome && n.current && n.version == want:
				homeStatesCurrent = true
			case f == workerProtocolHome && n.current:
				homeFindings = append(homeFindings, protocolVersionFinding{Kind: homeStatesAnotherCurrent, File: f, Line: n.line,
					Version: n.version, Want: want})
			case f != workerProtocolHome && n.line != reported:
				findings = append(findings, protocolVersionFinding{Kind: namedOutsideHome, File: f, Line: n.line, Version: n.version})
				reported = n.line
			}
		}
	}
	findings = append(findings, homeFindings...)
	if !homeStatesCurrent && len(homeFindings) == 0 {
		findings = append(findings, protocolVersionFinding{Kind: homeStatesNoCurrent, File: workerProtocolHome, Want: want})
	}
	return findings, nil
}
