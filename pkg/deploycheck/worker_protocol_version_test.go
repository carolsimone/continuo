package deploycheck

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// currentTestVersion is the worker protocol version the guard's own cases
// treat as current.
const currentTestVersion = 8

// protocolHomeText states the current version, marked as the current one, and
// an older one, as the home file does.
const protocolHomeText = "# execution-controller\n" +
	"A worker's Hello must list protocol 8, the current version; a worker that speaks only protocol 7 delivers no log.\n"

// protocolFindingsFor runs the guard, with current as the current version,
// over a repository holding files and returns each finding as the line the
// test reports.
func protocolFindingsFor(t *testing.T, current uint32, files map[string]string) []string {
	t.Helper()
	found, err := checkWorkerProtocolVersion(trackedRepo(t, files), current)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, f := range found {
		lines = append(lines, f.String())
	}
	return lines
}

// protocolFindingsIn runs the guard with currentTestVersion as the current
// version.
func protocolFindingsIn(t *testing.T, files map[string]string) []string {
	t.Helper()
	return protocolFindingsFor(t, currentTestVersion, files)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AnotherFileNamingAVersionFailsNamingFileLineAndVersion(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/arch/03-sequence-flows.md": "# Flows\n" +
			"- A worker that speaks protocol 3 ignores a StopRun.\n" +
			"Protocol 8 (`pkg/workerprotocol.ProtocolVersion`) is current.\n",
		"worker/AGENTS.md": "# Notes\nThe worker says Hello with protocol version 8.\nIt keeps one line.\n",
	})
	assertFindings(t, got,
		`docs/arch/03-sequence-flows.md:2: names worker protocol 3; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/arch/03-sequence-flows.md:3: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`worker/AGENTS.md:2: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_TheCommonWaysOfWritingAVersionAreFound(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/notes.md": "# Notes\n" +
			"The worker speaks protocol v8.\n" +
			"The worker speaks protocol (8).\n" +
			"It speaks version 8 of the worker protocol.\n" +
			"The worker speaks protocol 8.\n" +
			"A worker that speaks the worker protocol\n" +
			"8 is current.\n" +
			"The worker speaks protocol\u00a08, a no-break space between.\n" +
			"It speaks the worker protocol's version 8.\n" +
			"Its API version 8 of the worker protocol is current.\n" +
			"A worker that speaks protocol 6 or protocol 7 is refused.\n",
	})
	assertFindings(t, got,
		`docs/notes.md:2: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:3: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:4: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:5: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:6: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:8: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:9: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:10: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/notes.md:11: names worker protocol 6; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AWordOnlyTheProtocolUsesTiesAMentionToIt(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/arch/03-sequence-flows.md": "# Flows\n" +
			"Protocol 3 ignores a StopRun.\n" +
			"\n" +
			"  W->>EC: Hello (protocol 8)\n",
	})
	assertFindings(t, got,
		`docs/arch/03-sequence-flows.md:2: names worker protocol 3; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`,
		`docs/arch/03-sequence-flows.md:4: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_GRPCIsTheWorkerProtocolsTransportNotAnotherProtocol(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome:  protocolHomeText,
		"docs/transport.md": "# Transport\nThe worker's gRPC protocol 8 is current.\n",
	})
	assertFindings(t, got,
		`docs/transport.md:2: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_TheWordWorkerOnTheLineBeforeCounts(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"deploy/notes.md":  "# Notes\nThe chart installs the worker, which speaks\nprotocol 8 to its controller.\n",
	})
	assertFindings(t, got,
		`deploy/notes.md:3: names worker protocol 8; state the worker protocol's versions only in docs/arch/components/execution-controller.md and link to it`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AnotherProtocolsNumberedVersionIsNoWorkerVersion(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/proxy.md": "# Proxy\n" +
			"The proxy speaks HTTP protocol version 2.\n" +
			"A vendor's agent speaks its own protocol 3.\n" +
			"The worker reaches the proxy over HTTP protocol version 2.\n" +
			"The worker reaches the proxy over HTTP\n" +
			"protocol version 2 too.\n",
	})
	assertFindings(t, got)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_ADottedVersionIsAnotherProtocols(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/tls.md":      "# TLS\nThe worker opens only TLS protocol 1.3, and its proxy may speak protocol 1.2.\n",
	})
	assertFindings(t, got)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_ANumberThatOpensTheNextParagraphIsNoVersion(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"docs/steps.md":    "# Steps\nThe worker connects over its protocol\n\n1. It registers.\n2. It says Hello.\n",
	})
	assertFindings(t, got)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_TheHomeMayNameEveryVersion(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText + "A worker that speaks only protocol 1, 2, 3, 4, 5 or 6 is refused too.\n",
	})
	assertFindings(t, got)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_TheHomeMayMarkTheCurrentVersionWithTheConstant(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: "# execution-controller\nThe first message must be Hello, listing protocol 8 (`pkg/workerprotocol.ProtocolVersion`).\n",
	})
	assertFindings(t, got)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AHomeThatStatesNoCurrentVersionFails(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: "# execution-controller\nA worker's Hello must list protocol 8.\n",
	})
	assertFindings(t, got,
		`docs/arch/components/execution-controller.md: no line that names Hello states "protocol 8" as the current version; write ", the current version" or "(pkg/workerprotocol.ProtocolVersion)" right after it there`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AHomeWhoseHelloLostItsMarkFails(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: "# execution-controller\n" +
			"The first message must be Hello, listing protocol 8.\n" +
			"Protocol 8 (`pkg/workerprotocol.ProtocolVersion`) carries the Run.\n",
	})
	assertFindings(t, got,
		`docs/arch/components/execution-controller.md: no line that names Hello states "protocol 8" as the current version; write ", the current version" or "(pkg/workerprotocol.ProtocolVersion)" right after it there`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_EveryMentionOfTheHomeIsTheWorkerProtocols(t *testing.T) {
	got := protocolFindingsFor(t, 9, map[string]string{
		workerProtocolHome: "# execution-controller\n" +
			"The first message must be Hello, listing protocol 9, the current version.\n" +
			"\n" +
			"Protocol 8, the current version, carries the Run.\n",
	})
	assertFindings(t, got,
		`docs/arch/components/execution-controller.md:4: states protocol 8 as the current version; pkg/workerprotocol.ProtocolVersion is 9`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_AHomeWhoseHelloStillNamesTheOldVersionFails(t *testing.T) {
	got := protocolFindingsFor(t, 9, map[string]string{
		workerProtocolHome: "# execution-controller\n" +
			"The tenant is the certificate's.\n" +
			"The first message must be Hello, listing protocol 8, the current version.\n" +
			"Protocol 9 (`pkg/workerprotocol.ProtocolVersion`) carries the Run, and an older one is refused.\n",
	})
	assertFindings(t, got,
		`docs/arch/components/execution-controller.md:3: states protocol 8 as the current version; pkg/workerprotocol.ProtocolVersion is 9`)
}

func TestTheWorkerProtocolVersionIsStatedInOneFile_ChangelogsCodeAndWordsWithoutANumberPass(t *testing.T) {
	got := protocolFindingsIn(t, map[string]string{
		workerProtocolHome: protocolHomeText,
		"deploy/continuo/CHANGELOG.md": "# Changelog\n## [Unreleased]\n- The worker speaks protocol 9.\n" +
			"## [0.1.0]\n- The worker speaks protocol 8.\n",
		"docs/release-notes.md":          "# Release notes\n## 0.1.0\nThe worker speaks protocol 8.\n",
		"pkg/workerprotocol/protocol.go": "// It refuses a worker of protocol 7.\n",
		"deploy/continuo/values.yaml":    "# The worker speaks protocol 8.\n",
		"docs/guide.md": "Protocol Buffers carry the messages, and the worker speaks the current protocol " +
			"(`pkg/workerprotocol.ProtocolVersion`); protocols differ.\n",
	})
	assertFindings(t, got)
}

// The worker protocol's current version, and what a worker of each older
// version lacks, are stated in one file, so raising the version changes that
// file alone.
func TestTheWorkerProtocolVersionIsStatedInOneFile(t *testing.T) {
	found, err := checkWorkerProtocolVersion(repoRoot(t), workerprotocol.ProtocolVersion)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range found {
		t.Error(f.String())
	}
}
