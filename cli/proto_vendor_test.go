package cli_test

import (
	"os"
	"regexp"
	"testing"
)

var goPackage = regexp.MustCompile(`(?m)^option go_package = .*$`)

// TestVendoredDeadLetterProtoMatchesComponent keeps cli/proto/deadletter in step
// with the component's public contract; only go_package may differ.
func TestVendoredDeadLetterProtoMatchesComponent(t *testing.T) {
	vendored, err := os.ReadFile("proto/deadletter/v1/deadletter.proto")
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile("../dead-letter-controller/proto/deadletter/v1/deadletter.proto")
	if err != nil {
		t.Skipf("component source not present (cli built alone): %v", err)
	}
	if goPackage.ReplaceAllString(string(vendored), "") != goPackage.ReplaceAllString(string(source), "") {
		t.Fatal("cli/proto/deadletter/v1/deadletter.proto drifted from dead-letter-controller's; recopy it and run make -C cli proto")
	}
}

// TestVendoredReleaseProtoMatchesComponent keeps cli/proto/release in step with
// the component's public contract; only go_package may differ.
func TestVendoredReleaseProtoMatchesComponent(t *testing.T) {
	vendored, err := os.ReadFile("proto/release/v1/release.proto")
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile("../release-controller/proto/release/v1/release.proto")
	if err != nil {
		t.Skipf("component source not present (cli built alone): %v", err)
	}
	if goPackage.ReplaceAllString(string(vendored), "") != goPackage.ReplaceAllString(string(source), "") {
		t.Fatal("cli/proto/release/v1/release.proto drifted from release-controller's; recopy it and run make -C cli proto")
	}
}

// TestVendoredFailedLogErasureProtosMatchComponents keeps cli/proto/execution and
// cli/proto/remediation in step with their components' public contracts; only
// go_package may differ.
func TestVendoredFailedLogErasureProtosMatchComponents(t *testing.T) {
	for _, c := range []struct{ vendored, source string }{
		{"proto/execution/v1/execution.proto", "../execution-controller/proto/execution/v1/execution.proto"},
		{"proto/remediation/v1/remediation.proto", "../agent-remediation/proto/remediation/v1/remediation.proto"},
	} {
		vendored, err := os.ReadFile(c.vendored)
		if err != nil {
			t.Fatal(err)
		}
		source, err := os.ReadFile(c.source)
		if err != nil {
			t.Skipf("component source not present (cli built alone): %v", err)
		}
		if goPackage.ReplaceAllString(string(vendored), "") != goPackage.ReplaceAllString(string(source), "") {
			t.Fatalf("cli/%s drifted from %s; recopy it and run make -C cli proto", c.vendored, c.source)
		}
	}
}
