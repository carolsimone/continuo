package recipe

import (
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
)

// wrapperSeparator is the word that ends a wrapper's own options: the words
// after it are the command the wrapper runs.
const wrapperSeparator = "--"

// The programs MaskSetupContainer installs, by their file names in its
// folder: mask, which every container with a secret role runs around its
// command, and continuo-dbt.
const (
	MaskProgram        = "mask"
	ContinuoDbtProgram = "continuo-dbt"
)

// MaskInstallCommand is the command of MaskSetupContainer: mask, at the root
// of continuo's continuo-dbt image, copying itself and continuo-dbt into
// folder.
func MaskInstallCommand(folder string) []string {
	return []string{"/" + MaskProgram, "install", folder}
}

// MaskSetupContainer is the init container a recipe runs first when one of
// its containers carries a secret role or runs continuo-dbt: continuo's
// continuo-dbt image running `/mask install <folder>`, which copies mask and
// continuo-dbt into a scratch folder that the containers which run them mount
// read-only. Every container that carries a secret role runs
// `<folder>/mask -- <command>`: mask reads the values of the Secrets the
// worker mounts under SecretsRoot and masks them in every line the command
// prints, inside the pod.
const MaskSetupContainer = "mask-setup"

// SecretsRoot is the folder under which the worker mounts, read-only, the
// Secret of each role of a container (Role.SecretsFolder), which mask reads.
const SecretsRoot = "/continuo/secrets"

// PodTokenFile is the file that holds the pod token in the main container of
// a task's Job: a short-lived token Kubernetes writes into the pod, which names
// the pod and whose audience is continuo's worker. The worker mounts its folder
// read-only. Kubernetes writes a new token into the file while the pod runs, so
// a program reads the file each time it needs the token.
const PodTokenFile = "/continuo/pod-token/token" //nolint:gosec // G101: where the token's file lies, no credential

// PodTokenVolume is the name of the volume through which the worker mounts the
// folder of PodTokenFile. A recipe names no scratch folder so.
const PodTokenVolume = "continuo-pod-token" //nolint:gosec // G101: the name of a volume, no credential

// WorkerFolders are the folders at or under which the worker itself mounts
// files into a container: the Secrets mask reads and the pod token. A recipe
// mounts nothing there (InWorkerFolder).
var WorkerFolders = []string{SecretsRoot, path.Dir(PodTokenFile)}

// InWorkerFolder reports whether the path p is one of WorkerFolders or lies
// under one.
func InWorkerFolder(p string) bool {
	p = path.Clean(p)
	return slices.ContainsFunc(WorkerFolders, func(folder string) bool {
		return p == folder || strings.HasPrefix(p, folder+"/")
	})
}

// MaskPatternsEnv names the extra masking patterns the worker sets in each
// container that carries a secret role: a JSON list of Go regular
// expressions from the worker's settings, every match of which mask masks. A
// recipe sets no value of that name.
const MaskPatternsEnv = "CONTINUO_MASK_PATTERNS"

// TelemetryURLEnv names the setting that asks mask for its telemetry process:
// the address of the worker's telemetry port, such as http://worker:4318. The
// process sends the pod token to that address, so a recipe sets no value of
// that name. Without it mask starts no telemetry process.
const TelemetryURLEnv = "CONTINUO_NODE_TELEMETRY_URL"

// TelemetryFolderEnv names the telemetry folder: the folder of the pod into
// which the node's runtime writes the file that mask's telemetry process reads.
// The Python runtime takes the folder from this variable too, and dbt writes its
// log there when DBT_LOG_PATH names the same folder. Without it the process
// reads no file.
const TelemetryFolderEnv = "CONTINUO_NODE_TELEMETRY_FOLDER"

// CompileMaskPatterns compiles the extra masking patterns: Go regular
// expressions, every match of which mask masks. A pattern that does not
// compile, or that matches an empty text (it would mask between every two
// characters), is an error.
func CompileMaskPatterns(texts []string) ([]*regexp.Regexp, error) {
	out := make([]*regexp.Regexp, 0, len(texts))
	for _, t := range texts {
		re, err := regexp.Compile(t)
		if err != nil {
			return nil, fmt.Errorf("the extra masking pattern %q does not compile: %w", t, err)
		}
		if re.MatchString("") {
			return nil, fmt.Errorf("the extra masking pattern %q matches an empty text", t)
		}
		out = append(out, re)
	}
	return out, nil
}

// ParseMaskPatterns reads the extra masking patterns as MaskPatternsEnv
// carries them, a JSON list of Go regular expressions, or nothing for none,
// and returns them as written and compiled (CompileMaskPatterns). A value that
// is no such list, or a pattern CompileMaskPatterns refuses, is an error. The
// worker reads its setting with it at start-up, and mask the value the worker
// sets, so the two read the same patterns.
func ParseMaskPatterns(raw string) ([]string, []*regexp.Regexp, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil, nil
	}
	var texts []string
	if err := json.Unmarshal([]byte(raw), &texts); err != nil {
		return nil, nil, fmt.Errorf("the extra masking patterns are not a JSON list of texts: %w", err)
	}
	compiled, err := CompileMaskPatterns(texts)
	if err != nil {
		return nil, nil, err
	}
	if len(texts) == 0 {
		return nil, nil, nil
	}
	return texts, compiled, nil
}

// SecretVolumePrefix starts the name of each volume through which the worker
// mounts a Secret under SecretsRoot. A recipe names no scratch folder so.
const SecretVolumePrefix = "continuo-secret-"

// WrappedCommand splits the arguments of a wrapper, a program of continuo's
// that runs another command (mask, continuo-dbt), at their first
// wrapperSeparator: the wrapper's own options before it, and the command it
// runs after it. It reports false when argv holds no separator. mask and
// continuo-dbt read their own arguments with it, and the worker reads with it
// the command a wrapper runs, which it checks against the customer's policy
// file, so the two always find the same command.
func WrappedCommand(argv []string) (options, command []string, ok bool) {
	i := slices.Index(argv, wrapperSeparator)
	if i < 0 {
		return nil, nil, false
	}
	return argv[:i], argv[i+1:], true
}
