package commandcfg

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	stdpath "path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/carolsimone/continuo/pkg/recipe"
	"gopkg.in/yaml.v3"
)

// Load builds a Resolver from the dbt-commands.yaml at path. An empty path or
// a missing file yields the built-in plain-dbt defaults. A field this build
// doesn't recognize (e.g. a newer operation key an older rolling-deploy
// binary hasn't caught up to yet) is logged as a warning and ignored, not a
// startup error — the fail-closed guarantee is unchanged, since a block that
// is incomplete once unknown fields are dropped still fails completeness
// validation. A file that exists but otherwise fails to parse or validate
// (malformed YAML, an unrecognised placeholder, an incomplete block, etc.)
// returns an error; the caller treats that as fatal so a real config problem
// surfaces at boot, never mid-release.
func Load(path string, logger *slog.Logger) (*Resolver, error) {
	if path == "" {
		logger.Info("DBT_COMMANDS_CONFIG_PATH not set, using built-in dbt commands")
		return Defaults(), nil
	}
	raw, err := os.ReadFile(filepath.Clean(path)) //nolint:gosec // G304: path comes from DBT_COMMANDS_CONFIG_PATH, a trusted operator-set config path, not external/user input.
	if errors.Is(err, os.ErrNotExist) {
		logger.Info("dbt commands config not found, using built-in dbt commands", "path", path)
		return Defaults(), nil
	}
	if err != nil {
		return nil, fmt.Errorf("read dbt commands config %s: %w", path, err)
	}

	var cfg fileConfig
	strictDec := yaml.NewDecoder(bytes.NewReader(raw))
	strictDec.KnownFields(true)
	if decErr := strictDec.Decode(&cfg); decErr != nil && !errors.Is(decErr, io.EOF) {
		fields := unknownFieldNames(decErr)
		if fields == nil {
			// Not exclusively "field X not found" errors — a genuine parse
			// or type problem, which must stay fatal.
			return nil, fmt.Errorf("parse dbt commands config %s: %w", path, decErr)
		}
		logger.Warn("dbt commands config has fields this build does not recognize; ignoring them for forward/backward compatibility across rolling deploys",
			"path", path, "unknown_fields", fields)
		cfg = fileConfig{}
		lenientDec := yaml.NewDecoder(bytes.NewReader(raw))
		if decErr := lenientDec.Decode(&cfg); decErr != nil && !errors.Is(decErr, io.EOF) {
			return nil, fmt.Errorf("parse dbt commands config %s: %w", path, decErr)
		}
	}
	if err := validate(&cfg); err != nil {
		return nil, fmt.Errorf("dbt commands config %s: %w", path, err)
	}
	if blocks := blocksMissingCapability(&cfg, func(o *opSet) []string { return o.FullRefresh }); len(blocks) > 0 {
		logger.Warn("dbt commands config: these command blocks define no full_refresh, so full refresh of dbt models is unavailable for the projects they cover",
			"path", path, "blocks", blocks)
	}
	if blocks := blocksMissingCapability(&cfg, func(o *opSet) []string { return o.SeedFullRefresh }); len(blocks) > 0 {
		logger.Warn("dbt commands config: these command blocks define no seed_full_refresh, so full refresh of dbt seeds is unavailable for the projects they cover",
			"path", path, "blocks", blocks)
	}
	return &Resolver{cfg: &cfg}, nil
}

// blocksMissingCapability names the command blocks whose pick(block) is nil —
// i.e. that define no template for one optional full-refresh key — sorted,
// "default" first when it is one of them.
func blocksMissingCapability(cfg *fileConfig, pick func(*opSet) []string) []string {
	var blocks []string
	if pick(cfg.Default) == nil {
		blocks = append(blocks, "default")
	}
	var projects []string
	for name, ops := range cfg.Projects {
		if pick(ops) == nil {
			projects = append(projects, "projects."+name)
		}
	}
	sort.Strings(projects)
	return append(blocks, projects...)
}

// unknownFieldRe matches one yaml.v3 KnownFields TypeError line, e.g. "line 3:
// field parse not found in type commandcfg.opSet".
var unknownFieldRe = regexp.MustCompile(`^line \d+: field (\S+) not found in type \S+$`)

// unknownFieldNames returns the sorted, de-duplicated field names named in
// err, or nil if err is not EXCLUSIVELY yaml.v3 "known fields" TypeError
// entries — a mix of an unknown-field message and any other decode problem
// (a real type mismatch, malformed YAML, ...) must stay fatal, so a single
// non-matching entry forces a nil result.
func unknownFieldNames(err error) []string {
	var terr *yaml.TypeError
	if !errors.As(err, &terr) || len(terr.Errors) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, msg := range terr.Errors {
		m := unknownFieldRe.FindStringSubmatch(msg)
		if m == nil {
			return nil
		}
		seen[m[1]] = true
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// validate enforces the config schema: the default block is required and
// complete, every project override is complete, and each present template
// passes the per-template checks (non-empty argv, required/allowed placeholders,
// absolute literal compile manifest_path). Per-template checks run before the
// completeness check so a malformed present key reports its specific error.
func validate(cfg *fileConfig) error {
	if cfg.Default == nil {
		return fmt.Errorf("default: required and must define every command")
	}
	if err := validateOpSet("default", cfg.Default); err != nil {
		return err
	}
	if err := requireComplete("default", cfg.Default); err != nil {
		return err
	}
	for name, ops := range cfg.Projects {
		if ops == nil {
			return fmt.Errorf("projects.%s: required and must define every command", name)
		}
		if err := validateOpSet("projects."+name, ops); err != nil {
			return err
		}
		if err := requireComplete("projects."+name, ops); err != nil {
			return err
		}
	}
	return nil
}

// The dbt options a command-line argument of a dbt command may not name, each
// with why: a command-line option wins over the variable the Job's pod sets
// in its place. scratchFolderReason is why an option that sends what dbt
// writes outside the compile Job's scratch folder (DBT_TARGET_PATH,
// DBT_LOG_PATH), where the containers that store the manifest and the parse
// cache read it, is refused; rehearsalLogReason is why an option that changes
// the rehearsal's debug log (DBT_LOG_PATH, DBT_LOG_LEVEL_FILE=debug,
// DBT_LOG_FILE_MAX_BYTES=0), which the parse check reads, is refused; and
// podScratchReason is why a node command (run, seed, snapshot, test, build,
// full_refresh, seed_full_refresh, seed_build) may not name where dbt writes:
// its pod runs dbt on a read-only root filesystem, with a scratch folder for
// its target and one for its log; parseCacheReason is why a node command
// may not name where dbt reads its parse cache: the pod puts the release's
// parse cache in dbt's target folder, which dbt reads only when no
// --partial-parse-file-path names another file; and nodeTelemetryLogReason is
// why a node command may not name the level, the format or the size of dbt's
// log file: in a task's pod node telemetry reads the queries and the start of
// the node's code from that file, in JSON at debug level. A seed build has no
// node telemetry, and its command follows the same rule as the others.
const (
	scratchFolderReason = "keeps dbt from writing into the compile Job's scratch folder (continuo gives dbt its target path in DBT_TARGET_PATH and its log path in DBT_LOG_PATH)"
	rehearsalLogReason  = "keeps dbt from writing the rehearsal's debug log where the compile Job reads it (continuo sets DBT_LOG_PATH, DBT_LOG_LEVEL_FILE and DBT_LOG_FILE_MAX_BYTES)"
	podScratchReason    = "sends what dbt writes outside the scratch folders of the Job's pod, whose root filesystem is read-only (continuo gives dbt its target path in DBT_TARGET_PATH and its log path in DBT_LOG_PATH)"
	parseCacheReason    = "keeps dbt from reading the parse cache continuo puts in its target folder (DBT_TARGET_PATH)"

	nodeTelemetryLogReason = "no node command may set, since continuo reads a task's queries from dbt's log file (it sets DBT_LOG_LEVEL_FILE, DBT_LOG_FORMAT_FILE and DBT_LOG_FILE_MAX_BYTES in the task's pod)"
)

// ReservedTargetDirs are the directories manifest_path may not sit in. A run,
// seed-build or empty-run pod mounts its dbt container's target folder, an
// emptyDir, at the directory of manifest_path, and these are the root filesystem
// itself and the folders the recipe already mounts in that container: its /tmp,
// dbt's log folder, which is the telemetry folder /continuo/telemetry in a run
// pod and /dbt-logs in the other two, continuo-dbt's workdir /work and its
// program folder /continuo-bin, the folder /empty-run of an empty run's SQL, and
// the shared folder /shared of a fix's overlay. The recipe builder's tests pin the
// set to the mounts of every recipe it builds. Kubernetes refuses a pod that
// mounts two volumes at one path. manifest_path may not sit where the worker
// itself mounts files either (recipe.InWorkerFolder): the worker refuses a recipe
// that mounts a folder there.
var ReservedTargetDirs = map[string]bool{
	"/": true, "/tmp": true, "/continuo/telemetry": true, "/dbt-logs": true, "/work": true, "/continuo-bin": true, "/empty-run": true, "/shared": true,
}

// reservedMountDirs lists the folders of ReservedTargetDirs, without the root,
// and those of recipe.WorkerFolders, sorted and joined with ", ", for the
// message that refuses a manifest_path in one of them.
func reservedMountDirs() string {
	dirs := slices.Clone(recipe.WorkerFolders)
	for d := range ReservedTargetDirs {
		if d != "/" {
			dirs = append(dirs, d)
		}
	}
	sort.Strings(dirs)
	return strings.Join(dirs, ", ")
}

// compileRefusedFlags are the options the compile argv may not name,
// parseRefusedFlags those of the parse argv, which the compile Job also runs
// as the rehearsal and whose parse cache it reads, and nodeRefusedFlags those
// of every node command. The compile argv may name --partial-parse-file-path:
// dbt reads a parse cache from that path but always writes its parse cache to
// its target path (DBT_TARGET_PATH, the scratch folder), and the compile reads
// no cache continuo hydrates.
var (
	compileRefusedFlags = map[string]string{
		"--target-path": scratchFolderReason,
		"--log-path":    scratchFolderReason,
	}
	parseRefusedFlags = map[string]string{
		"--target-path":             scratchFolderReason,
		"--partial-parse-file-path": scratchFolderReason,
		"--log-path":                rehearsalLogReason,
		"--log-level-file":          rehearsalLogReason,
		"--log-file-max-bytes":      rehearsalLogReason,
	}
	nodeRefusedFlags = map[string]string{
		"--target-path":             podScratchReason,
		"--partial-parse-file-path": parseCacheReason,
		"--log-path":                podScratchReason,
		"--log-level-file":          nodeTelemetryLogReason,
		"--log-format-file":         nodeTelemetryLogReason,
		"--log-file-max-bytes":      nodeTelemetryLogReason,
	}
)

// refuseFlags refuses the argv at path when it names one of refused, as
// "--flag VALUE" or "--flag=VALUE".
func refuseFlags(path string, argv []string, refused map[string]string) error {
	for _, a := range argv {
		name, _, _ := strings.Cut(a, "=")
		if why, ok := refused[name]; ok {
			return fmt.Errorf("%s: names %s, which %s; remove %s", path, name, why, name)
		}
	}
	return nil
}

// requireComplete reports the first incompleteness: the missing required keys.
func requireComplete(path string, ops *opSet) error {
	if missing := ops.missingKeys(); len(missing) > 0 {
		return fmt.Errorf("%s: incomplete command set, missing %v", path, missing)
	}
	return nil
}

func validateOpSet(path string, ops *opSet) error {
	nodeOps := []struct {
		name string
		argv []string
	}{
		{"run", ops.Run}, {"seed", ops.Seed}, {"snapshot", ops.Snapshot},
		{"test", ops.Test}, {"build", ops.Build}, {"full_refresh", ops.FullRefresh},
		{"seed_full_refresh", ops.SeedFullRefresh},
	}
	for _, op := range nodeOps {
		if op.argv == nil {
			continue
		}
		if err := validateTemplate(path+"."+op.name, op.argv,
			map[string]bool{"node": true}, []string{"node"}); err != nil {
			return err
		}
		if err := refuseFlags(path+"."+op.name, op.argv, nodeRefusedFlags); err != nil {
			return err
		}
	}
	if ops.SeedBuild != nil {
		if err := validateTemplate(path+".seed_build", ops.SeedBuild,
			map[string]bool{"node": true, "target_schema": true}, []string{"node"}); err != nil {
			return err
		}
		if err := refuseFlags(path+".seed_build", ops.SeedBuild, nodeRefusedFlags); err != nil {
			return err
		}
	}
	if ops.Parse != nil {
		if err := validateTemplate(path+".parse", ops.Parse,
			map[string]bool{}, nil); err != nil {
			return err
		}
		if err := refuseFlags(path+".parse", ops.Parse, parseRefusedFlags); err != nil {
			return err
		}
	}
	if ops.Compile != nil {
		if err := validateTemplate(path+".compile.command", ops.Compile.Command,
			map[string]bool{}, nil); err != nil {
			return err
		}
		if err := refuseFlags(path+".compile.command", ops.Compile.Command, compileRefusedFlags); err != nil {
			return err
		}
		mp := ops.Compile.ManifestPath
		switch {
		case mp == "":
			return fmt.Errorf("%s.compile.manifest_path: required", path)
		case placeholderRe.MatchString(mp):
			return fmt.Errorf("%s.compile.manifest_path: placeholders are not allowed", path)
		case !strings.HasPrefix(mp, "/"):
			return fmt.Errorf("%s.compile.manifest_path: must be an absolute path, got %q", path, mp)
		case ReservedTargetDirs[stdpath.Dir(mp)] || recipe.InWorkerFolder(stdpath.Dir(mp)):
			return fmt.Errorf("%s.compile.manifest_path: its directory %q is the root, or at or under a folder the pod of a "+
				"run, seed build or empty run already mounts (%s), where it cannot mount dbt's target "+
				"folder; keep the manifest in a target directory of its own, such as /project/target/manifest.json",
				path, stdpath.Dir(mp), reservedMountDirs())
		}
		if pp := ops.Compile.PartialParsePath; pp != "" {
			switch {
			case placeholderRe.MatchString(pp):
				return fmt.Errorf("%s.compile.partial_parse_path: placeholders are not allowed", path)
			case !strings.HasPrefix(pp, "/"):
				return fmt.Errorf("%s.compile.partial_parse_path: must be an absolute path, got %q", path, pp)
			case stdpath.Dir(pp) != stdpath.Dir(mp):
				return fmt.Errorf(
					"%s.compile.partial_parse_path: must live in the same directory as manifest_path (got %q vs %q) — "+
						"execution-controller mounts the parse-cache volume at that directory in every run/seed/build pod for "+
						"this team's image, which would replace (shadow) it if the two artifacts don't share a directory",
					path, pp, mp)
			}
		}
	}
	if ops.Parse != nil {
		if err := validateParseContext(path, ops); err != nil {
			return err
		}
	}
	if ops.Compile != nil {
		if err := validateCompileContext(path, ops); err != nil {
			return err
		}
	}
	return nil
}

// parseAffectingValueFlags is the set of dbt CLI flags whose value dbt folds
// into its partial-parse validity check: a cached partial_parse.msgpack is
// only reused when the invocation that reads it carries the same values dbt
// recorded when it was written.
var parseAffectingValueFlags = map[string]bool{
	"--vars":         true,
	"--target":       true,
	"--profile":      true,
	"--profiles-dir": true,
	"--project-dir":  true,
}

// noPartialParseFlag disables partial parsing outright; its mere presence
// (with no value) is itself parse-affecting.
const noPartialParseFlag = "--no-partial-parse"

// parseAffectingShortFlags maps each short alias dbt defines for one of the
// parse-affecting value flags to its long form. -t is the only one: --vars,
// --profile, --profiles-dir and --project-dir have none.
var parseAffectingShortFlags = map[string]string{"-t": "--target"}

// parseContextFlags extracts the parse-affecting flags (and, for the five
// value flags, their values) from a dbt argv template, keyed by the long flag
// name. "--flag value" and "--flag=value" are recognized, and a short alias
// as dbt's option parser reads it: "-t value" and "-tvalue" (so "-t=prod"
// names the target "=prod", as it does for dbt). The last occurrence of a
// flag wins, whichever spelling it uses. A value that is itself an
// unsubstituted {{ placeholder }} is ignored (the flag is treated as absent) —
// its real value is only known once the execution-controller substitutes it
// per-dispatch, so it can never be compared statically against a literal
// value in the parse argv (which cannot itself contain placeholders —
// validateTemplate rejects that).
func parseContextFlags(argv []string) map[string]string {
	flags := map[string]string{}
	set := func(name, value string) {
		if !placeholderRe.MatchString(value) {
			flags[name] = value
		}
	}
	for i := 0; i < len(argv); i++ {
		elem := argv[i]
		if elem == noPartialParseFlag {
			flags[noPartialParseFlag] = "true"
			continue
		}
		if long, ok := parseAffectingShortFlags[elem]; ok {
			if i+1 < len(argv) {
				i++
				set(long, argv[i])
			}
			continue
		}
		if long, value, ok := shortFlagWithValue(elem); ok {
			set(long, value)
			continue
		}
		if name, value, ok := strings.Cut(elem, "="); ok && parseAffectingValueFlags[name] {
			set(name, value)
			continue
		}
		if parseAffectingValueFlags[elem] && i+1 < len(argv) {
			i++
			set(elem, argv[i])
		}
	}
	return flags
}

// shortFlagWithValue reads elem as a parse-affecting short alias with its
// value attached ("-tprod"), returning the alias's long form and the value.
func shortFlagWithValue(elem string) (string, string, bool) {
	for short, long := range parseAffectingShortFlags {
		if value, ok := strings.CutPrefix(elem, short); ok && value != "" {
			return long, value, true
		}
	}
	return "", "", false
}

// firstDivergentFlag returns the lexicographically-first flag name whose
// value differs between a and b (including one side lacking the flag
// entirely), or "" if the two flag sets are equal. Sorted iteration keeps
// the reported flag deterministic when more than one differs.
func firstDivergentFlag(a, b map[string]string) string {
	seen := make(map[string]bool, len(a)+len(b))
	for k := range a {
		seen[k] = true
	}
	for k := range b {
		seen[k] = true
	}
	names := make([]string, 0, len(seen))
	for k := range seen {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		av, aok := a[name]
		bv, bok := b[name]
		if aok != bok || av != bv {
			return name
		}
	}
	return ""
}

// validateParseContext requires that every node-dispatch op (run, seed,
// snapshot, test, build, seed_build, full_refresh, seed_full_refresh) in ops
// carries the exact same parse-affecting flags (--vars, --target, --profile,
// --profiles-dir, --project-dir, --no-partial-parse) as ops.Parse. dbt folds
// these into its partial-parse validity check; if a runtime op's set differs
// from the parse argv the compile-time rehearsal exercised, the rehearsal can
// pass while every runtime pod re-parses from scratch (and parse_cache_reason
// is still recorded as hydrated, since execution-controller never re-checks at
// dispatch time).
func validateParseContext(path string, ops *opSet) error {
	parseFlags := parseContextFlags(ops.Parse)
	nodeOps := []struct {
		name string
		argv []string
	}{
		{"run", ops.Run}, {"seed", ops.Seed}, {"snapshot", ops.Snapshot},
		{"test", ops.Test}, {"build", ops.Build}, {"seed_build", ops.SeedBuild},
		{"full_refresh", ops.FullRefresh}, {"seed_full_refresh", ops.SeedFullRefresh},
	}
	for _, op := range nodeOps {
		if op.argv == nil {
			continue
		}
		opFlags := parseContextFlags(op.argv)
		if flag := firstDivergentFlag(opFlags, parseFlags); flag != "" {
			opVal, opHas := opFlags[flag]
			parseVal, parseHas := parseFlags[flag]
			return fmt.Errorf(
				"%s.%s: parse-context flag %s does not match %s.parse (%s vs %s) — "+
					"dbt folds this flag into its partial-parse validity check, so a mismatch "+
					"means the compile rehearsal validates a context the runtime dispatch never reproduces",
				path, op.name, flag, path, describeFlag(flag, opVal, opHas), describeFlag(flag, parseVal, parseHas))
		}
	}
	return nil
}

// imageDefaultDir is the working directory of the dbt image: dbt reads
// profiles.yml from it and takes it as the project when an invocation carries
// no --profiles-dir or --project-dir.
const imageDefaultDir = "/project"

// imageDefaultDirFlags are the parse-context flags whose value imageDefaultDir
// means the same as leaving the flag out.
var imageDefaultDirFlags = map[string]bool{"--profiles-dir": true, "--project-dir": true}

// compileContextFlags is parseContextFlags without the --no-partial-parse
// presence flag, and without --profiles-dir or --project-dir when it names the
// image's default directory, so an argv that spells the default out equals one
// that omits it.
func compileContextFlags(argv []string) map[string]string {
	flags := parseContextFlags(argv)
	delete(flags, noPartialParseFlag)
	for flag := range imageDefaultDirFlags {
		if value, ok := flags[flag]; ok && value == imageDefaultDir {
			delete(flags, flag)
		}
	}
	return flags
}

// describeCompileFlag is describeFlag for the flags compileContextFlags
// returns: a directory flag it does not hold is the image default.
func describeCompileFlag(flag, value string, present bool) string {
	if !present && imageDefaultDirFlags[flag] {
		return fmt.Sprintf("%s the image default (%s)", flag, imageDefaultDir)
	}
	return describeFlag(flag, value, present)
}

// validateCompileContext requires that every node-dispatch op in ops parses
// the project with the same --vars, --target, --profile, --profiles-dir and
// --project-dir as ops.Compile.Command. Every fingerprint is read from the
// manifest the compile step writes, so a run step that parses with other
// values runs code no fingerprint saw.
func validateCompileContext(path string, ops *opSet) error {
	compileFlags := compileContextFlags(ops.Compile.Command)
	nodeOps := []struct {
		name string
		argv []string
	}{
		{"run", ops.Run}, {"seed", ops.Seed}, {"snapshot", ops.Snapshot},
		{"test", ops.Test}, {"build", ops.Build}, {"seed_build", ops.SeedBuild},
		{"full_refresh", ops.FullRefresh}, {"seed_full_refresh", ops.SeedFullRefresh},
	}
	for _, op := range nodeOps {
		if op.argv == nil {
			continue
		}
		opFlags := compileContextFlags(op.argv)
		if flag := firstDivergentFlag(opFlags, compileFlags); flag != "" {
			opVal, opHas := opFlags[flag]
			compileVal, compileHas := compileFlags[flag]
			return fmt.Errorf(
				"%s.%s: parse-context flag %s does not match %s.compile.command (%s vs %s) — "+
					"every fingerprint reads the manifest the compile step writes, so a run step "+
					"that parses with other values runs code no fingerprint saw",
				path, op.name, flag, path, describeCompileFlag(flag, opVal, opHas), describeCompileFlag(flag, compileVal, compileHas))
		}
	}
	return nil
}

// describeFlag formats a parse-context flag's value for an error message,
// distinguishing "not set" from an explicit (possibly empty) value.
func describeFlag(flag, value string, present bool) string {
	if !present {
		return fmt.Sprintf("%s absent", flag)
	}
	if flag == noPartialParseFlag {
		return flag
	}
	return fmt.Sprintf("%s %q", flag, value)
}

// validateTemplate checks one argv template: non-empty, every placeholder in
// the allowed set, every required placeholder present.
func validateTemplate(path string, argv []string, allowed map[string]bool, required []string) error {
	if len(argv) == 0 {
		return fmt.Errorf("%s: must not be empty", path)
	}
	found := map[string]bool{}
	for _, elem := range argv {
		for _, m := range placeholderRe.FindAllStringSubmatch(elem, -1) {
			name := m[1]
			if !allowed[name] {
				return fmt.Errorf("%s: unknown placeholder {{ %s }}", path, name)
			}
			found[name] = true
		}
	}
	for _, req := range required {
		if !found[req] {
			return fmt.Errorf("%s: missing required {{ %s }} placeholder", path, req)
		}
	}
	return nil
}
