package recipe

import (
	"fmt"
	"regexp"
	"slices"
)

// wrapperSeparator is the word that ends a wrapper's own options: the words
// after it are the command the wrapper runs.
const wrapperSeparator = "--"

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

// MaskPatternsEnv names the extra masking patterns the worker sets in each
// container that carries a secret role: a JSON list of Go regular
// expressions from the worker's settings, every match of which mask masks. A
// recipe sets no value of that name.
const MaskPatternsEnv = "CONTINUO_MASK_PATTERNS"

// CompileMaskPatterns compiles the extra masking patterns: Go regular
// expressions, every match of which mask masks. A pattern that does not
// compile, or that matches an empty text (it would mask between every two
// characters), is an error. The worker checks its setting with it at
// start-up, and mask the value the worker sets, so the two accept the same
// patterns.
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
