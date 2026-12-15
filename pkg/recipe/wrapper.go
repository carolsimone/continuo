package recipe

import "slices"

// wrapperSeparator is the word that ends a wrapper's own options: the words
// after it are the command the wrapper runs.
const wrapperSeparator = "--"

// WrappedCommand splits the arguments of a wrapper, a program of continuo's
// that runs another command (continuo-dbt), at their first wrapperSeparator:
// the wrapper's own options before it, and the command it runs after it. It
// reports false when argv holds no separator. continuo-dbt reads its own
// arguments with it, and the worker reads with it the command a wrapper runs,
// which it checks against the customer's policy file, so the two always find
// the same command.
func WrappedCommand(argv []string) (options, command []string, ok bool) {
	i := slices.Index(argv, wrapperSeparator)
	if i < 0 {
		return nil, nil, false
	}
	return argv[:i], argv[i+1:], true
}
