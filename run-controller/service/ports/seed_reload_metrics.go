package ports

import "time"

// SeedReloadMetrics counts the seed loads that create their table again and ended, the
// seed loads the planner refused, and the tasks of a seed reload that a seed
// rule stopped, and times how long each view left missing or stale, by a seed's
// load or by the run of a Python node that replaces its table, waited for its
// rebuild.
type SeedReloadMetrics interface {
	// SeedReloadEnded counts one seed load that creates its table again (a seed task
	// with a dependents check) and ended, or one the planner refused: action is load
	// or full_refresh, the operation the seed's task applied, and outcome is
	// loaded, stopped (its dependents check stopped it), refused (no command can
	// apply it, so it never started a container) or failed.
	SeedReloadEnded(action, outcome string)

	// SeedReloadStopped counts one seed's load, or one view's rebuild after a seed
	// or a Python node, that a seed rule stopped before it changed the
	// warehouse, by the failure reason it ended with.
	SeedReloadStopped(reason string)

	// ViewRebuilt observes after, how long a view stayed missing or stale until
	// a task of the view succeeded.
	ViewRebuilt(after time.Duration)
}
