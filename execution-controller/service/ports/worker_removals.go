package ports

// RemovalSignal wakes when a worker was removed: a row was committed to the
// deny list (worker_removals). Its channel holds at most one pending signal.
type RemovalSignal interface {
	Wake() <-chan struct{}
}
