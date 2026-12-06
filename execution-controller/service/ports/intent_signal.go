package ports

// IntentSignal wakes when a worker has a new intent: a transaction that wrote
// one committed and notified the worker_intents channel. Its channel holds at
// most one pending signal.
type IntentSignal interface {
	Wake() <-chan struct{}
}
