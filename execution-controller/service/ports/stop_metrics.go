package ports

// StopMetrics counts the stops of a cancelled run's work.
type StopMetrics interface {
	// AttemptStopped counts an attempt reported stopped.
	AttemptStopped()
}
