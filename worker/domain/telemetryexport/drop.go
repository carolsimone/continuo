package telemetryexport

// Drop is why spans of node telemetry export never got to the tenant's address.
type Drop string

const (
	// DropQueueFull — the queue had no room for the spans of the whole attempt.
	DropQueueFull Drop = "queue_full"
	// DropRefused — the receiver answered that it will never take them.
	DropRefused Drop = "refused"
	// DropGaveUp — the receiver took them at no try, for as long as the worker tries.
	DropGaveUp Drop = "gave_up"
	// DropStopping — the worker stopped before the receiver took them.
	DropStopping Drop = "stopping"
)

// Drops are all the reasons.
func Drops() []Drop { return []Drop{DropQueueFull, DropRefused, DropGaveUp, DropStopping} }
