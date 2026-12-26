package telemetryport

// Read is what the port reads from a request once its token holds. The port's
// answer says nothing of it, so the tests of the format call it themselves.
var Read = read
