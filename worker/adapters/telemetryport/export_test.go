package telemetryport

// Read is what the port reads from a request once its token holds. The service
// keeps nothing of it, so no test sees it through the port's answer.
var Read = read
