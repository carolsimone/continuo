package workerconn

import "github.com/google/uuid"

// LogRead is one read of an attempt's full log, which the customer's bucket
// holds: a person opened the log of an attempt continuo keeps no copy of.
// The execution-controller instance the person reached asks every instance
// for it; the one that holds the connection of the attempt's worker sends the
// worker a ReadLog, and the worker answers with the log, which passes through
// the relay (ports.LogReadRelay) to the instance that asked. Nothing of it
// is stored.
type LogRead struct {
	// Request is the read's own id, which the worker's answer names.
	Request string
	// Worker is the worker that runs the attempt, the only one whose answer
	// is taken.
	Worker  Identity
	Attempt uuid.UUID
	// Location is the log's address in the customer's bucket, as the
	// attempt's exit record named it.
	Location string
}

// LogPiece is one piece of a log a worker sends for a LogRead: bytes of the
// log, its end, or why the worker cannot send it. Cursor is where the relay
// holds the piece.
type LogPiece struct {
	Cursor  string
	Data    []byte
	End     bool
	Problem string
}
