// Package retry defines retry policies used uniformly by pkg/event.Consumer
// regardless of which broker is underneath.
package retry

import "time"

// Policy decides how many attempts a message gets and how long to wait
// between them.
type Policy interface {
	// MaxAttempts is the total number of tries (including the first) before
	// a message is dead-lettered.
	MaxAttempts() int

	// Delay returns how long to wait before retrying, given the attempt
	// number that just failed (1-based: Delay(1) is the wait before the 2nd
	// attempt).
	Delay(attempt int) time.Duration
}
