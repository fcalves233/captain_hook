// Package breaker holds the circuit breaker's policy (SPEC §3). The state lives
// on the endpoint row and changes in the SQL that records a result (§5.6).
package breaker

import (
	"net/http"
	"time"
)

// Policy configures the breaker.
type Policy struct {
	Threshold        int           // consecutive failures that open the breaker
	AutoDisableAfter time.Duration // how long an endpoint may fail before it is disabled
}

// CountsAsFailure reports whether an unsuccessful execution counts against the
// endpoint. 429 is backpressure, not failure; 0 (a transport error) counts.
func CountsAsFailure(httpStatus int) bool { return httpStatus != http.StatusTooManyRequests }
