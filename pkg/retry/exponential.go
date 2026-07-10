package retry

import (
	"math/rand"
	"time"
)

type exponentialPolicy struct {
	base        time.Duration
	maxAttempts int
	jitter      bool
}

// Exponential doubles the delay every attempt: base, 2*base, 4*base, ...
func Exponential(base time.Duration, maxAttempts int) Policy {
	return exponentialPolicy{base: base, maxAttempts: maxAttempts}
}

// ExponentialJitter is Exponential with full jitter applied (a random
// duration in [0, computed delay]), to avoid thundering-herd redelivery when
// many messages fail together.
func ExponentialJitter(base time.Duration, maxAttempts int) Policy {
	return exponentialPolicy{base: base, maxAttempts: maxAttempts, jitter: true}
}

func (p exponentialPolicy) MaxAttempts() int { return p.maxAttempts }

func (p exponentialPolicy) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 32 { // guard against overflow for pathologically large attempt numbers
		shift = 32
	}
	d := p.base * time.Duration(uint64(1)<<uint(shift))
	if p.jitter && d > 0 {
		d = time.Duration(rand.Int63n(int64(d)))
	}
	return d
}
