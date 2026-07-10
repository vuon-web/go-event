package retry

import "time"

type linearPolicy struct {
	base        time.Duration
	maxAttempts int
}

// Linear grows the delay linearly with the attempt number: base, 2*base,
// 3*base, ...
func Linear(base time.Duration, maxAttempts int) Policy {
	return linearPolicy{base: base, maxAttempts: maxAttempts}
}

func (p linearPolicy) MaxAttempts() int { return p.maxAttempts }

func (p linearPolicy) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	return p.base * time.Duration(attempt)
}
