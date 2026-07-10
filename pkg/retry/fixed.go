package retry

import "time"

type fixedPolicy struct {
	delay       time.Duration
	maxAttempts int
}

// Fixed retries every attempt after the same delay.
func Fixed(delay time.Duration, maxAttempts int) Policy {
	return fixedPolicy{delay: delay, maxAttempts: maxAttempts}
}

func (p fixedPolicy) MaxAttempts() int                { return p.maxAttempts }
func (p fixedPolicy) Delay(attempt int) time.Duration { return p.delay }
