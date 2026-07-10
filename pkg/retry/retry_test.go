package retry

import (
	"testing"
	"time"
)

func TestFixed(t *testing.T) {
	p := Fixed(200*time.Millisecond, 5)
	if p.MaxAttempts() != 5 {
		t.Fatalf("MaxAttempts() = %d, want 5", p.MaxAttempts())
	}
	for _, attempt := range []int{1, 2, 10} {
		if got := p.Delay(attempt); got != 200*time.Millisecond {
			t.Errorf("Delay(%d) = %v, want 200ms", attempt, got)
		}
	}
}

func TestLinear(t *testing.T) {
	p := Linear(100*time.Millisecond, 4)
	cases := map[int]time.Duration{
		1: 100 * time.Millisecond,
		2: 200 * time.Millisecond,
		3: 300 * time.Millisecond,
	}
	for attempt, want := range cases {
		if got := p.Delay(attempt); got != want {
			t.Errorf("Delay(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestExponential(t *testing.T) {
	p := Exponential(100*time.Millisecond, 6)
	cases := map[int]time.Duration{
		1: 100 * time.Millisecond,
		2: 200 * time.Millisecond,
		3: 400 * time.Millisecond,
		4: 800 * time.Millisecond,
	}
	for attempt, want := range cases {
		if got := p.Delay(attempt); got != want {
			t.Errorf("Delay(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestExponentialJitter(t *testing.T) {
	p := ExponentialJitter(100*time.Millisecond, 6)
	// Jitter is random in [0, computed delay); assert it's bounded rather
	// than an exact value.
	for attempt := 1; attempt <= 5; attempt++ {
		max := 100 * time.Millisecond * time.Duration(1<<uint(attempt-1))
		for i := 0; i < 20; i++ {
			got := p.Delay(attempt)
			if got < 0 || got >= max {
				t.Errorf("Delay(%d) = %v, want in [0, %v)", attempt, got, max)
			}
		}
	}
}

func TestExponentialDelayNoOverflowForLargeAttempts(t *testing.T) {
	p := Exponential(time.Nanosecond, 100)
	// Must not panic or produce a negative duration from a bad shift.
	if got := p.Delay(1000); got < 0 {
		t.Errorf("Delay(1000) = %v, want non-negative", got)
	}
}

func TestLinearMaxAttempts(t *testing.T) {
	p := Linear(100*time.Millisecond, 4)
	if got := p.MaxAttempts(); got != 4 {
		t.Errorf("MaxAttempts() = %d, want 4", got)
	}
}

func TestLinearDelayClampsNonPositiveAttempt(t *testing.T) {
	p := Linear(100*time.Millisecond, 4)
	want := p.Delay(1)
	for _, attempt := range []int{0, -1, -100} {
		if got := p.Delay(attempt); got != want {
			t.Errorf("Delay(%d) = %v, want %v (same as Delay(1))", attempt, got, want)
		}
	}
}

func TestExponentialMaxAttempts(t *testing.T) {
	p := Exponential(100*time.Millisecond, 6)
	if got := p.MaxAttempts(); got != 6 {
		t.Errorf("MaxAttempts() = %d, want 6", got)
	}
}

func TestExponentialDelayClampsNonPositiveAttempt(t *testing.T) {
	p := Exponential(100*time.Millisecond, 6)
	want := p.Delay(1)
	for _, attempt := range []int{0, -1, -100} {
		if got := p.Delay(attempt); got != want {
			t.Errorf("Delay(%d) = %v, want %v (same as Delay(1))", attempt, got, want)
		}
	}
}
