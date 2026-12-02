package lifecycle

import "time"

type Clock interface {
	Now() time.Time
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

type Limits struct {
	Tick time.Duration
	// MaxStarting bounds how many created children may await readiness at
	// the same time. The default of one starts children strictly one at a
	// time.
	MaxStarting int
}

func (limits Limits) withDefaults() Limits {
	if limits.Tick == 0 {
		limits.Tick = 25 * time.Millisecond
	}
	if limits.MaxStarting == 0 {
		limits.MaxStarting = 1
	}
	return limits
}

func backoff(base, maximum time.Duration, failures uint) time.Duration {
	delay := base
	for attempts := uint(1); attempts < failures && delay < maximum; attempts++ {
		if delay > maximum/2 {
			return maximum
		}
		delay *= 2
	}
	return min(delay, maximum)
}
