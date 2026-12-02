package lifecycle2

import "time"

type Clock interface {
	Now() time.Time
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

type Limits struct {
	Tick time.Duration
}

func (limits Limits) withDefaults() Limits {
	if limits.Tick == 0 {
		limits.Tick = 25 * time.Millisecond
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
