package lifecycle

import (
	"testing"
	"time"
)

func TestBackoffCapsAtPolicyMaximum(t *testing.T) {
	base, cap := 50*time.Millisecond, 180*time.Millisecond
	for i, want := range []time.Duration{base, base * 2, cap, cap, cap} {
		if got := backoff(base, cap, uint(i+1)); got != want {
			t.Errorf("attempt %d: %s, want %s", i+1, got, want)
		}
	}
}
