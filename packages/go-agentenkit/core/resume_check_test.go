package core

import (
	"testing"
	"time"
)

// The resume-check flag must always lapse before its check runs, or a check
// that meets a live holder could not arm the next one.
func TestResumeCheckTimes_TheFlagLapsesBeforeTheCheck(t *testing.T) {
	for _, c := range []struct{ lease, flag, delay time.Duration }{
		{time.Second, time.Second, 2 * time.Second},
		{2 * time.Second, time.Second, 2 * time.Second},
		{4 * time.Second, 3 * time.Second, 4 * time.Second},
		{2 * time.Minute, 90 * time.Second, 2 * time.Minute},
	} {
		flag, delay := resumeCheckTimes(c.lease)
		if flag != c.flag || delay != c.delay {
			t.Fatalf("lease %s: flag %s delay %s, want %s %s", c.lease, flag, delay, c.flag, c.delay)
		}
		if delay < flag+time.Second {
			t.Fatalf("lease %s: the check comes before the flag lapses", c.lease)
		}
	}
}
