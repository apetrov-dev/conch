//go:build !linux

package core

import "time"

// Without CLOCK_BOOTTIME conch cannot see a suspend: its clock is Go's own
// monotonic clock, as before, and the offset never moves.

var (
	bootEpoch = time.Now().Round(0)
	bootStart = time.Now()
)

func bootNow() time.Time { return bootEpoch.Add(time.Since(bootStart)) }

func bootOffset() time.Duration { return 0 }
