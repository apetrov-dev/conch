package core

import (
	"time"

	"golang.org/x/sys/unix"
)

// bootEpoch anchors bootNow to the wall clock at start, so readings print as
// dates. Compare them only with other bootNow readings.
var bootEpoch = time.Now().Round(0).Add(-readClock(unix.CLOCK_BOOTTIME))

// bootNow reads CLOCK_BOOTTIME as a time.Time without a monotonic reading.
func bootNow() time.Time { return bootEpoch.Add(readClock(unix.CLOCK_BOOTTIME)) }

func readClock(id int32) time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(id, &ts); err != nil {
		panic("clock_gettime: " + err.Error()) // Linux >= 2.6.39 has both clocks
	}
	return time.Duration(ts.Nano())
}

// bootOffset reads CLOCK_BOOTTIME first: a delay before the second read makes
// the offset smaller, never larger, so a preempted read cannot look like a
// suspend.
func bootOffset() time.Duration {
	b := readClock(unix.CLOCK_BOOTTIME)
	m := readClock(unix.CLOCK_MONOTONIC)
	return b - m
}
