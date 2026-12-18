package core

import (
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// conch's clock for lease deadlines.
//
// Go's monotonic clock is CLOCK_MONOTONIC on Linux, which stops while the
// kernel is suspended. A lease bound kept on it is wrong after a suspend: it
// still shows the seconds left at the moment of suspend while etcd's lease ran
// out in real time, and the holder carries on until a renewal fails, up to one
// renewal interval after resume (pagurus chaos run, 2026-12-18: 0.8–4.5 s of a
// second copy after a 100 s guest suspend).
//
// CLOCK_BOOTTIME is CLOCK_MONOTONIC plus the time spent suspended, so every
// lease deadline (the bound, loss detection, the guardian, the watchdog's
// fitness) is kept on it. A hypervisor that stops a guest without telling it
// stops CLOCK_BOOTTIME too; no clock inside the guest can see that, and only a
// failed renewal does.

// pollStep bounds every wait on a lease deadline. Go's timers run on
// CLOCK_MONOTONIC, so a timer set for a deadline wakes up to the length of a
// suspend late; a wait re-reads conch's clock at least this often instead.
const pollStep = 100 * time.Millisecond

// sleepThreshold is how much CLOCK_BOOTTIME must gain on CLOCK_MONOTONIC to
// count as a suspend. The offset between them changes only on a suspend; the
// threshold absorbs reads taken far apart.
const sleepThreshold = 50 * time.Millisecond

// sleepMargin is taken off the lease bound after a detected suspend, until a
// renewal sent after it answers. The kernel adds the suspend's length to
// CLOCK_BOOTTIME from the persistent clock, which on bare metal is often an
// RTC with one-second resolution, so the length can be short by up to 1 s.
const sleepMargin = time.Second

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

// sleepMeter reports time the host spent suspended since it was last asked.
type sleepMeter struct {
	mu   sync.Mutex
	base time.Duration // the largest BOOTTIME − MONOTONIC seen
	init bool
	read func() time.Duration // BOOTTIME − MONOTONIC; replaceable in tests
}

func newSleepMeter() *sleepMeter { return &sleepMeter{read: clockOffset} }

// clockNow and clockOffset are what new sessions read; tests replace both to
// stage a suspend.
var (
	clockNow    = bootNow
	clockOffset = bootOffset
)

// bootOffset reads CLOCK_BOOTTIME first: a delay before the second read makes
// the offset smaller, never larger, so a preempted read cannot look like a
// suspend.
func bootOffset() time.Duration {
	b := readClock(unix.CLOCK_BOOTTIME)
	m := readClock(unix.CLOCK_MONOTONIC)
	return b - m
}

// slept returns how long the host was suspended since the previous call, or 0
// below sleepThreshold. A nil meter never reports a suspend.
func (m *sleepMeter) slept() time.Duration {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	off := m.read()
	if !m.init {
		m.base, m.init = off, true
		return 0
	}
	gain := off - m.base
	if gain <= 0 {
		return 0
	}
	m.base = off
	if gain < sleepThreshold {
		return 0
	}
	return gain
}

// untilStep is how long to wait for a deadline that is left away on conch's
// clock: at most pollStep, so the deadline is re-read after a suspend.
func untilStep(left time.Duration) time.Duration {
	if left > pollStep {
		return pollStep
	}
	if left < 0 {
		return 0
	}
	return left
}
