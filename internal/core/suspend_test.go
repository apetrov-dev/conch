package core

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apetrov-dev/conch/internal/testutil"
)

// stagedClock stands in for a suspend: it moves conch's clock (and the
// BOOTTIME − MONOTONIC offset with it) forward at once, while Go's timers,
// which run on CLOCK_MONOTONIC, carry on as if nothing happened. That is what
// a real suspend looks like to a process after resume.
type stagedClock struct{ skew atomic.Int64 }

func (c *stagedClock) now() time.Time          { return bootNow().Add(time.Duration(c.skew.Load())) }
func (c *stagedClock) offset() time.Duration   { return bootOffset() + time.Duration(c.skew.Load()) }
func (c *stagedClock) suspend(d time.Duration) { c.skew.Add(int64(d)) }

// install makes new sessions read c; restored at the end of the test.
func (c *stagedClock) install(t *testing.T) {
	t.Helper()
	oldNow, oldOff := clockNow, clockOffset
	clockNow, clockOffset = c.now, c.offset
	t.Cleanup(func() { clockNow, clockOffset = oldNow, oldOff })
}

func TestBootClocksAreReadable(t *testing.T) {
	a := bootNow()
	time.Sleep(20 * time.Millisecond)
	if d := bootNow().Sub(a); d < 20*time.Millisecond || d > time.Second {
		t.Fatalf("bootNow advanced %v over a 20ms sleep", d)
	}
	if d := bootNow().Sub(time.Now()); d < -time.Second || d > time.Second {
		t.Fatalf("bootNow is %v from the wall clock; it is anchored to it at start", d)
	}
	// Equal on a host never suspended; read in that order, a hair below 0.
	if off := bootOffset(); off < -time.Millisecond {
		t.Fatalf("CLOCK_BOOTTIME %v behind CLOCK_MONOTONIC", -off)
	}
}

// TestSleepMeter: a gain of the offset over the threshold is a suspend,
// reported once; smaller gains and a read that came out low are not.
func TestSleepMeter(t *testing.T) {
	var off time.Duration
	m := &sleepMeter{read: func() time.Duration { return off }}
	if m.slept() != 0 {
		t.Fatal("the first read is the baseline")
	}
	off += 10 * time.Millisecond
	if s := m.slept(); s != 0 {
		t.Fatalf("10ms reported as a suspend: %v", s)
	}
	off -= 5 * time.Millisecond // a preempted read comes out low
	if s := m.slept(); s != 0 {
		t.Fatalf("a low read reported as a suspend: %v", s)
	}
	off += 5*time.Millisecond + 100*time.Second
	if s := m.slept(); s != 100*time.Second {
		t.Fatalf("slept = %v, want 100s", s)
	}
	if s := m.slept(); s != 0 {
		t.Fatalf("one suspend reported twice: %v", s)
	}
	if (*sleepMeter)(nil).slept() != 0 {
		t.Fatal("a nil meter reported a suspend")
	}
}

// TestSuspendCutsTheBound: after a suspend the bound loses sleepMargin, a
// renewal is asked for at once, and a renewal sent before the suspend but
// answered after it cannot restore the margin.
func TestSuspendCutsTheBound(t *testing.T) {
	c := &stagedClock{}
	k := &leaseKeeper{now: c.now, sleep: &sleepMeter{read: c.offset}, renewNow: make(chan struct{}, 1)}
	k.sleep.slept()
	before := c.now()
	k.record(before, 20)
	c.suspend(5 * time.Second) // shorter than the lease: it stays ours
	if got, want := k.ValidUntil(), before.Add(20*time.Second-sleepMargin); !got.Equal(want) {
		t.Fatalf("ValidUntil = %v after the suspend, want %v", got, want)
	}
	select {
	case <-k.renewNow:
	default:
		t.Fatal("no immediate renewal asked for")
	}
	k.record(before.Add(time.Millisecond), 20) // sent before, answered after
	if got, want := k.ValidUntil(), before.Add(time.Millisecond+20*time.Second-sleepMargin); !got.Equal(want) {
		t.Fatalf("a pre-suspend renewal moved the bound to %v, want %v", got, want)
	}
	after := c.now()
	k.record(after, 20)
	if got, want := k.ValidUntil(), after.Add(20*time.Second); !got.Equal(want) {
		t.Fatalf("a renewal sent after resume gave %v, want %v", got, want)
	}
}

// TestGuardFenceFiresRightAfterSuspend: the guardian waits 10s for its
// deadline; a 100s suspend passes it, and it must fire within about pollStep,
// not when its timer, which stood still, runs out.
func TestGuardFenceFiresRightAfterSuspend(t *testing.T) {
	c := &stagedClock{}
	k := &leaseKeeper{now: c.now, sleep: &sleepMeter{read: c.offset}, renewNow: make(chan struct{}, 1)}
	k.sleep.slept()
	budget := 500 * time.Millisecond
	k.record(c.now(), 0)
	k.mu.Lock()
	k.validTil = c.now().Add(budget + fenceSlack + 10*time.Second)
	k.mu.Unlock()
	sess := &CoreSession{keeper: k}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fire := guardFence(ctx, sess, budget)
	time.Sleep(300 * time.Millisecond)
	select {
	case <-fire:
		t.Fatal("fired before the suspend")
	default:
	}
	c.suspend(100 * time.Second)
	start := time.Now()
	select {
	case <-fire:
		if took := time.Since(start); took > pollStep+200*time.Millisecond {
			t.Fatalf("fired %v after resume, want within ~%v", took, pollStep)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("guardian did not fire after a suspend that outlasted the lease")
	}
}

// TestWatchdogUnfitRightAfterSuspend: the watchdog's fitness reads the same
// clock, so a suspend past the fence deadline makes it unfit at once.
func TestWatchdogUnfitRightAfterSuspend(t *testing.T) {
	c := &stagedClock{}
	k := &leaseKeeper{now: c.now, sleep: &sleepMeter{read: c.offset}}
	k.sleep.slept()
	k.validTil = c.now().Add(time.Minute)
	w := NewWatchdog("unused", time.Second, "", 0, quietLog())
	w.Holding(&CoreSession{keeper: k}, time.Second)
	if ok, why := w.Fit(); !ok {
		t.Fatalf("unfit before the suspend: %s", why)
	}
	c.suspend(2 * time.Minute)
	if ok, _ := w.Fit(); ok {
		t.Fatal("fit after a suspend past the lease")
	}
}

// TestSuspendEndsTheSessionAtOnce is the chaos finding end to end against a
// real etcd: the host sleeps longer than the TTL with its network gone, and
// on resume the session must count as lost within about pollStep, not after
// the next renewal tick (up to TTL/3 later; 0.8–4.5 s of overlap on GCE).
func TestSuspendEndsTheSessionAtOnce(t *testing.T) {
	c := &stagedClock{}
	c.install(t)
	etcd, err := testutil.StartEtcd(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer etcd.Stop()
	px, err := testutil.StartProxy(strings.TrimPrefix(etcd.ClientURL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer px.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ttl := 9 * time.Second // renewals every 3s, loss after 4.5s
	sess, err := NewCoreSession(ctx, []string{px.Addr()}, time.Second, ttl, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	guard := guardFence(ctx, sess, 2*time.Second)

	time.Sleep(500 * time.Millisecond)
	px.Blackhole(true) // asleep, nothing reaches etcd
	c.suspend(30 * time.Second)
	start := time.Now()
	select {
	case <-sess.DoneCh:
	case <-time.After(3 * time.Second):
		t.Fatal("session still held 3s after a 30s suspend of a 9s lease")
	}
	if took := time.Since(start); took > pollStep+300*time.Millisecond {
		t.Fatalf("loss declared %v after resume, want within ~%v", took, pollStep)
	}
	select {
	case <-guard:
	case <-time.After(pollStep + 300*time.Millisecond):
		t.Fatal("guardian did not fire after resume")
	}
}

// TestShortSuspendKeepsTheSession: a suspend shorter than the time left keeps
// the lease, and the keeper renews at once instead of at its next tick.
func TestShortSuspendKeepsTheSession(t *testing.T) {
	c := &stagedClock{}
	c.install(t)
	etcd, err := testutil.StartEtcd(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer etcd.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ttl := 30 * time.Second // renewals every 10s
	sess, err := NewCoreSession(ctx, []string{etcd.ClientURL}, time.Second, ttl, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	time.Sleep(300 * time.Millisecond)
	c.suspend(3 * time.Second)
	resumed := sess.Now()
	sess.ValidUntil() // a reader notices the suspend, as the guardian would
	deadline := time.Now().Add(2 * time.Second)
	for sess.keeper.LastSent().Before(resumed) {
		if time.Now().After(deadline) {
			t.Fatal("no renewal within 2s of resume; the next tick was 10s away")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-sess.DoneCh:
		t.Fatal("a 3s suspend ended a 30s lease")
	default:
	}
}
