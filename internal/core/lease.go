package core

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// leaseKeeper renews a lease by hand and tracks, on conch's clock
// (CLOCK_BOOTTIME, see clock.go), a bound on how long the lease is certain to
// exist.
//
// A renewal sent at local time t that succeeds with TTL d means etcd extended
// the lease to at least (its receipt time + d), which is no earlier than t + d
// in real time. So "validUntil = send time of the newest successful renewal +
// TTL" is never later than the moment etcd actually expires the lease, provided
// the two clocks run at about the same rate. etcd leader elections only ever
// extend leases, so they cannot invalidate the bound either. The local clock
// must count time spent suspended, which Go's monotonic clock does not.
//
// Anchoring on the send time is the point: a renewal's *response* arrives up to
// one round trip after etcd extended the lease, so a count started there is
// late by that much.
type leaseKeeper struct {
	cli *clientv3.Client
	// perEndpoint, with more than one endpoint, has one client per endpoint.
	// Each renewal goes to all of them at once and the first success counts:
	// a single client keeps sending to a member whose connection hangs (gRPC
	// cannot tell it is dead until its keepalive fires, which etcd limits to
	// once per 5s), and would declare a healthy lease lost.
	perEndpoint []*clientv3.Client
	id          clientv3.LeaseID
	interval    time.Duration
	opTimeout   time.Duration

	mu       sync.Mutex
	lastSent time.Time // send time of the newest successful renewal (conch's clock)
	validTil time.Time // lastSent + granted TTL
	resumed  time.Time // when the last suspend was detected (conch's clock)

	// now is conch's clock (bootNow); replaceable in tests.
	now func() time.Time
	// sleep reports suspends (nil: none are detected, as in most tests).
	sleep *sleepMeter
	// renewNow asks run to renew at once, after a suspend.
	renewNow chan struct{}
	// onSleep, if set, is told of each detected suspend.
	onSleep func(slept time.Duration)
}

// errLeaseGone means etcd no longer has the lease.
var errLeaseGone = errors.New("lease not found")

func grantLease(ctx context.Context, cli *clientv3.Client, ttl time.Duration) (*leaseKeeper, error) {
	k := &leaseKeeper{cli: cli, interval: ttl / 3, opTimeout: ttl / 3, now: clockNow,
		sleep: newSleepMeter(), renewNow: make(chan struct{}, 1)}
	k.sleep.slept() // the baseline
	sent := k.now()
	resp, err := cli.Grant(ctx, int64(ttl.Seconds()))
	if err != nil {
		return nil, err
	}
	k.id = resp.ID
	k.record(sent, resp.TTL)
	return k, nil
}

func (k *leaseKeeper) record(sent time.Time, ttlSeconds int64) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if sent.Before(k.resumed) {
		// Sent before a suspend, answered after: its bound carries the
		// suspend's error as much as the ones observeSleep cut.
		sent = sent.Add(-sleepMargin)
	}
	if sent.After(k.lastSent) {
		k.lastSent = sent
	}
	if v := sent.Add(time.Duration(ttlSeconds) * time.Second); v.After(k.validTil) {
		k.validTil = v
	}
}

// LastSent is the send time of the newest successful renewal (or the grant).
func (k *leaseKeeper) LastSent() time.Time {
	k.observeSleep()
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.lastSent
}

// ValidUntil is the time on conch's clock until which the lease certainly
// exists.
func (k *leaseKeeper) ValidUntil() time.Time {
	k.observeSleep()
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.validTil
}

// validLeft is how long the bound has left, without looking for a suspend.
func (k *leaseKeeper) validLeft() time.Duration {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.validTil.Sub(k.now())
}

// Now reads the clock the bound is kept on.
func (k *leaseKeeper) Now() time.Time { return k.now() }

// observeSleep checks for a suspend since the last look. After one, the bound
// loses sleepMargin (the suspend's length may be short by that much) and run
// renews at once instead of waiting for its ticker, which stood still while the
// host slept. Every reader of the bound looks first, so none acts on a bound
// that a suspend has made stale.
func (k *leaseKeeper) observeSleep() {
	slept := k.sleep.slept()
	if slept == 0 {
		return
	}
	k.mu.Lock()
	k.resumed = k.now()
	k.lastSent = k.lastSent.Add(-sleepMargin)
	k.validTil = k.validTil.Add(-sleepMargin)
	k.mu.Unlock()
	if k.onSleep != nil {
		k.onSleep(slept)
	}
	select {
	case k.renewNow <- struct{}{}:
	default:
	}
}

func (k *leaseKeeper) renew(ctx context.Context) error {
	sent := k.now()
	cctx, cancel := context.WithTimeout(ctx, k.opTimeout)
	defer cancel()
	clis := k.perEndpoint
	if len(clis) == 0 {
		clis = []*clientv3.Client{k.cli}
	}
	type result struct {
		ttl int64
		err error
	}
	results := make(chan result, len(clis))
	for _, c := range clis {
		go func() {
			resp, err := c.KeepAliveOnce(cctx, k.id)
			if err == nil && resp.TTL <= 0 {
				err = rpctypes.ErrLeaseNotFound
			}
			if err != nil {
				results <- result{err: err}
				return
			}
			results <- result{ttl: resp.TTL}
		}()
	}
	var firstErr error
	gone := false
	for range clis {
		r := <-results
		if r.err == nil {
			k.record(sent, r.ttl) // the first success; the others are cancelled
			return nil
		}
		if errors.Is(r.err, rpctypes.ErrLeaseNotFound) {
			gone = true
		}
		if firstErr == nil {
			firstErr = r.err
		}
	}
	if gone {
		return errLeaseGone
	}
	return firstErr
}

// close closes the per-endpoint renewal clients.
func (k *leaseKeeper) close() {
	for _, c := range k.perEndpoint {
		_ = c.Close()
	}
}

// run renews every interval until ctx ends or etcd reports the lease gone,
// which it returns. Transient failures are retried on the next tick; deciding
// when the lease counts as lost is the caller's job (see monitorLease).
func (k *leaseKeeper) run(ctx context.Context, onErr func(error)) error {
	t := time.NewTicker(k.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		case <-k.renewNow: // nil in tests that build a keeper by hand: never ready
			t.Reset(k.interval)
		}
		if err := k.renew(ctx); err != nil {
			if errors.Is(err, errLeaseGone) {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			onErr(err)
		}
	}
}
