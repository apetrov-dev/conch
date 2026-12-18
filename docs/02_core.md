# 02 — Shared core spec

Everything every tool inherits. This file is authoritative; `00_design.md` sketches.

## 1. Connection & Logging

| Flag | Env | Default |
| :--- | :--- | :--- |
| `--endpoints` | `CONCH_ENDPOINTS` | `localhost:2379` |
| `--dial-timeout` | `CONCH_DIAL_TIMEOUT` | `5s` |
| `--quiet` | — | `false` |
| `--cacert` | `CONCH_CACERT` | — (CA that signed etcd's server certificate) |
| `--cert` / `--key` | `CONCH_CERT` / `CONCH_KEY` | — (client certificate, for `--client-cert-auth` etcd) |
| `--user` | `CONCH_USER` | — (etcd auth) |
| `--password-file` | `CONCH_PASSWORD_FILE` | — (or `CONCH_PASSWORD`; never a flag, it would show in `ps`) |

By default conch talks plain HTTP, unauthenticated, which matches the home cluster's etcd.
With `--cacert` (and `--cert`/`--key` when etcd requires client certificates) it uses TLS:
give `https://` endpoints. With `--user` it authenticates with etcd's user/password auth.
The two combine. Every client conch opens uses the same settings (`core.ClientConfig`). A bad
combination is refused at startup with exit **64**: `--cert` without `--key`, `--user` without
a password, or an unreadable file. If etcd can't be used (down, the wrong scheme, TLS or auth refused): exit **69**
without side effects. The one-shot commands (`elect --who/--assert`, the probe before
`--watch`, `sema --who`, `cron add/rm/ls`) give up after `max(2 × --dial-timeout, 2s)`. Before
2026-10-08 they had no deadline and hung, because clientv3 dials lazily and retries an RPC until
its context ends.

## 2. Session (lease)

| Flag | Env | Default |
| :--- | :--- | :--- |
| `--ttl` | `CONCH_TTL` | `10s` |

* One lease per process, granted and renewed by conch itself every TTL/3
  (`internal/core/lease.go`), with one `concurrency.Session` built on it (`WithLease`)
  for elections, semaphores and locks. The session's own keepalive stream runs too;
  extra renewals only extend the lease.
* **Validity bound:** conch records the local **send** time of each renewal, on
  `CLOCK_BOOTTIME` (§2.2).
  etcd extends the lease from when it *receives* the request, so
  `ValidUntil = send time of the newest successful renewal + granted TTL` is never later
  than the real server-side expiry (`CoreSession.ValidUntil`). Counting from when a
  *response* arrives would be late by up to one round trip, which is what conch did before
  2026-10-07.
* **Loss detection:** `<-session.Done()`, *or* etcd reports the lease gone, *or* no renewal
  sent in the last `detect` has succeeded (`CoreSession.LossAt`), whichever fires first.
  We do not wait out the TTL: ambiguity is loss (principle 3).
* The session's lease ID and TTL are logged at acquisition.

### 2.1 Kill-after must fit inside the TTL

The wrapper declares the lease lost **detect = TTL/3 + margin** after the newest
successful renewal was *sent* (margin = half the interval, or 1.5s when the interval is
≤ 2s): 5s at TTL 10s, 15s at TTL 30s. etcd cannot expire the lease earlier than one TTL
after that same send instant, so both counts start together. A child that ignores
SIGTERM is SIGKILLed at `detect + kill-after`, so for it to be dead before a rival can
start:

```
detect + kill-after + 1s < TTL
```

At startup `elect` and `sema` check this (`core.FitKillAfter`, one source of truth with
the lease monitor via `core.LossDetectTimeout`):

* `--kill-after` **not given** and the 5s default doesn't fit ⇒ the default is lowered to
  `(TTL − detect) / 2` (2.5s at TTL 10s, 1.25s at TTL 6s), logged at INFO.
* `--kill-after` **given explicitly** and it doesn't fit ⇒ kept, with a WARN naming the
  inequality.
* TTL too small for any delay to fit (below ~6s) ⇒ 5s kept, WARN.

Measured with a partitioned leader whose child traps SIGTERM: at TTL 10s and
kill-after 5s the child died ~0.1–0.5s before the rival started (zero designed slack);
with the lowered 2.5s default, ~2.9s before. At TTL 30s the default already fits (~10s).

The 1s slack also covers clock-rate differences: 1% of any TTL up to 100s
(`TestKillDeadlineSurvivesClockSkew`). Measured against a real etcd at TTL 3s over six
rounds, `ValidUntil` preceded the server-side expiry by 296–493 ms, and loss was declared
~0.8–1.0s before it (`TestValidityBoundNeverExceedsServerExpiry`).
`conchd` passes a fixed 5s; its tick claims don't depend on the lease, so no rival
waits on it.

### 2.2 Suspend: the clock must count it

Every lease deadline (the bound, loss detection, the fence guardian, the watchdog's
fitness) is kept on `CLOCK_BOOTTIME` (`internal/core/clock.go`). Go's monotonic clock is
`CLOCK_MONOTONIC` on Linux, which **stops while the kernel is suspended**. Before
2026-12-18 conch used it, and a holder suspended for longer than its lease kept the same
seconds left on resume while etcd had already expired the lease. It ran on until the next
renewal failed, up to TTL/3 later. A 100 s GCE guest suspend in pagurus's chaos runs gave
0.8–4.5 s of a second copy.

* **Waits are polled.** Go's timers run on `CLOCK_MONOTONIC` too, so a timer set for a
  deadline wakes as late as the suspend was long. Loss detection and the guardian re-read
  the deadline at least every 100 ms (`pollStep`). After a suspend that outlasted the
  lease, the loss is declared and the fence starts within ~100 ms of resume.
* **Suspend detection.** `CLOCK_BOOTTIME − CLOCK_MONOTONIC` changes only on a suspend.
  When it grows by more than 50 ms, conch logs `suspend-detected` (`slept`, `valid_for`)
  and renews at once instead of at its next tick. It also takes 1 s off the bound until a
  renewal sent after resume answers. The kernel adds the suspend's length from the
  persistent clock, which on bare metal is often an RTC with 1 s resolution. A renewal
  sent before the suspend and answered after it gets the same 1 s off.
* **A short suspend keeps the lease.** If the bound is still ahead after resume, nothing is
  fenced. The immediate renewal confirms the lease or finds it gone.
* **Not covered:** a hypervisor that stops a VM without telling the guest (QEMU stop/cont,
  some live-migration blackouts). The guest's `CLOCK_BOOTTIME` stops too, no clock inside
  the guest can see the pause, and the next failed renewal is the first sign, as before.

Tests: `internal/core/suspend_test.go` stages a suspend by moving conch's clock and the
boot/monotonic offset forward while Go's timers run on, which is what a real suspend
looks like to a process after resume. Against a real etcd, a 30 s suspend of a 9 s
lease ends the session within one poll (`TestSuspendEndsTheSessionAtOnce`), and a 3 s
suspend of a 30 s lease keeps it and renews at once (`TestShortSuspendKeepsTheSession`).

## 3. Holder identity

The value stored at any held key is one-line JSON:

```json
{"host":"node2","pid":4242,"started":"2026-06-12T10:15:00Z","cmd":"my-daemon --port 8080"}
```

`cmd` is the child argv joined, truncated to 256 bytes; absent for pure CLI queries.

## 4. Supervision loop

The single code path used by `elect`, `sema`, and `conchd`:

1. Acquire hold (tool-specific). Record etcd **revision** of acquisition.
2. Start child in its **own process group** (`Setpgid`), on conch's stdout/stderr — if either
   has become unusable (nil or closed, so the child would start with that fd closed and exit
   on its first write), on the ones conch started with instead, logging ERROR
   `child-stdio-unusable` — with the inherited environment plus:

   | Var | Value |
   | :--- | :--- |
   | `CONCH_NAME` | office / semaphore / job name |
   | `CONCH_REV` | acquisition revision — the fencing token |
   | `CONCH_LEASE` | lease ID (hex) |
3. Wait on **either** child exit **or** loss signal:
   * Child exits first ⇒ release hold cleanly, exit with the child's code.
   * Loss first ⇒ SIGTERM the process group; after `--kill-after` (default `5s`, lowered
     to fit the TTL — §2.1) SIGKILL the group; reap; exit **70**.
4. SIGINT/SIGTERM to the wrapper: forward SIGTERM to the group, wait (same kill-after
   escalation), release hold, exit with the child's code.

No restart logic lives in the core; `--restart` loops *around* it (per-tool).

### 4.1 What the kill reaches — and what it doesn't

* **Wrapper killed outright (SIGKILL, OOM killer).** The wrapper can't clean up, so on
  Linux the child (and each hook) is started with `Pdeathsig: SIGKILL`: the kernel kills
  it when the wrapper dies. This covers the **direct child only** — its own descendants
  are not signalled, though they stay in its process group. Never call `cmd.Start`
  under `runtime.LockOSThread`: `Pdeathsig` fires when the *forking thread* exits, and
  Go retires locked threads when their goroutine exits, which would kill healthy
  children at random. No equivalent exists outside Linux.
* **Descendants that leave the process group** (`setsid`, double-fork, daemonizing)
  survive the group kill on loss. conch does not track them (no cgroups, no `/proc`
  walking — out of scope by design). Don't daemonize under conch; run conch as the
  **main process of a systemd unit**, so the default `KillMode=control-group` catches
  escapees when the unit stops.
* **Wrapper paused** (SIGSTOP, VM freeze, swap storm). A paused process can't notice it
  lost the lease, and nothing in the wrapper can fix that: the child keeps running while
  a successor starts. The only remedy is **fencing**: pass `CONCH_REV` to whatever the
  child writes to, and have it reject writes carrying an older revision.

## 5. Exit codes (public API)

| Code | Meaning |
| :--- | :--- |
| child's code | child ran to completion while the hold was kept |
| **64** | usage error |
| **69** | etcd unreachable / no session could be established |
| **70** | hold lost while child was running (child was killed) |
| **75** | could not acquire: `--nonblock` set, or `--wait` exhausted |
| **143** | withdrawn: SIGTERM/SIGINT while still waiting to acquire (nothing ran; a queued key is deleted at once) |
| **71** | `elect --fence`: the fence did not confirm within its budget; what it fences may still run (`03_elect.md` § Fencing) |

Codes chosen from `sysexits.h`; 75 = `EX_TEMPFAIL` matches `flock -n` conventions in
spirit (retryable), 70 = `EX_SOFTWARE` (the run is tainted).

## 6. Key schema (public API, versioned)

All keys live under `/conch/v1/`:

```
/conch/v1/elect/<office>/...                # managed by concurrency.Election
/conch/v1/sema/<name>/<max>/<leaseID>       # one leased key per holder/waiter
/conch/v1/cron/job/<name>                   # job spec JSON
/conch/v1/cron/fire/<name>/<tick-unix>      # per-tick claim (create-once race)
/conch/v1/cron/result/<name>/<tick-unix>    # result JSON, TTL ~3 days
```

A breaking change to schema or semantics ⇒ `/conch/v2/`; tools never read across
versions. Debuggable by design: `etcdctl get --prefix /conch/v1/ ` tells you everything.

## 7. Logging

`log/slog`, text handler, stderr. One line per state transition:
`acquired`, `lost`, `child-start`, `child-exit`, `term-sent`, `kill-sent`, `released` —
each with `name`, `rev`, and timing. `--quiet` suppresses everything below WARN (for
cron-driven invocations). Nothing else is ever written to stderr in the happy path.
