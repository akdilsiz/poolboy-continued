# Changelog

## 1.6.1

Two new pool options. Both are off by default, and without them the pool
behaves as in 1.6.0. Restart the pool to upgrade; hot upgrades are not
supported.

### Added

- `overflow_ttl` keeps a returned worker for a while when the pool is above its
  base size, instead of stopping it at once. This helps when the load stays just
  above `size` and starting a worker is expensive, for example because it opens
  a connection.
- `initial_start` with the value `optional` lets the pool start even if some of
  its initial workers cannot. The pool then retries as it does for a lost
  worker, and `health/1` shows how many are missing.

## 1.6.0

First release of Poolboy Continued, compared with Poolboy 1.5.2. The Hex
package is `poolboy_continued`; the OTP application is still `poolboy`.

### Before you upgrade

- Run callers and pool on the same version. Drain and restart for both
  upgrade and rollback; hot upgrades and mixed versions are not supported.
- A lost worker that cannot be replaced used to stop the pool, so its
  supervisor restarted it. The pool now stays up. If you used that restart as
  an alarm, watch `health/1` or the logged warning instead.
- Callers used to exit with a nested `badmatch` when a worker could not start.
  They now exit with `worker_start_failed`. Change code that matches the old
  reason.
- With the `fifo` strategy, workers are first handed out in start order (1.5.2
  used the reverse), and a replacement goes to the back of the idle queue. The
  order for `lifo` is unchanged.

### Added

- `checkout_lease/3` and `checkin/3` identify one checkout, so that a late
  return cannot release a worker that was lent again. `checkin/2` works as
  before.
- `health/1` returns `#{state => ok | repairing | paused, missing => N}`.
- `child_spec/4` can return the child specification as a map.

### Changed

- When a lost worker cannot be replaced, the pool and all other leases stay.
  The pool retries after 100, 500 and 2000 ms. After that it logs one warning
  and starts workers on demand. Once a start succeeds, the other missing
  workers follow 100 ms apart.
- When an extra worker above the base size cannot start, only the caller that
  asked for it exits. The pool and all other leases stay.
- A worker's `start_link/1` may return `{ok, Pid, Info}`; `Info` is ignored.
  `ignore` counts as a failed start.
- Checkouts from a large idle `fifo` pool are faster. In two synthetic runs
  with 256 idle workers, throughput was 12% and 14% higher.
- The license declared for the package is `Unlicense` only. The original ISC
  notice is included.

### Fixed

- Cancel and `DOWN` messages without a valid reference are ignored. They could
  release another caller's worker or stop the pool.

### Known limits

- Starts of extra workers have no cooldown: while a worker module keeps
  failing, each checkout with a free overflow slot makes one attempt.
- The queue of waiting callers has no upper bound.
- A second `checkin/2` for the same worker can still release a later
  `checkout/3` of that worker. Use the lease functions if this matters.
