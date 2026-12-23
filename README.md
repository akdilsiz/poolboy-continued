# Poolboy Continued

[![Codacy Badge](https://app.codacy.com/project/badge/Grade/39aa6ca4635b4ce9ba84b02c74832b29)](https://app.codacy.com/gh/akdilsiz/poolboy-continued/dashboard?utm_source=gh&utm_medium=referral&utm_content=&utm_campaign=Badge_grade)
[![CircleCI](https://dl.circleci.com/status-badge/img/gh/akdilsiz/poolboy-continued/tree/master.svg?style=svg)](https://dl.circleci.com/status-badge/redirect/gh/akdilsiz/poolboy-continued/tree/master)
[![Coverage Status](https://coveralls.io/repos/github/akdilsiz/poolboy-continued/badge.svg)](https://coveralls.io/github/akdilsiz/poolboy-continued)
[![Hex.pm](https://img.shields.io/hexpm/v/poolboy_continued.svg)](https://hex.pm/packages/poolboy_continued)
[![Hex.pm](https://img.shields.io/hexpm/dt/poolboy_continued.svg)](https://hex.pm/packages/poolboy_continued)

Poolboy Continued is an independently maintained fork of
[Poolboy](https://github.com/devinus/poolboy), a worker pool for Erlang/OTP.
It lets an application share a bounded number of worker processes across
many callers. A worker might own a database connection, for example, while
Poolboy decides which caller gets to use it next.

[akdilsiz](https://github.com/akdilsiz) maintains this fork. Development
focuses on worker lifecycle, failure handling and compatibility with
existing Poolboy callers.

## Using this fork

The Hex package is `poolboy_continued`. The OTP application remains
`poolboy`, so Erlang callers still use `poolboy:checkout/1` and
`poolboy:transaction/2`.

With Rebar3, use this entry in the `deps` list of your application's
`rebar.config`:

```erlang
{poolboy, "1.6.1", {pkg, poolboy_continued}}
```

With Mix, use this entry in `deps` instead:

```elixir
{:poolboy, "~> 1.6", hex: :poolboy_continued}
```

The first name is the OTP application; `pkg` or `hex:` selects the Hex
package. Replace the original dependency rather than adding both. Check
transitive dependencies so only one provider of `poolboy` is loaded. In
Mix, you may need `override: true` when another dependency also asks for
`poolboy`.

## Start a pool

Supply a worker module that implements the
[`poolboy_worker` callback](src/poolboy_worker.erl). Its `start_link/1`
receives the worker arguments, not the pool options. In this example,
`db_worker` is your application's worker. It opens a connection when it
starts and handles `{squery, Sql}` requests.

```erlang
PoolArgs = [{name, {local, db_pool}},
            {worker_module, db_worker},
            {size, 5},
            {max_overflow, 2}],
WorkerArgs = [],
{ok, Pool} = poolboy:start_link(PoolArgs, WorkerArgs).
```

For a supervised application, use a child specification **instead of**
starting the same named pool yourself. Add the result to your supervisor's
children. `child_spec/3` returns a tuple; `/4` also supports a map.

```erlang
poolboy:child_spec(db_pool, PoolArgs, WorkerArgs, map).
```

## Borrow a worker

Prefer `transaction/3` for a scoped checkout. It returns the worker in an
`after` block, even if the callback raises. The last argument bounds the
checkout, not the work inside the callback. The worker call below has its
own timeout.

```erlang
poolboy:transaction(db_pool, fun(Worker) ->
    gen_server:call(Worker, {squery, <<"SELECT 1">>}, 2000)
end, 500).
```

For explicit admission control, use `checkout/3` with `Block = false`.
Handle `full` before using the result as a PID. Return each lease once.

```erlang
case poolboy:checkout(db_pool, false, 500) of
    full ->
        {error, busy};
    Worker when is_pid(Worker) ->
        try
            gen_server:call(Worker, {squery, <<"SELECT 1">>}, 2000)
        after
            poolboy:checkin(db_pool, Worker)
        end
end.
```

`false` skips the waiting queue when the pool is full. It does not skip
starting an overflow worker if a slot is available. Starting a worker can
take time. A checkout timeout exits the caller rather than returning `full`.

Checkin is asynchronous. A caller timeout does not cancel a request already
sent to a worker. The worker must keep late replies separate from new work;
do not automatically replay a write whose outcome is unknown.

### Return a specific lease

Use `checkout_lease/3` when a late return could refer to a worker that has
already been reassigned. Keep the reference paired with its worker:

```erlang
case poolboy:checkout_lease(db_pool, false, 500) of
    full ->
        {error, busy};
    {Worker, LeaseRef} ->
        try
            gen_server:call(Worker, {squery, <<"SELECT 1">>}, 2000)
        after
            poolboy:checkin(db_pool, Worker, LeaseRef)
        end
end.
```

Each successful checkout gets a fresh reference, even for the same caller
and worker. A delegate can return the pair, but the pool still monitors the
original borrower. `checkin/3` is asynchronous: `ok` does not confirm that
the pool accepted the return. A stale reference, a different worker's
reference or a PID-only return cannot release a reference-based lease.
A reference identifies a checkout, not a user or a completed operation.

Keep caller and manager versions matched. Drain and restart on upgrade and
rollback. Do not retry a failed lease checkout through the PID-only API.
Successful `checkout/3`, `checkin/2` and `transaction/3` calls retain their
original contract. A failed worker start is described in
[When a worker cannot start](#when-a-worker-cannot-start).
A duplicate PID-only return can still release a later PID-only checkout.

## Pool options

| Option | Default | Meaning |
| --- | --- | --- |
| `worker_module` | Required | Module that starts each worker. |
| `name` | Unnamed | Registration name, for example `{local, db_pool}`. An unnamed pool is addressed by PID. |
| `size` | `5` | Base number of workers started with the pool. |
| `max_overflow` | `10` | Extra workers allowed when none are idle. Set to `0` for a fixed-size pool. |
| `strategy` | `lifo` | Choose the most recently returned idle worker (`lifo`) or the oldest (`fifo`). |
| `overflow_ttl` | `0` | Milliseconds to keep unused workers above `size`. `0` stops them on return. Since 1.6.1. |
| `initial_start` | `required` | With `optional`, the pool starts even if initial workers cannot. Since 1.6.1. |

Waiting callers are served in FIFO order regardless of the idle strategy.
A returned worker goes to the next waiter first. If nobody is waiting and
the pool is above its base size, the returning worker is retired, even if
it was one of the original workers. `overflow_ttl` changes that.

When upgrading from 1.5.2, the idle order for `lifo` is unchanged. For
`fifo`, the first round after start hands workers out in start order
(1.5.2 used the reverse), and a replacement for a lost worker goes to
the back instead of the front. Do not rely on a specific worker being next.

`poolboy:status(Pool)` returns `{State, Idle, Overflow, CheckedOut}`. For
example, `{ready, 5, 0, 0}` means five idle workers and no outstanding
leases. The last field is not the number of waiting callers.

`poolboy:health(Pool)` tells you whether workers are missing, which
`status/1` does not show:

```erlang
#{state := ok, missing := 0} = poolboy:health(db_pool).
```

`state` is `ok`, `repairing` (the pool is retrying) or `paused` (the retries
failed). `missing` is the number of workers the pool still has to replace.
`paused` lasts until a checkout needs a new worker and gets one. Both calls
wait while a worker is starting, so a slow start can make them time out.

### Keep extra workers for a while

If the load stays just above `size`, the pool can stop and start a worker on
nearly every call. When each worker opens a connection, that is one new
connection per call. With `overflow_ttl` such a worker stays idle and serves the
next caller:

```erlang
PoolArgs = [{name, {local, db_pool}},
            {worker_module, db_worker},
            {size, 15},
            {max_overflow, 2},
            {overflow_ttl, 5000}].
```

Extra workers that were not needed for a whole period are stopped, longest idle
first, so an unused one lives for one to two periods. Waiting callers still come
first, and `size + max_overflow` stays the limit. For a steady load,
`max_overflow` `0` with a larger `size` is simpler.

A value that is not a non-negative integer, such as `infinity`, leaves the option
off. So does a version before 1.6.1, which ignores options it does not know.

## When a worker cannot start

If an overflow worker fails to start, only the caller that requested it
exits with `worker_start_failed`, including a blocking caller. The pool and
other leases stay, and `transaction/3` does not run its callback. Each such
checkout makes one synchronous start attempt; overflow starts have no
cooldown.

When a worker is lost, the pool replaces it at once. A worker above the base
size is replaced only if a caller is waiting. If the replacement cannot
start, the pool and all other leases stay, and the pool retries after 100,
500 and 2000 ms. Waiting callers keep their place and their own timeout.

If the retries fail too, the pool logs one warning, without the start reason,
and stays up with fewer workers. `status/1` can still say `ready`; use
`health/1` to see the difference. From then on, new workers start on demand:

- With a free overflow slot, a checkout that finds no idle worker starts one
  for its caller, as described above.
- Without one, such a checkout may start a missing worker, at most once every
  5 seconds.

When such a start succeeds, the pool starts the other missing workers 100 ms
apart and pauses again at the first failure, without another warning. During
a repair, the overflow count in `status/1` can include a worker that is still
missing.

When no worker is left and the retries are used up, blocking checkouts exit
with `worker_start_failed` unless a new start attempt is due and succeeds.
A non-blocking checkout can return `full` even though no worker is alive.

A worker's `start_link/1` may also return `{ok, Pid, Info}`; the pool ignores
`Info`. `ignore` counts as a failed start.

By default a failed start still stops the pool while the initial workers are
being started. Supervise the pool.

With `{initial_start, optional}` the pool starts without them, for example while
a database is down. It stops at the first failed start, keeps the workers it has
and retries the rest as described above: three times, then on demand. Every
failed start is treated alike, so a wrong `worker_module` no longer stops the
pool either. Check `health/1` after the start.

When upgrading from 1.5.2, note that a failed replacement used to stop the
pool, so its supervisor restarted it. The pool now stays up. If you used that
restart as an alarm, watch `health/1` or the warning instead.

A worker that is dying can still be lent until the pool has processed its
exit.

## Lease API benchmark

The [opt-in benchmark](https://github.com/akdilsiz/poolboy-continued/blob/master/test/poolboy_lease_bench.erl) compares PID-only
returns with reference-based returns **in the same build**. Its purpose is
to measure the cost of identifying a lease, not to assume a speedup.

**23 December 2026 · measured on four OTP versions, 16 online schedulers.**
Reference-based checkout did not deliver a general speedup. Its median
paired throughput was lower in 21 of 24 comparisons; in 9 of those it was
lower in all four rounds. Across the 24 equally weighted comparisons the
median throughput change was **-3.59%**, and the median cycle p99
change was **+5.74%**. These are descriptive results from one
synthetic run, not an estimate of application performance.
The run predates the final worker recovery changes in 1.6.0 and was not
repeated.

The [matrix runner](https://github.com/akdilsiz/poolboy-continued/blob/master/scripts/test-matrix.sh) uses `--lease-bench` for this
workload, separately from EUnit. Each runtime runs four paired rounds per
scenario and strategy. API order alternates between rounds. Each sample
uses a fresh pool, 4,096 warmup cycles and 65,536 measured cycles.

| Scenario | Base + overflow | Callers | Idle order |
| --- | --- | --- | --- |
| Serial | 8 + 0 | 1 | FIFO and LIFO |
| Contended fixed | 8 + 0 | 64 | FIFO and LIFO |
| Contended elastic | 4 + 4 | 64 | FIFO and LIFO |

One cycle checks out a worker, sends it a synthetic synchronous `ping` and
submits a checkin. Throughput includes a final return barrier per caller.
Every sixteenth cycle contributes to checkout, checkin submission and cycle
p99. Submission latency is not manager acknowledgement latency. A timeout,
failed operation or outstanding lease invalidates the run. These synthetic
workloads do not predict database performance, recovery latency or the
change from an earlier release.

### Measured throughput change

Each entry is the median of four paired changes, calculated as
`100 × (lease / legacy − 1)`. Positive values mean more cycles per second.
The run covered 12,582,912 measured cycles. OTP 22 ran in Docker with
Rebar3 3.20.0; the other targets ran natively with Rebar3 3.28.1.

| OTP | Serial FIFO | Serial LIFO | Fixed FIFO | Fixed LIFO | Elastic FIFO | Elastic LIFO |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 22.3.4.26 | -6.56% | -3.17% | +1.76% | -3.10% | -4.59% | -3.31% |
| 27.2.2 | +0.33% | -9.93% | -4.79% | -4.06% | -3.58% | -6.47% |
| 28.5 | -1.81% | -3.59% | -6.14% | -3.17% | -4.07% | -5.01% |
| 29.1.3 | +3.12% | -5.10% | -4.55% | -2.70% | -2.89% | -3.11% |

The three positive entries all included slower rounds. Latency varied too:
on OTP 28.5 with elastic FIFO, cycle p99 changes ranged from -53.75% to +320.64%
across four pairs. Do not infer a reliable tail-latency improvement from
one median. The benefit of the new API is distinguishing successive leases,
not faster execution. Both paths use the same candidate; this does not
measure the effect of the implementation change on existing clients.

## Project structure

| Path | Responsibility |
| --- | --- |
| [src/poolboy.erl](src/poolboy.erl) | Public API, idle workers, waiting callers and lease tracking. |
| [src/poolboy_sup.erl](src/poolboy_sup.erl) | Starts and stops individual worker processes under supervision. |
| [src/poolboy_worker.erl](src/poolboy_worker.erl) | Startup contract for application-provided workers. |
| [src/poolboy.app.src](src/poolboy.app.src) | OTP application metadata. |
| [test/](https://github.com/akdilsiz/poolboy-continued/tree/master/test) | EUnit cases, a test worker and PropEr properties. |
| [CHANGELOG.md](CHANGELOG.md) | Changes in each release and notes for upgrading. |
| [Makefile](https://github.com/akdilsiz/poolboy-continued/blob/master/Makefile) | Rebar3 entry points for compilation, EUnit, PropEr and Dialyzer. |

## Thanks

Thank you to the original Poolboy authors, **Devin Torres** (`devinus`),
**Andrew Thompson** (`Vagabond`) and **Kurt Williams** (`onkel-dirtus`),
for creating Poolboy and making it available to the Erlang community.
We also thank everyone who contributed code, tests, documentation and bug
reports to the original project.

## License

Poolboy Continued is dedicated to the public domain under
[The Unlicense](UNLICENSE) (SPDX: `Unlicense`).

The original Poolboy authors also offered their work under the ISC license.
Their [copyright and permission notice](LICENSE) is preserved here.
