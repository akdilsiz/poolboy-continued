# Poolboy Continued

Poolboy Continued is an independently maintained fork of
[Poolboy](https://github.com/devinus/poolboy), a worker pool for Erlang/OTP.
It lets an application share a bounded number of worker processes across
many callers. A worker might own a database connection, for example, while
Poolboy decides which caller gets to use it next.

[akdilsiz](https://github.com/akdilsiz) maintains this fork. Development
focuses on worker lifecycle, failure handling and compatibility with
existing Poolboy callers.

## Using this fork

The first planned Hex release is `poolboy_continued` **1.6.0**. The OTP
application remains `poolboy`, so Erlang callers still use
`poolboy:checkout/1` and `poolboy:transaction/2`.

Until that release is published, pin a revision of
[this repository](https://github.com/akdilsiz/poolboy-continued) in your
build. Once 1.6.0 is published, use this entry in the `deps` list of your
application's `rebar.config`:

```erlang
{poolboy, "1.6.0", {pkg, poolboy_continued}}
```

The first name is the OTP application; the `pkg` entry selects the Hex
package. Replace the original dependency rather than adding both. Check
transitive dependencies so only one provider of `poolboy` is loaded.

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
`checkout/3`, `checkin/2` and `transaction/3` retain their original contract.
A duplicate PID-only return can still release a later PID-only checkout.

## Pool options

| Option | Default | Meaning |
| --- | --- | --- |
| `worker_module` | Required | Module that starts each worker. |
| `name` | Unnamed | Registration name, for example `{local, db_pool}`. An unnamed pool is addressed by PID. |
| `size` | `5` | Base number of workers started with the pool. |
| `max_overflow` | `10` | Extra workers allowed when none are idle. Set to `0` for a fixed-size pool. |
| `strategy` | `lifo` | Choose the most recently returned idle worker (`lifo`) or the oldest (`fifo`). |

Waiting callers are served in FIFO order regardless of the idle strategy.
A returned worker goes to the next waiter first. If nobody is waiting and
the pool is above its base size, the returning worker is retired, even if
it was one of the original workers.

`poolboy:status(Pool)` returns `{State, Idle, Overflow, CheckedOut}`. For
example, `{ready, 5, 0, 0}` means five idle workers and no outstanding
leases. The last field is not the number of waiting callers.

## Project structure

| Path | Responsibility |
| --- | --- |
| [src/poolboy.erl](src/poolboy.erl) | Public API, idle workers, waiting callers and lease tracking. |
| [src/poolboy_sup.erl](src/poolboy_sup.erl) | Starts and stops individual worker processes under supervision. |
| [src/poolboy_worker.erl](src/poolboy_worker.erl) | Startup contract for application-provided workers. |
| [src/poolboy.app.src](src/poolboy.app.src) | OTP application metadata. |
| [test/](test/) | EUnit cases, a test worker and conditional EQC properties. |
| [Makefile](Makefile) | Rebar3 entry points for compilation, EUnit, EQC and Dialyzer. |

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
