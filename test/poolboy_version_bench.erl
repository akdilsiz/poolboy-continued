%% Opt-in comparison of the PID-only API between two builds, never part of
%% EUnit. The runner starts one fresh VM per build, round and case.
-module(poolboy_version_bench).
-export([run/3]).

-define(CHUNK, 64).
-define(WARMUP_MS, 250).
-define(WINDOW_MS, 2500).
-define(SAMPLING_MS, 1000).
-define(COOLDOWN_MS, 50).

%% Values of the shared phase flag. Callers read it once per chunk.
-define(PLAIN, 0).
-define(SAMPLED, 1).
-define(STOP, 2).

%% {Case, Strategy, Size, Overflow, Callers}. The old build keeps idle workers
%% in a list and the new one in a queue, so idle cost needs two pool sizes.
%% Strategy selects idle workers only. The contended cases rarely have any and
%% use the default.
cases() ->
    [{idle, lifo, 8, 0, 1},
     {idle, fifo, 8, 0, 1},
     {idle, lifo, 256, 0, 1},
     {idle, fifo, 256, 0, 1},
     {fixed, lifo, 8, 0, 64},
     {elastic, lifo, 4, 4, 64},
     {handoff, lifo, 1, 0, 8},
     {status, lifo, 8, 0, 1},
     {status, lifo, 256, 0, 1},
     {churn, lifo, 1, 1, 1}].

%% Measure one case. Any timeout, unexpected reply or residual lease crashes
%% the VM before the result line, so a failed window is never reported.
run(Build, Round, Index) ->
    HasLease = Build =:= "1.6.1",
    HasLease = erlang:function_exported(poolboy, checkout_lease, 3),
    {Case, Strategy, Size, Overflow, Callers} = lists:nth(Index, cases()),
    {ok, Pool} = poolboy:start([{worker_module, poolboy_test_worker}, {size, Size},
                                {max_overflow, Overflow}, {strategy, Strategy}], []),

    Held = hold_base(Case, Pool),
    AtRest = poolboy:status(Pool),
    {Elapsed, Operations, Samples} = drive(Case, Pool, Callers),
    AtRest = poolboy:status(Pool),
    lists:foreach(fun(Pid) -> ok = poolboy:checkin(Pool, Pid) end, Held),
    {ready, Size, 0, 0} = poolboy:status(Pool),
    [] = gen_server:call(Pool, get_all_monitors),
    ok = gen_server:stop(Pool, normal, 5000),

    Sorted = lists:sort(Samples),
    io:format("VERSION_RESULT build=~s round=~B case=~B name=~w strategy=~w "
              "size=~B overflow=~B callers=~B window_ns=~B operations=~B "
              "ops_sec=~B samples=~B p50_ns=~B p99_ns=~B schedulers=~B~n",
              [Build, Round, Index, Case, Strategy, Size, Overflow, Callers,
               Elapsed, Operations, Operations * 1000000000 div Elapsed,
               length(Sorted), percentile(50, Sorted), percentile(99, Sorted),
               erlang:system_info(schedulers_online)]).

%% With the only base worker held, every churn checkout must start a worker and
%% every return must stop it. Prove that once before the clock starts.
hold_base(churn, Pool) ->
    Base = poolboy:checkout(Pool, true, 5000),
    Extra = poolboy:checkout(Pool, true, 5000),
    {full, 0, 1, 2} = poolboy:status(Pool),
    ok = poolboy:checkin(Pool, Extra),
    {overflow, 0, 0, 1} = poolboy:status(Pool),
    false = is_process_alive(Extra),
    [Base];
hold_base(_, _) -> [].

%% Run all callers through warmup, an unsampled throughput window and a
%% separate latency window under one continuous load. Sampling therefore sees
%% neither the start-up burst nor the final drain.
drive(Case, Pool, Callers) ->
    Phase = atomics:new(1, []),
    Done = counters:new(1, []),
    Parent = self(),
    Pids = [spawn_link(fun() ->
        Samples = caller(Case, Pool, Phase, Done, Caller, []),
        %% Fence this caller's asynchronous returns before the final checks.
        _ = poolboy:status(Pool),
        Parent ! {self(), Samples}
    end) || Caller <- lists:seq(1, Callers)],

    timer:sleep(?WARMUP_MS),
    Before = counters:get(Done, 1),
    Start = erlang:monotonic_time(nanosecond),
    timer:sleep(?WINDOW_MS),
    Operations = counters:get(Done, 1) - Before,
    Elapsed = erlang:monotonic_time(nanosecond) - Start,

    ok = atomics:put(Phase, 1, ?SAMPLED),
    timer:sleep(?SAMPLING_MS),
    ok = atomics:put(Phase, 1, ?PLAIN),
    timer:sleep(?COOLDOWN_MS),
    ok = atomics:put(Phase, 1, ?STOP),
    Samples = [receive {Pid, Values} -> Values
               after 10000 -> error(caller_timeout) end || Pid <- Pids],
    {Elapsed, Operations, lists:append(Samples)}.

%% Count whole chunks so the hot loop has no shared counter or clock.
caller(Case, Pool, Phase, Done, Caller, Samples) ->
    case atomics:get(Phase, 1) of
        ?PLAIN ->
            ok = plain(Case, Pool, ?CHUNK),
            ok = counters:add(Done, 1, ?CHUNK),
            caller(Case, Pool, Phase, Done, Caller, Samples);
        ?SAMPLED ->
            Next = sampled(Case, Pool, every(Case), Caller, ?CHUNK, Samples),
            caller(Case, Pool, Phase, Done, Caller, Next);
        ?STOP ->
            Samples
    end.

%% Starting and stopping a worker is slow and rare enough to time every cycle.
every(churn) -> 1;
every(_) -> 16.

plain(_, _, 0) -> ok;
plain(Case, Pool, N) ->
    ok = cycle(Case, Pool),
    plain(Case, Pool, N - 1).

%% The caller number shifts the sampled position, so callers served in FIFO
%% order do not all read the clock on the same cycle.
sampled(_, _, _, _, 0, Samples) -> Samples;
sampled(Case, Pool, Every, Caller, N, Samples) when (N + Caller) rem Every =:= 0 ->
    Start = erlang:monotonic_time(nanosecond),
    ok = cycle(Case, Pool),
    Elapsed = erlang:monotonic_time(nanosecond) - Start,
    sampled(Case, Pool, Every, Caller, N - 1, [Elapsed | Samples]);
sampled(Case, Pool, Every, Caller, N, Samples) ->
    ok = cycle(Case, Pool),
    sampled(Case, Pool, Every, Caller, N - 1, Samples).

%% One operation. Handoff and churn skip the worker call because it would
%% dilute the pool's own cost. Return is a cast: its manager work shows up in
%% the cycle rate, not as a separate return time.
cycle(status, Pool) ->
    {ready, _, 0, 0} = poolboy:status(Pool),
    ok;
cycle(Case, Pool) when Case =:= handoff; Case =:= churn ->
    Worker = poolboy:checkout(Pool, true, 5000),
    ok = poolboy:checkin(Pool, Worker);
cycle(_, Pool) ->
    Worker = poolboy:checkout(Pool, true, 5000),
    ok = gen_server:call(Worker, ping, 5000),
    ok = poolboy:checkin(Pool, Worker).

%% Nearest rank on an already sorted list.
percentile(P, Sorted) ->
    lists:nth((P * length(Sorted) + 99) div 100, Sorted).
