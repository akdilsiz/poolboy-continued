%% Opt-in comparison, never part of EUnit. Both APIs use this same build.
-module(poolboy_lease_bench).
-export([run/0, calibrate/2, calibrate/3, diagnose/3]).

-define(OPERATIONS, 65536).
-define(SAMPLE_EVERY, 16).

%% Each A/A arm is a fresh VM using the same build. Compare only the same
%% API and workload across arms. Reverse case order between pairs, not arms.
calibrate(Pair, Arm) ->
    Cases = calibration_cases(),
    Ordered = case Pair rem 2 of
        1 -> Cases;
        0 -> lists:reverse(Cases)
    end,
    lists:foreach(fun(Case) -> calibrate_case(Pair, Arm, Case, throughput) end, Ordered).

%% Docker runs one workload per VM so matching arms can be adjacent.
calibrate(Pair, Arm, Index) ->
    calibrate_case(Pair, Arm, lists:nth(Index, calibration_cases()), docker).

%% Keep the same workloads for native and container calibration.
calibration_cases() ->
    [{Name, Size, Overflow, Clients, Strategy, Api}
     || {Name, Size, Overflow, Clients, Strategy} <-
            [{serial, 8, 0, 1, lifo}, {elastic, 4, 4, 64, fifo}],
        Api <- [legacy, lease]].

%% Use equal amounts of work. A short window cannot establish the noise floor.
calibrate_case(Pair, Arm, {Name, Size, Overflow, Clients, Strategy, Api}, Mode) ->
    Options = [{worker_module, poolboy_test_worker}, {size, Size},
               {max_overflow, Overflow}, {strategy, Strategy}],
    {ok, Pool} = poolboy:start(Options, []),
    Operations = 2097152,
    try
        {_, []} = batch(Pool, Api, Clients, 65536, throughput),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        {Elapsed, []} = batch(Pool, Api, Clients, Operations, Mode),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        [] = gen_server:call(Pool, get_all_monitors),
        io:format("AA_SAMPLE pair=~B arm=~s scenario=~p strategy=~p api=~p "
                  "callers=~B operations=~B elapsed_ns=~B schedulers=~B~n",
                  [Pair, Arm, Name, Strategy, Api, Clients, Operations, Elapsed,
                   erlang:system_info(schedulers_online)]),
        case Elapsed >= 3000000000 of
            true -> ok;
            false -> error(calibration_window_too_short)
        end
    after
        ok = gen_server:stop(Pool, normal, 5000)
    end.

%% Keep the maximum pool capacity equal in the two contended scenarios.
%% Reverse the order in alternating rounds to expose warmup and drift.
run() ->
    Scenarios = [{serial, 8, 0, 1}, {fixed, 8, 0, 64}, {elastic, 4, 4, 64}],
    io:format("LEASE_BENCH schedulers=~p~n", [erlang:system_info(schedulers_online)]),
    lists:foreach(fun(Scenario) ->
        lists:foreach(fun(Strategy) ->
            lists:foreach(fun(Round) -> compare(Scenario, Strategy, Round) end,
                          lists:seq(1, 4))
        end, [fifo, lifo])
    end, Scenarios),
    ok.

%% Each pair uses fresh pools, the same number of callers and the same work.
compare(Scenario, Strategy, Round) ->
    Order = case Round rem 2 of
        1 -> [legacy, lease];
        0 -> [lease, legacy]
    end,
    lists:foreach(fun(Api) -> measure(Scenario, Strategy, Round, Api) end, Order).

%% Warm up outside the timed section. Any timeout, unexpected return or
%% residual lease fails the run instead of being counted as throughput.
measure({Name, Size, Overflow, Clients}, Strategy, Round, Api) ->
    Options = [{worker_module, poolboy_test_worker}, {size, Size},
               {max_overflow, Overflow}, {strategy, Strategy}],
    {ok, Pool} = poolboy:start(Options, []),
    try
        _ = batch(Pool, Api, Clients, 4096, sampled),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        {Elapsed, Samples} = batch(Pool, Api, Clients, ?OPERATIONS, sampled),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        [] = gen_server:call(Pool, get_all_monitors),
        true = length(Samples) =:= ?OPERATIONS div ?SAMPLE_EVERY,
        {Checkout, Return, Cycle} = lists:unzip3(Samples),
        io:format("LEASE_SAMPLE scenario=~p strategy=~p round=~p api=~p "
                  "callers=~B operations=~B ops_sec=~B checkout_p99_ns=~B "
                  "checkin_send_p99_ns=~B cycle_p99_ns=~B~n",
                  [Name, Strategy, Round, Api, Clients, ?OPERATIONS,
                   ?OPERATIONS * 1000000000 div Elapsed,
                   p99(Checkout), p99(Return), p99(Cycle)])
    after
        ok = gen_server:stop(Pool, normal, 5000)
    end.

%% A ready barrier excludes process creation. A final same-sender status
%% call per borrower fences all its asynchronous returns before completion.
batch(Pool, Api, Clients, Operations, Mode) ->
    Parent = self(),
    Tag = make_ref(),
    Callers = [spawn_link(fun() ->
        Parent ! {Tag, self(), ready},
        receive {Tag, go} -> ok after 10000 -> error(start_timeout) end,
        N = Operations div Clients,
        Samples = case Mode of
            sampled -> cycles(Pool, Api, N, []);
            _ -> throughput_cycles(Pool, Api, N)
        end,
        _ = poolboy:status(Pool),
        Parent ! {Tag, self(), Samples},
        %% Keep the traced caller alive until its counters have been collected.
        case Mode of
            profile -> receive {Tag, done} -> ok after 30000 -> error(profile_timeout) end;
            _ -> ok
        end
    end) || _ <- lists:seq(1, Clients)],
    lists:foreach(fun(Pid) ->
        receive {Tag, Pid, ready} -> ok after 10000 -> error(ready_timeout) end
    end, Callers),
    Run = fun() ->
        Start = erlang:monotonic_time(nanosecond),
        lists:foreach(fun(Pid) -> Pid ! {Tag, go} end, Callers),
        Results = [receive {Tag, Pid, Values} -> Values
                   after 120000 -> error(batch_timeout) end || Pid <- Callers],
        {erlang:monotonic_time(nanosecond) - Start, Results}
    end,
    resource_snapshot(Mode, before_batch, Pool),
    {Elapsed, Replies} = case Mode of
        gc -> poolboy_lease_diagnostics:gc(Pool, Run);
        profile ->
            [Caller] = Callers,
            try poolboy_lease_diagnostics:profile(Pool, Caller, Run)
            after Caller ! {Tag, done}
            end;
        _ -> Run()
    end,
    resource_snapshot(Mode, after_batch, Pool),
    {Elapsed, lists:append(Replies)}.

%% Snapshots bracket the timer. VM garbage collection is not manager-only.
resource_snapshot(docker, Phase, Pool) ->
    {GCs, Words, _} = erlang:statistics(garbage_collection),
    {reductions, Reductions} = process_info(Pool, reductions),
    {memory, Bytes} = process_info(Pool, memory),
    io:format("AA_VM phase=~p gc=~B reclaimed_words=~B manager_reductions=~B "
              "manager_bytes=~B~n", [Phase, GCs, Words, Reductions, Bytes]),
    poolboy_aa_resources:snapshot(Phase);
resource_snapshot(_, _, _) -> ok.

%% No per-operation timestamp, sampling branch or result list for A/A.
throughput_cycles(_, _, 0) -> [];
throughput_cycles(Pool, Api, N) ->
    Checkout = borrow(Pool, Api),
    ok = gen_server:call(worker(Checkout), ping, 5000),
    ok = give_back(Pool, Checkout),
    throughput_cycles(Pool, Api, N - 1).

%% Sample one cycle in sixteen; no shared counters or logging on the hot path.
%% Checkin measures cast submission, not manager acknowledgement.
cycles(_, _, 0, Samples) -> Samples;
cycles(Pool, Api, N, Samples) when N rem ?SAMPLE_EVERY =:= 0 ->
    T0 = erlang:monotonic_time(nanosecond),
    Checkout = borrow(Pool, Api),
    T1 = erlang:monotonic_time(nanosecond),
    ok = gen_server:call(worker(Checkout), ping, 5000),
    T2 = erlang:monotonic_time(nanosecond),
    ok = give_back(Pool, Checkout),
    T3 = erlang:monotonic_time(nanosecond),
    cycles(Pool, Api, N - 1, [{T1 - T0, T3 - T2, T3 - T0} | Samples]);
cycles(Pool, Api, N, Samples) ->
    Checkout = borrow(Pool, Api),
    ok = gen_server:call(worker(Checkout), ping, 5000),
    ok = give_back(Pool, Checkout),
    cycles(Pool, Api, N - 1, Samples).

%% Do not add a synthetic tuple allocation to the PID-only baseline.
borrow(Pool, legacy) -> poolboy:checkout(Pool, true, 5000);
borrow(Pool, lease) -> poolboy:checkout_lease(Pool, true, 5000).

%% Extract the actual PID for the identical synchronous work in both modes.
worker(Pid) when is_pid(Pid) -> Pid;
worker({Pid, Ref}) when is_pid(Pid), is_reference(Ref) -> Pid.

%% Dispatch the return using the unmodified checkout result.
give_back(Pool, Pid) when is_pid(Pid) -> poolboy:checkin(Pool, Pid);
give_back(Pool, {Pid, Ref}) -> poolboy:checkin(Pool, Pid, Ref).

%% Nearest rank, calculated after the timed batch.
p99(Values) ->
    lists:nth((99 * length(Values) + 99) div 100, lists:sort(Values)).

%% One isolated VM per case. Never report instrumented time as throughput.
diagnose(Mode, Round, Index) ->
    {Name, Size, Overflow, Clients, Strategy, Api} = lists:nth(Index, calibration_cases()),
    Operations = case Mode of
        gc -> 2097152;
        profile when Clients =:= 1 -> 32768
    end,
    Options = [{worker_module, poolboy_test_worker}, {size, Size},
               {max_overflow, Overflow}, {strategy, Strategy}],
    {ok, Pool} = poolboy:start(Options, []),
    try
        {_, []} = batch(Pool, Api, Clients, 16384, throughput),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        {_, []} = batch(Pool, Api, Clients, Operations, Mode),
        {ready, Size, 0, 0} = poolboy:status(Pool),
        [] = gen_server:call(Pool, get_all_monitors)
    after
        ok = gen_server:stop(Pool, normal, 5000)
    end,
    io:format("DIAG_RESULT mode=~w round=~B case=~B scenario=~w strategy=~w "
              "api=~w callers=~B operations=~B word_bytes=~B schedulers=~B~n",
              [Mode, Round, Index, Name, Strategy, Api, Clients, Operations,
               erlang:system_info(wordsize), erlang:system_info(schedulers_online)]).
