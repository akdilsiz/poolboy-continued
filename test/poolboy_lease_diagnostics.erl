%% Opt-in diagnostics for the isolated OTP 28 benchmark VM only.
-module(poolboy_lease_diagnostics).
-export([gc/2, profile/3]).

%% Account only after warmup and the ready barrier. The final per-caller
%% status call in Run fences checkins before accounting is stopped.
gc(Pool, Run) ->
    {module, msacc} = code:ensure_loaded(msacc),
    {Collections, Words, _} = erlang:statistics(garbage_collection),
    {reductions, Reductions} = process_info(Pool, reductions),
    false = msacc:start(),
    Result = try
        true = msacc:available(),
        _ = msacc:reset(),
        Run()
    after
        msacc:stop()
    end,
    {EndCollections, EndWords, _} = erlang:statistics(garbage_collection),
    {reductions, EndReductions} = process_info(Pool, reductions),
    report_gc(msacc:stats(), EndCollections - Collections, EndWords - Words,
              EndReductions - Reductions),
    Result.

%% msacc reports microseconds, sometimes paired with a state change count.
%% Some builds separate full sweeps from gc; other builds include them in gc.
report_gc(Stats, Collections, Words, Reductions) ->
    Schedulers = [S || #{type := Type} = S <- Stats,
                       Type =:= scheduler orelse Type =:= dirty_cpu_scheduler],
    [_ | _] = Schedulers,
    Active = msacc:stats(system_runtime, Schedulers),
    true = Active > 0,
    Counters = [C || #{counters := C} <- Schedulers],
    GC = state_time(gc, Counters),
    true = is_integer(GC),
    Full = case state_time(gc_fullsweep, Counters) of
        unavailable -> state_time(gc_full, Counters);
        Value -> Value
    end,
    Total = case Full of unavailable -> GC; _ -> GC + Full end,
    true = Total =< Active,
    io:format("GC_TOTAL active_us=~B gc_us=~B fullsweep_us=~w ets_us=~w "
              "collections=~B reclaimed_words=~B manager_reductions=~B~n",
              [Active, Total, Full, state_time(ets, Counters), Collections,
               Words, Reductions]).

%% Never turn an unavailable optional state into a measured zero.
state_time(Key, Counters) ->
    case lists:all(fun(C) -> maps:is_key(Key, C) end, Counters) of
        false -> unavailable;
        true -> lists:sum([microseconds(maps:get(Key, C)) || C <- Counters])
    end.

microseconds({Time, _Count}) -> Time;
microseconds(Time) when is_integer(Time) -> Time.

%% Trace only the two synthetic processes, without their children. The
%% controller, profiler and worker are outside the selected process set.
profile(Pool, Caller, Run) ->
    {module, tprof} = code:ensure_loaded(tprof),
    {ok, Server} = tprof:start(#{type => call_memory, session => poolboy_lease_profile}),
    try
        lists:foreach(fun(Mod) ->
            {module, Mod} = code:ensure_loaded(Mod),
            Count = tprof:set_pattern(Server, Mod, '_', '_'),
            true = (is_integer(Count) andalso Count > 0)
        end, [poolboy_lease_bench, poolboy, gen_server, gen, ets, queue]),
        2 = tprof:enable_trace(Server, [Caller, Pool], #{set_on_spawn => false}),
        Result = Run(),
        ok = tprof:pause(Server),
        {call_memory, Data} = tprof:collect(Server),
        report_role(caller, Caller, Data),
        report_role(manager, Pool, Data),
        Result
    after
        tprof:stop(Server)
    end.

%% Emit only function identifiers and numerical counts. Untraced callees
%% may be charged to traced parents; these are not exclusive allocations.
report_role(Role, Target, Data) ->
    Rows = lists:sort([{M, F, A, Calls, Words} || {M, F, A, Entries} <- Data,
                       {Pid, Calls, Words} <- Entries, Pid =:= Target, Words > 0]),
    true = lists:keymember(poolboy, 1, Rows),
    lists:foreach(fun({M, F, A, Calls, Words}) ->
        io:format("PROFILE_FUNCTION role=~w mfa=~w:~w/~B calls=~B words=~B~n",
                  [Role, M, F, A, Calls, Words])
    end, Rows),
    Total = lists:sum([Words || {_, _, _, _, Words} <- Rows]),
    io:format("PROFILE_TOTAL role=~w functions=~B words=~B~n",
              [Role, length(Rows), Total]).
