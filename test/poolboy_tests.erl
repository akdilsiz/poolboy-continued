-module(poolboy_tests).

-export([init/1, transition/2]).

-include_lib("eunit/include/eunit.hrl").

pool_test_() ->
    {foreach,
        fun() ->
            error_logger:tty(false)
        end,
        fun(_) ->
            %% Only a test that aborted before its own stop needs cleanup.
            try
                case whereis(poolboy_test) of
                    undefined -> ok;
                    Pid -> pool_call(Pid, stop)
                end
            after
                error_logger:tty(true)
            end
        end,
        [
            {<<"Basic pool operations">>,
                fun pool_startup/0
            },
            {<<"Pool overflow should work">>,
                fun pool_overflow/0
            },
            {<<"Pool behaves when empty">>,
                fun pool_empty/0
            },
            {<<"Pool behaves when empty and oveflow is disabled">>,
                fun pool_empty_no_overflow/0
            },
            {<<"Pool behaves on worker death">>,
                fun worker_death/0
            },
            {<<"Pool behaves when full and a worker dies">>,
                fun worker_death_while_full/0
            },
            {<<"Pool behaves when full, a worker dies and overflow disabled">>,
                fun worker_death_while_full_no_overflow/0
            },
            {<<"Non-blocking pool behaves when full and overflow disabled">>,
                fun pool_full_nonblocking_no_overflow/0
            },
            {<<"Non-blocking pool behaves when full">>,
                fun pool_full_nonblocking/0
            },
            {<<"Pool behaves on owner death">>,
                fun owner_death/0
            },
            {<<"Worker checked-in after an exception in a transaction">>,
                fun checkin_after_exception_in_transaction/0
            },
            {<<"Pool returns status">>,
                fun pool_returns_status/0
            },
            {<<"Pool demonitors previously waiting processes">>,
                fun demonitors_previously_waiting_processes/0
            },
            {<<"Pool demonitors when a checkout is cancelled">>,
                fun demonitors_when_checkout_cancelled/0
            },
            {<<"Check that LIFO is the default strategy">>,
                fun default_strategy_lifo/0
            },
            {<<"Check LIFO strategy">>,
                fun lifo_strategy/0
            },
            {<<"Check FIFO strategy">>,
                fun fifo_strategy/0
            },
            {<<"Pool reuses waiting monitor when a worker exits">>,
                fun reuses_waiting_monitor_on_worker_exit/0
            },
            {<<"Recover from timeout without exit handling">>,
                fun transaction_timeout_without_exit/0},
            {<<"Recover from transaction timeout">>,
                fun transaction_timeout/0}
        ]
    }.

%% The short forms use a tuple and keep pool options separate from worker args.
child_spec_defaults_test() ->
    Id = make_ref(),
    Options = [{worker_module, poolboy_test_worker}, {size, 1}],
    Args = [{worker_option, make_ref()}],
    ?assertEqual({Id, {poolboy, start_link, [Options, []]},
                  permanent, 5000, worker, [poolboy]},
                 poolboy:child_spec(Id, Options)),
    ?assertEqual({Id, {poolboy, start_link, [Options, Args]},
                  permanent, 5000, worker, [poolboy]},
                 poolboy:child_spec(Id, Options, Args)).

child_spec_tuple_test() ->
    check_child_spec(tuple).

child_spec_map_test() ->
    check_child_spec(map).

%% Let OTP consume the actual spec rather than invoking its start MFA by hand.
init([Spec]) ->
    {ok, {{one_for_one, 1, 5}, [Spec]}}.

check_child_spec(Format) ->
    Id = make_ref(),
    Counter = atomics:new(1, []),
    Options = [{worker_module, poolboy_test_worker}, {size, 1}, {max_overflow, 0}],
    Args = [{start_probe, {self(), Counter, [], []}}],
    Start = {poolboy, start_link, [Options, Args]},
    Expected = case Format of
        tuple -> {Id, Start, permanent, 5000, worker, [poolboy]};
        map -> #{id => Id, start => Start, restart => permanent,
                 shutdown => 5000, type => worker, modules => [poolboy]}
    end,
    Spec = poolboy:child_spec(Id, Options, Args, Format),
    ?assertEqual(Expected, Spec),
    {ok, Sup} = supervisor:start_link(?MODULE, [Spec]),
    try
        [{Id, Pool, worker, [poolboy]}] = supervisor:which_children(Sup),
        {_, {ok, Worker}} = start_event(Counter, 1),
        Worker = poolboy:checkout(Pool, false, 1000),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ok = gen_server:call(Worker, ping, 1000),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual(1, atomics:get(Counter, 1))
    after
        ok = gen_server:stop(Sup, normal, 2000)
    end.

%% Each control and rejection gets an independent pool and start counter.
worker_start_test_() ->
    [{atom_to_list(Path) ++ " " ++ atom_to_list(Mode),
      fun() -> check_worker_start(Path, Mode) end}
     || Path <- [overflow_false, overflow_true, idle_replacement],
        Mode <- [control, reject]].

%% A failed checkout must exit before the transaction callback or its checkin.
overflow_transaction_rejection_test() ->
    check_worker_start(overflow_transaction, reject).

%% A 0+1 pool has no mandatory worker. Only the first request should fail.
zero_base_overflow_rejection_test() ->
    {Pool, Counter} = start_probe_pool(0, 1, [1], []),
    try
        ?assertEqual(0, atomics:get(Counter, 1)),
        ?assertExit(worker_start_failed,
                    poolboy:transaction(Pool, fun(_) -> error(unexpected_callback) end, 1000)),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 1),
        ?assertEqual({overflow, 0, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], pool_call(Pool, get_all_workers)),
        ?assertEqual([], get_monitors(Pool)),
        ?assertEqual(1, atomics:get(Counter, 1)),

        Worker = poolboy:checkout(Pool, false, 1000),
        {Sup, {ok, Worker}} = start_event(Counter, 2),
        [{_, Worker, worker, _}] = pool_call(Pool, get_all_workers),
        [{Worker, LeaseRef}] = pool_call(Pool, get_all_monitors),
        ?assert(is_reference(LeaseRef)),
        ?assertEqual([{process, self()}], get_monitors(Pool)),
        ?assertEqual({full, 0, 1, 1}, poolboy:status(Pool)),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        retire_probe_overflow(Pool, Worker, fun(_, _) -> ok end),
        ?assertEqual({overflow, 0, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], pool_call(Pool, get_all_workers)),
        ?assertEqual([], get_monitors(Pool)),
        ?assertEqual(2, atomics:get(Counter, 1))
    after
        ok = pool_call(Pool, stop)
    end.

%% A mandatory first worker must fail startup, not leave a degraded pool.
initial_worker_rejection_test() ->
    Counter = atomics:new(1, []),
    Args = [{start_probe, {self(), Counter, [1], [1]}}],
    Options = [{worker_module, poolboy_test_worker}, {size, 1}, {max_overflow, 0}],
    {Starter, Ref} = spawn_monitor(fun() ->
        case poolboy:start(Options, Args) of
            {ok, Pool} ->
                ok = pool_call(Pool, stop),
                error(unexpected_pool_start);
            Result -> exit({result, Result})
        end
    end),
    %% Watch the supervisor before allowing the rejection to reach init/1.
    Sup = receive
        {Counter, 1, Pid, start_gate} -> Pid
    after 1000 -> error(missing_initial_start_gate)
    end,
    SupRef = monitor(process, Sup),
    release_start_gate(Counter, 1, Sup),
    {Sup, {error, test_start_rejected}} = start_event(Counter, 1),
    {result, {error, {{badmatch, {error, test_start_rejected}},
                      [{poolboy, new_worker, 1, _} | _]}}} = await_down(Starter, Ref),
    ?assertNotEqual(noproc, await_down(Sup, SupRef)),
    ?assertEqual(1, atomics:get(Counter, 1)).

%% The test process keeps the first lease throughout. An unlinked pool lets
%% the test inspect its exit instead of taking the borrower down with it.
check_worker_start(Path, Mode) ->
    {Size, Overflow} = case Path of
        idle_replacement -> {2, 0};
        _ -> {1, 1}
    end,
    RejectStarts = case Mode of control -> []; reject -> [Size + 1] end,
    GateStarts = case {Path, Mode} of {idle_replacement, reject} -> [3]; _ -> [] end,
    {Pool, Counter} = start_probe_pool(Size, Overflow, RejectStarts, GateStarts),
    try
        {Sup, {ok, _}} = start_event(Counter, 1),
        case Size of
            2 -> {Sup, {ok, _}} = start_event(Counter, 2);
            1 -> ok
        end,
        Held = poolboy:checkout(Pool, true, 1000),
        ok = gen_server:call(Held, ping, 1000),
        [{Held, Lease}] = pool_call(Pool, get_all_monitors),
        Watches = [{P, monitor(process, P)} || P <- [Pool, Sup, Held]],
        try
            Outcome = trigger_start(Path, Pool, Held),
            DegradedStatus = case GateStarts of
                [3] ->
                    await_start_gate(Counter, 3, Sup),
                    Request = send_pool_request(Pool, status),
                    release_start_gate(Counter, 3, Sup),
                    Request;
                [] -> undefined
            end,
            {Sup, Result} = start_event(Counter, Size + 1),
            verify_attempt(Path, Mode, Outcome, Result, Pool, Held),
            assert_lease_survives(Watches, Lease, Path),
            Starts = case {Path, Mode} of
                {idle_replacement, reject} ->
                    {reply, {full, 0, 0, 1}} = await_pool_reply(DegradedStatus, 1000),
                    {Sup, {ok, Replacement}} = start_event(Counter, 4),
                    {retired, Old} = Outcome,
                    verify_attempt(Path, control, {retired, Old}, {ok, Replacement}, Pool, Held),
                    ?assertEqual({ready, 1, 0, 1}, poolboy:status(Pool)),
                    assert_lease_survives(Watches, Lease, Path),
                    4;
                _ -> Size + 1
            end,
            ok = poolboy:checkin(Pool, Held),
            {ready, Size, 0, 0} = poolboy:status(Pool),
            ?assertEqual(Starts, atomics:get(Counter, 1)),
            case {Path, Mode} of
                {idle_replacement, _} -> ok;
                {_, control} -> ok;
                {_, reject} -> verify_next_overflow(Pool, Sup, Held, Counter)
            end
        after
            [demonitor(Ref, [flush]) || {_, Ref} <- Watches]
        end
    after
        case is_process_alive(Pool) of
            true -> poolboy:stop(Pool);
            false -> ok
        end
    end.

%% Start an unregistered pool with a counter owned by this test alone.
start_probe_pool(Size, Overflow, RejectStarts, GateStarts) ->
    Counter = atomics:new(1, []),
    Args = [{start_probe, {self(), Counter, RejectStarts, GateStarts}}],
    Options = [{worker_module, poolboy_test_worker},
               {size, Size}, {max_overflow, Overflow}],
    {ok, Pool} = poolboy:start(Options, Args),
    {Pool, Counter}.

%% Observing the old worker's DOWN does not fence the manager's EXIT handler.
start_event(Counter, Attempt) ->
    {Sup, Result, _Time} = timed_start_event(Counter, Attempt, 1000),
    {Sup, Result}.

%% Read the worker's timestamp rather than timing the test's receive.
timed_start_event(Counter, Attempt, Timeout) ->
    receive
        {Counter, Attempt, Sup, Result, Time} -> {Sup, Result, Time}
    after Timeout -> error({missing_worker_start, Attempt})
    end.

%% The supervisor is inside start_child and cannot have returned to the pool yet.
await_start_gate(Counter, Attempt, Sup) ->
    receive
        {Counter, Attempt, Sup, start_gate} -> ok
    after 1000 -> error({missing_start_gate, Attempt})
    end.

%% Let the gated child start return after queuing the test's pool requests.
release_start_gate(Counter, Attempt, Sup) ->
    Sup ! {Counter, Attempt, continue},
    ok.

%% Kill only the idle worker, or have a separate borrower request overflow.
trigger_start(idle_replacement, Pool, Held) ->
    [Idle] = pool_call(Pool, get_avail_workers),
    ?assertNotEqual(Held, Idle),
    Ref = monitor(process, Idle),
    exit(Idle, kill),
    killed = await_down(Idle, Ref),
    {retired, Idle};
trigger_start(overflow_transaction, Pool, _Held) ->
    Callback = fun(_) -> error(unexpected_callback) end,
    try poolboy:transaction(Pool, Callback, 1000)
    catch
        exit:Reason -> {checkout_exit, Reason}
    end;
trigger_start(Path, Pool, _Held) ->
    Block = Path =:= overflow_true,
    {Pid, Ref} = spawn_monitor(fun() ->
        Result = try poolboy:checkout(Pool, Block, 1000) of
            Worker when is_pid(Worker) ->
                {full, 0, 1, 2} = poolboy:status(Pool),
                ok = gen_server:call(Worker, ping, 1000),
                ok = poolboy:checkin(Pool, Worker),
                {overflow, 0, 0, 1} = poolboy:status(Pool),
                {borrowed, Worker};
            Other -> {returned, Other}
        catch
            exit:Reason -> {checkout_exit, Reason}
        end,
        exit({result, Result})
    end),
    {result, Outcome} = await_down(Pid, Ref),
    Outcome.

%% A rejected worker must not be confused with a full pool or a timeout.
verify_attempt(idle_replacement, control, {retired, Old}, {ok, New}, Pool, Held) ->
    ?assertNotEqual(Old, New),
    ?assertNotEqual(Held, New),
    [New] = pool_call(Pool, get_avail_workers),
    ok = gen_server:call(New, ping, 1000);
verify_attempt(_, control, {borrowed, Worker}, {ok, Worker}, _, Held) ->
    ?assertNotEqual(Held, Worker);
verify_attempt(idle_replacement, reject, {retired, _}, {error, test_start_rejected}, _, _) ->
    ok;
verify_attempt(_, reject, Outcome, {error, test_start_rejected}, Pool, Held) ->
    ?assertEqual({checkout_exit, worker_start_failed}, Outcome),
    ?assertEqual({overflow, 0, 0, 1}, poolboy:status(Pool)),
    [{_, Held, worker, _}] = pool_call(Pool, get_all_workers),
    ?assertEqual(1, length(get_monitors(Pool))).

%% A new checkout, not an automatic retry, may use the unconsumed slot.
verify_next_overflow(Pool, Sup, Held, Counter) ->
    Held = poolboy:checkout(Pool, false, 1000),
    Extra = poolboy:checkout(Pool, false, 1000),
    {Sup, {ok, Extra}} = start_event(Counter, 3),
    ?assertNotEqual(Held, Extra),
    ok = gen_server:call(Extra, ping, 1000),
    ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
    ok = poolboy:checkin(Pool, Extra),
    ok = poolboy:checkin(Pool, Held),
    ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
    ?assertEqual(3, atomics:get(Counter, 1)),
    ?assertEqual([], get_monitors(Pool)).

%% A rejected overflow start must not prevent a complete 1+1 shutdown.
overflow_rejection_shutdown_test() ->
    _ = shutdown_after_overflow_rejection(fun(_, _) -> ok end),
    ok.

%% Restart the same build only after the admitted work and old processes end.
controlled_same_build_restart_test() ->
    Old = shutdown_after_overflow_rejection(fun drain_queued_overflow/2),
    _ = with_shutdown_probe_pool([], fun(Pool, Sup, Base, Counter) ->
        Base = poolboy:checkout(Pool, false, 1000),
        Extra = poolboy:checkout(Pool, false, 1000),
        {Sup, {ok, Extra}} = start_event(Counter, 2),
        ?assertNotEqual(Base, Extra),
        ?assertEqual([], [Pid || Pid <- [Pool, Sup, Base, Extra],
                                lists:member(Pid, Old)]),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ok = gen_server:call(Base, work, 1000),
        retire_probe_overflow(Pool, Extra, fun(_, _) -> ok end),
        ok = poolboy:checkin(Pool, Base),
        Extra
    end),
    ok.

%% The transition runner supplies a single ebin and its expected application
%% version per fresh VM. A mismatched or shadowed provider aborts the chain.
-spec transition(file:filename(), string()) -> ok.
transition(Dir, Version) ->
    lists:foreach(fun(File) ->
        Expected = filename:join(Dir, File),
        [Expected] = [filename:join(Path, File) || Path <- code:get_path(),
                      filelib:is_regular(filename:join(Path, File))]
    end, ["poolboy.app", "poolboy.beam", "poolboy_sup.beam", "poolboy_worker.beam"]),
    ok = application:load(poolboy),
    {ok, Version} = application:get_key(poolboy, vsn),
    HasLease = Version =:= "1.6.0",
    HasLease = erlang:function_exported(poolboy, checkout_lease, 3),
    HasLease = erlang:function_exported(poolboy, checkin, 3),

    {Pool, Counter} = start_probe_pool(1, 1, [], []),
    {Sup, {ok, Base}} = start_event(Counter, 1),
    SupRef = monitor(process, Sup),
    BaseRef = monitor(process, Base),
    {ready, 1, 0, 0} = poolboy:status(Pool),
    Request = poolboy:transaction(Pool, fun(Held) ->
        Base = Held,
        Extra = poolboy:checkout(Pool, false, 1000),
        {Sup, {ok, Extra}} = start_event(Counter, 2),
        true = Base =/= Extra,
        full = poolboy:checkout(Pool, false, 1000),
        ok = gen_server:call(Base, work, 1000),
        ok = gen_server:call(Extra, work, 1000),
        io:format("TRANSITION CAPACITY 1+1 VERIFIED~n"),

        %% Hold an actual worker reply past the callback's automatic checkin.
        %% The queued overflow request is the last admission in this generation.
        ok = sys:suspend(Base, 1000),
        Pending = send_pool_request(Base, work),
        retire_probe_overflow(Pool, Extra, fun drain_queued_overflow/2),
        {overflow, 0, 0, 1} = poolboy:status(Pool),
        blocked = stop_when_drained(Pool, Base, Pending, 0),
        Pending
    end, 1000),
    try
        {ready, 1, 0, 0} = poolboy:status(Pool),
        %% A zero lease count alone must not authorize a restart.
        blocked = stop_when_drained(Pool, Base, Request, 0),
        true = is_process_alive(Pool),
        io:format("TRANSITION DRAIN BLOCKED WITH OUTSTANDING WORK~n")
    after
        ok = sys:resume(Base, 1000)
    end,
    ok = stop_when_drained(Pool, Base, Request, 1000),
    shutdown = await_down(Base, BaseRef),
    shutdown = await_down(Sup, SupRef),
    2 = atomics:get(Counter, 1),
    io:format("TRANSITION DRAIN AND SHUTDOWN VERIFIED~n").

%% Test-owner gate for the sole outstanding request. A timeout keeps the
%% request live and the pool open for its reply, never for new admissions.
stop_when_drained(Pool, Base, Request, Timeout) ->
    case poolboy:status(Pool) of
        {ready, 1, 0, 0} ->
            [] = get_monitors(Pool),
            [{_, Base, worker, _}] = pool_call(Pool, get_all_workers),
            case await_pool_reply(Request, Timeout) of
                timeout -> blocked;
                {reply, ok} -> pool_call(Pool, stop)
            end;
        _ -> blocked
    end.

%% Keep the base callback active across rejection and the subsequent drain.
shutdown_after_overflow_rejection(Drain) ->
    with_shutdown_probe_pool([2], fun(Pool, Sup, Base, Counter) ->
        poolboy:transaction(Pool, fun(Worker) ->
            ?assertEqual(Base, Worker),
            ?assertExit(worker_start_failed, poolboy:checkout(Pool, false, 1000)),
            {Sup, {error, test_start_rejected}} = start_event(Counter, 2),

            Extra = poolboy:checkout(Pool, false, 1000),
            {Sup, {ok, Extra}} = start_event(Counter, 3),
            ?assertNotEqual(Base, Extra),
            retire_probe_overflow(Pool, Extra, Drain),
            ok = gen_server:call(Base, work, 1000),
            Extra
        end, 1000)
    end).

%% Fence an admitted waiter before the scenario stops submitting new checkouts.
drain_queued_overflow(Pool, Extra) ->
    Waiting = queue_checkout(Pool),
    %% Same-sender status fences the checkout before any worker is returned.
    {full, 0, 1, 2} = gen_server:call(Pool, status, 1000),
    ?assertEqual(timeout, await_pool_reply(Waiting, 0)),

    ok = gen_server:call(Extra, work, 1000),
    ok = poolboy:checkin(Pool, Extra),
    {reply, Extra} = await_pool_reply(Waiting, 1000),
    ok.

%% Watch before any checkin, including a possible handoff to the queued lease.
retire_probe_overflow(Pool, Extra, Drain) ->
    Ref = monitor(process, Extra),
    try
        ok = Drain(Pool, Extra),
        ok = gen_server:call(Extra, work, 1000),
        ok = poolboy:checkin(Pool, Extra),
        shutdown = await_down(Extra, Ref)
    after
        demonitor(Ref, [flush])
    end.

%% Return the generation's PIDs only after explicit return and shutdown barriers.
with_shutdown_probe_pool(RejectStarts, Run) ->
    {Pool, Counter} = start_probe_pool(1, 1, RejectStarts, []),
    try
        {Sup, {ok, Base}} = start_event(Counter, 1),
        Watches = [{Pid, monitor(process, Pid), Reason}
                   || {Pid, Reason} <- [{Pool, normal}, {Sup, shutdown},
                                        {Base, shutdown}]],
        try
            Extra = Run(Pool, Sup, Base, Counter),
            %% The same sender's calls fence its final asynchronous checkin.
            Idle = gen_server:call(Pool, get_avail_workers, 1000),
            ?assertEqual([Base], Idle),
            [{_, Base, worker, _}] = gen_server:call(Pool, get_all_workers, 1000),
            ok = gen_server:call(Pool, stop, 1000),
            lists:foreach(fun({Pid, Ref, Reason}) ->
                ?assertEqual(Reason, await_down(Pid, Ref))
            end, Watches),
            [Pool, Sup, Base, Extra]
        after
            [demonitor(Ref, [flush]) || {_, Ref, _} <- Watches]
        end
    after
        case is_process_alive(Pool) of
            true -> gen_server:call(Pool, stop, 1000);
            false -> ok
        end
    end.

%% Check the same lease, not merely the number of surviving processes.
%% Collect all three exit signals before failing so cleanup cannot cause them.
assert_lease_survives([{Pool, PRef}, {Sup, SRef}, {Held, HRef}], Lease, Path) ->
    try pool_call(Pool, get_all_monitors) of
        Monitors ->
            ?assertEqual([{Held, Lease}], Monitors),
            ?assert(is_process_alive(Sup)),
            ok = gen_server:call(Held, ping, 1000)
    catch
        exit:_ ->
            {{badmatch, {error, test_start_rejected}},
             [{poolboy, new_worker, 1, _} | _]} = await_down(Pool, PRef),
            _ = await_down(Sup, SRef),
            _ = await_down(Held, HRef),
            error({healthy_lease_lost, Path, new_worker_badmatch})
    end.

%% Checkin can return real capacity before the missing slot is repaired.
fixed_repair_early_checkin_test() ->
    with_fixed_repair_pool([3], [3], fun(Pool, Sup, Counter) ->
        Held = poolboy:checkout(Pool),
        {retired, Old} = trigger_start(idle_replacement, Pool, Held),
        await_start_gate(Counter, 3, Sup),
        ok = poolboy:checkin(Pool, Held),
        Status = send_pool_request(Pool, status),
        Idle = send_pool_request(Pool, get_avail_workers),
        release_start_gate(Counter, 3, Sup),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 3),
        {reply, {ready, 1, 0, 0}} = await_pool_reply(Status, 1000),
        {reply, Workers} = await_pool_reply(Idle, 1000),
        ?assertEqual([Held], Workers),
        {Sup, {ok, Replacement}} = start_event(Counter, 4),
        ?assertNotEqual(Old, Replacement),
        ?assertNotEqual(Held, Replacement),
        ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], get_monitors(Pool)),
        ?assertEqual(4, atomics:get(Counter, 1))
    end).

fifo_replacement_order_test() ->
    check_replacement_order(fifo).

lifo_replacement_order_test() ->
    check_replacement_order(lifo).

%% Use the supervisor's start events, not the pool's idle queue, as the oracle.
check_replacement_order(Strategy) ->
    Counter = atomics:new(1, []),
    Args = [{start_probe, {self(), Counter, [3], []}}],
    Options = [{worker_module, poolboy_test_worker}, {size, 2},
               {max_overflow, 0}, {strategy, Strategy}],
    {ok, Pool} = poolboy:start(Options, Args),
    try
        {Sup, {ok, First}} = start_event(Counter, 1),
        {Sup, {ok, Second}} = start_event(Counter, 2),
        ?assertNotEqual(First, Second),
        assert_checkout_order(Pool, Strategy, First, Second),

        %% The original survivor must precede the repaired slot in idle order.
        kill_repair_worker(First),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 3),
        {Sup, {ok, Replacement}} = start_event(Counter, 4),
        ?assertNotEqual(First, Replacement),
        ?assertNotEqual(Second, Replacement),
        assert_checkout_order(Pool, Strategy, Second, Replacement),
        ?assertEqual(4, atomics:get(Counter, 1)),
        ?assertEqual(none, repair_state(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

assert_checkout_order(Pool, Strategy, Older, Newer) ->
    {A, B} = case Strategy of
        fifo -> {Older, Newer};
        lifo -> {Newer, Older}
    end,
    ?assertEqual(A, poolboy:checkout(Pool, false, 1000)),
    ?assertEqual(B, poolboy:checkout(Pool, false, 1000)),
    ?assertEqual({full, 0, 0, 2}, poolboy:status(Pool)),
    ok = gen_server:call(A, ping, 1000),
    ok = gen_server:call(B, ping, 1000),
    ok = poolboy:checkin(Pool, Older),
    ok = poolboy:checkin(Pool, Newer),
    ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool)),
    ?assertEqual([], get_monitors(Pool)).

%% The list reply keeps the 1.5.2 shape: the next worker to hand out is first.
fifo_idle_list_order_test() ->
    check_idle_list_order(fifo).

lifo_idle_list_order_test() ->
    check_idle_list_order(lifo).

%% Return out of checkout order, then let real checkouts confirm the reply.
check_idle_list_order(Strategy) ->
    Options = [{worker_module, poolboy_test_worker}, {size, 3},
               {max_overflow, 0}, {strategy, Strategy}],
    {ok, Pool} = poolboy:start(Options, []),
    try
        [A, B, C] = [poolboy:checkout(Pool, false, 1000) || _ <- lists:seq(1, 3)],
        ok = poolboy:checkin(Pool, B),
        ok = poolboy:checkin(Pool, A),
        ok = poolboy:checkin(Pool, C),
        Expected = case Strategy of
            fifo -> [B, A, C];
            lifo -> [C, A, B]
        end,
        ?assertEqual(Expected, pool_call(Pool, get_avail_workers)),
        ?assertEqual(Expected,
                     [poolboy:checkout(Pool, false, 1000) || _ <- Expected]),
        ?assertEqual([], pool_call(Pool, get_avail_workers))
    after
        ok = pool_call(Pool, stop)
    end.

%% Both losses share one retry, and each replacement goes to the next waiter.
fixed_repair_coalesces_losses_test() ->
    with_fixed_repair_pool([3], [3], fun(Pool, Sup, Counter) ->
        First = poolboy:checkout(Pool),
        Second = poolboy:checkout(Pool),
        kill_repair_worker(First),
        await_start_gate(Counter, 3, Sup),
        kill_repair_worker(Second),

        %% Same-sender requests fence FIFO, timeout cancellation and the
        %% unrelated timer before the supervisor returns the first rejection.
        Older = queue_checkout(Pool),
        ?assertExit({timeout, {gen_server, call, _}},
                    poolboy:checkout(Pool, true, 0)),
        Newer = queue_checkout(Pool),
        Nonblocking = send_pool_request(Pool, {checkout, make_ref(), false}),
        Pool ! {timeout, make_ref(), repair},
        release_start_gate(Counter, 3, Sup),
        {Sup, {error, test_start_rejected}, RejectedAt} = timed_start_event(Counter, 3, 1000),
        {reply, full} = await_pool_reply(Nonblocking, 1000),

        {Sup, {ok, OlderWorker}, OlderAt} = timed_start_event(Counter, 4, 1000),
        {reply, OlderWorker} = await_pool_reply(Older, 1000),
        {Sup, {ok, NewerWorker}, NewerAt} = timed_start_event(Counter, 5, 1000),
        {reply, NewerWorker} = await_pool_reply(Newer, 1000),
        ?assert(OlderAt - RejectedAt >= 99),
        ?assert(NewerAt - OlderAt >= 99),
        ?assertNotEqual(OlderWorker, NewerWorker),
        ?assertEqual({full, 0, 0, 2}, poolboy:status(Pool)),
        ?assertEqual(2, length(get_monitors(Pool))),
        ?assertEqual(none, repair_state(Pool)),
        ?assertEqual(5, atomics:get(Counter, 1)),
        ok = poolboy:checkin(Pool, OlderWorker),
        ok = poolboy:checkin(Pool, NewerWorker),
        ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], get_monitors(Pool))
    end).

%% Exhaustion keeps the healthy lease usable and turns starts into probes.
fixed_repair_pauses_with_a_live_worker_test() ->
    with_fixed_repair_pool([3, 4, 5, 6, 7], [], fun(Pool, Sup, Counter) ->
        Held = poolboy:checkout(Pool),
        [{Held, Lease}] = pool_call(Pool, get_all_monitors),
        trigger_start(idle_replacement, Pool, Held),
        assert_retry_exhaustion(Pool, Sup, Counter),
        ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
        ?assertEqual([{Held, Lease}], pool_call(Pool, get_all_monitors)),
        ok = gen_server:call(Held, ping, 1000),

        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ok = poolboy:checkin(Pool, Held),
        expire_repair_pause(Pool),
        Held = poolboy:checkout(Pool, false, 1000),
        ?assertEqual(6, atomics:get(Counter, 1)),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        {Sup, {error, test_start_rejected}, RejectedAt} = timed_start_event(Counter, 7, 1000),
        assert_paused_until(Pool, RejectedAt),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ?assertEqual(7, atomics:get(Counter, 1)),

        %% A dead borrower cannot consume the healthy worker on checkin.
        1 = erlang:trace(Pool, true, ['receive']),
        try
            {DeadCaller, DeadRef} = start_blocking_checkout(Pool),
            %% The trace shows arrival, not handling. Let the pool monitor the
            %% caller before it dies, or a slow pool gets noproc, not killed.
            ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
            exit(DeadCaller, kill),
            killed = await_down(DeadCaller, DeadRef),
            await_pool_caller_down(Pool, DeadCaller),
            ?assertEqual([{process, self()}], get_monitors(Pool)),
            Older = queue_checkout(Pool),
            Newer = queue_checkout(Pool),
            ok = poolboy:checkin(Pool, Held),
            {reply, Held} = await_pool_reply(Older, 1000),
            ?assertEqual(timeout, await_pool_reply(Newer, 0)),
            ok = poolboy:checkin(Pool, Held),
            {reply, Held} = await_pool_reply(Newer, 1000),

            %% Once the last lease dies while paused, even an infinite waiter exits.
            {BlockedCaller, BlockedRef} = start_blocking_checkout(Pool),
            kill_repair_worker(Held),
            worker_start_failed = await_down(BlockedCaller, BlockedRef),
            ?assertEqual({full, 0, 0, 0}, poolboy:status(Pool)),
            ?assertEqual([], get_monitors(Pool)),
            ?assertEqual(7, atomics:get(Counter, 1))
        after
            erlang:trace(Pool, false, ['receive'])
        end,

        expire_repair_pause(Pool),
        First = poolboy:checkout(Pool, false, 1000),
        {Sup, {ok, First}, StartedAt} = timed_start_event(Counter, 8, 1000),
        assert_paused_until(Pool, StartedAt),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ?assertEqual(8, atomics:get(Counter, 1)),

        %% Nonblocking demand can trigger a probe, but cannot jump the queue.
        Queued = queue_checkout(Pool),
        expire_repair_pause(Pool),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        {Sup, {ok, Second}} = start_event(Counter, 9),
        {reply, Second} = await_pool_reply(Queued, 1000),
        ?assertNotEqual(First, Second),
        ?assertEqual(none, repair_state(Pool)),
        ok = poolboy:checkin(Pool, First),
        ok = poolboy:checkin(Pool, Second),
        ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool))
    end).

%% A queued transaction must exit without entering its callback when every
%% replacement fails. The raw waiter below checks the manager reply separately.
fixed_repair_rejects_empty_pool_waiters_test() ->
    with_fixed_repair_pool([3, 4, 5, 6], [3], fun(Pool, Sup, Counter) ->
        First = poolboy:checkout(Pool),
        Second = poolboy:checkout(Pool),
        Calls = atomics:new(1, []),
        Callback = fun(_) -> atomics:add_get(Calls, 1, 1) end,
        1 = erlang:trace(Pool, true, ['receive']),
        {Caller, Watch} = try
            start_blocking_checkout(Pool, fun() ->
                poolboy:transaction(Pool, Callback, infinity)
            end)
        after
            erlang:trace(Pool, false, ['receive'])
        end,
        %% Both workers are still held: the third monitor belongs to a waiter.
        ?assertEqual({full, 0, 0, 2}, poolboy:status(Pool)),
        ?assert(lists:member({process, Caller}, get_monitors(Pool))),
        kill_repair_worker(First),
        await_start_gate(Counter, 3, Sup),
        kill_repair_worker(Second),
        Waiting = queue_checkout(Pool),
        release_start_gate(Counter, 3, Sup),
        assert_retry_exhaustion(Pool, Sup, Counter),
        {reply, worker_start_failed} = await_pool_reply(Waiting, 1000),
        worker_start_failed = await_down(Caller, Watch),
        ?assertEqual(0, atomics:get(Calls, 1)),
        ?assertEqual([], pool_call(Pool, get_all_monitors)),
        ?assertEqual([], get_monitors(Pool)),
        ?assertEqual([], pool_call(Pool, get_all_workers)),
        ?assertEqual({full, 0, 0, 0}, poolboy:status(Pool)),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ?assertExit(worker_start_failed, poolboy:checkout(Pool, true, 1000)),
        ?assertExit(worker_start_failed,
                    poolboy:transaction(Pool, fun(_) -> error(unexpected_callback) end, 1000)),
        ?assertEqual(6, atomics:get(Counter, 1))
    end).

%% Stopping a pool cancels the active retry and stops its synthetic children.
fixed_repair_stop_during_backoff_test() ->
    with_fixed_repair_pool([3, 4, 5], [], fun(Pool, Sup, Counter) ->
        Held = poolboy:checkout(Pool),
        trigger_start(idle_replacement, Pool, Held),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 3),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 4),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 5),
        {retry, Timer, []} = repair_state(Pool),
        ?assert(is_integer(erlang:read_timer(Timer))),
        Down = [{Pid, monitor(process, Pid)} || Pid <- [Pool, Sup, Held]],
        Pool ! {timeout, make_ref(), repair},
        ?assertEqual({retry, Timer, []}, repair_state(Pool)),
        ok = poolboy:stop(Pool),
        lists:foreach(fun({Pid, Ref}) ->
            ?assertNotEqual(noproc, await_down(Pid, Ref))
        end, Down),
        ?assertEqual(false, erlang:read_timer(Timer)),
        ?assertEqual(5, atomics:get(Counter, 1))
    end).

%% Own the entire unregistered pool, even when an assertion fails.
with_fixed_repair_pool(RejectStarts, GateStarts, Run) ->
    {Pool, Counter} = start_probe_pool(2, 0, RejectStarts, GateStarts),
    try
        {Sup, {ok, First}} = start_event(Counter, 1),
        {Sup, {ok, Second}} = start_event(Counter, 2),
        ?assertNotEqual(First, Second),
        Run(Pool, Sup, Counter)
    after
        case is_process_alive(Pool) of
            true -> poolboy:stop(Pool);
            false -> ok
        end
    end.

%% Reuse the same PID in the same process. Neither API may free the other
%% kind of lease, and a reference from the previous generation is stale.
lease_generation_test() ->
    {Pool, _} = start_probe_pool(1, 0, [], []),
    try
        {Worker, First} = poolboy:checkout_lease(Pool, true, 1000),
        ?assert(is_reference(First)),
        ok = poolboy:checkin(Pool, Worker, First),
        ok = poolboy:checkin(Pool, Worker, First),
        {Worker, Current} = poolboy:checkout_lease(Pool, true, 1000),
        ?assertNotEqual(First, Current),
        [{Worker, Monitor}] = pool_call(Pool, get_all_monitors),
        ok = poolboy:checkin(Pool, Worker, First),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual(full, poolboy:checkout_lease(Pool, false, 1000)),
        ?assertEqual([{Worker, Monitor}], pool_call(Pool, get_all_monitors)),
        ok = poolboy:checkin(Pool, Worker, Current),

        Worker = poolboy:checkout(Pool, false, 1000),
        ok = poolboy:checkin(Pool, Worker, Current),
        ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A delegate may return the exact pair, not a different active worker.
lease_delegated_return_test() ->
    {Pool, _} = start_probe_pool(2, 0, [], []),
    try
        {A, RefA} = poolboy:checkout_lease(Pool, false, 1000),
        {B, RefB} = poolboy:checkout_lease(Pool, false, 1000),
        ?assertNotEqual(A, B),
        {Delegate, Watch} = spawn_monitor(fun() ->
            ok = poolboy:checkin(Pool, A, RefB),
            {full, 0, 0, 2} = poolboy:status(Pool),
            ok = poolboy:checkin(Pool, A, RefA),
            {ready, 1, 0, 1} = poolboy:status(Pool)
        end),
        normal = await_down(Delegate, Watch),
        ?assertEqual([A], pool_call(Pool, get_avail_workers)),
        [{B, _}] = pool_call(Pool, get_all_monitors),
        ?assertEqual([{process, self()}], get_monitors(Pool)),
        ok = poolboy:checkin(Pool, B, RefB),
        ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A real checkout timeout must cancel the tagged waiter, not the holder.
lease_timeout_test() ->
    {Pool, _} = start_probe_pool(1, 0, [], []),
    try
        {Worker, Ref} = poolboy:checkout_lease(Pool, true, 1000),
        ?assertExit({timeout, {gen_server, call, _}},
                    poolboy:checkout_lease(Pool, true, 0)),
        ?assertEqual([{process, self()}], get_monitors(Pool)),
        ok = poolboy:checkin(Pool, Worker, Ref),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% Failed optional starts issue no lease; only a valid return retires the PID.
lease_overflow_test() ->
    {Pool, Counter} = start_probe_pool(0, 1, [1], []),
    try
        ?assertExit(worker_start_failed, poolboy:checkout_lease(Pool, false, 1000)),
        {Sup, {error, test_start_rejected}} = start_event(Counter, 1),
        ?assertEqual([], get_monitors(Pool)),
        {Worker, Ref} = poolboy:checkout_lease(Pool, true, 1000),
        {Sup, {ok, Worker}} = start_event(Counter, 2),
        ok = poolboy:checkin(Pool, Worker, make_ref()),
        ?assertEqual({full, 0, 1, 1}, poolboy:status(Pool)),
        Watch = monitor(process, Worker),
        ok = poolboy:checkin(Pool, Worker, Ref),
        shutdown = await_down(Worker, Watch),
        ?assertEqual({overflow, 0, 0, 0}, poolboy:status(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% The original checkout process remains monitored even for a tagged lease.
lease_owner_down_test() ->
    {Pool, _} = start_probe_pool(1, 0, [], []),
    try
        {Owner, Watch} = spawn_monitor(fun() ->
            exit({held, poolboy:checkout_lease(Pool, true, 1000)})
        end),
        {held, {Worker, OldRef}} = await_down(Owner, Watch),
        {Worker, Ref} = poolboy:checkout_lease(Pool, true, 1000),
        ok = poolboy:checkin(Pool, Worker, OldRef),
        ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
        ok = poolboy:checkin(Pool, Worker, Ref),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A queued lease must retain its own reference on either assignment path.
lease_handoff_test() ->
    check_lease_waiter(return).

lease_repair_handoff_test() ->
    check_lease_waiter(repair).

%% Model a late timeout cast after assignment, not a real clock timeout.
%% The first owner stays alive, so DOWN cannot account for the handoff.
lease_cancel_after_assignment_test() ->
    check_lease_waiter(cancel).

%% Observe the real blocking call before returning or replacing its worker.
check_lease_waiter(Action) ->
    {Pool, Counter} = start_probe_pool(1, 0, [2], []),
    try
        {Sup, {ok, Worker}} = start_event(Counter, 1),
        {Worker, First} = poolboy:checkout_lease(Pool, true, 1000),
        Parent = self(),
        1 = erlang:trace(Pool, true, ['receive']),
        {Next, Watch} = spawn_monitor(fun() ->
            {Pid, Ref} = poolboy:checkout_lease(Pool, true, 2000),
            Parent ! {self(), Pid, Ref},
            receive release -> ok after 2000 -> error(missing_release) end,
            ok = gen_server:call(Pid, work, 1000),
            ok = poolboy:checkin(Pool, Pid, Ref),
            {ready, 1, 0, 0} = poolboy:status(Pool)
        end),
        try
            receive
                {trace, Pool, 'receive', {'$gen_call', {Next, _}, {checkout_lease, _, true}}} -> ok
            after 1000 -> error(missing_lease_waiter)
            end,
            erlang:trace(Pool, false, ['receive']),
            Assigned = case Action of
                return ->
                    ok = poolboy:checkin(Pool, Worker, First),
                    Worker;
                cancel ->
                    %% Fence the waiter and confirm the original lease is still held.
                    ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
                    ?assertEqual(lists:sort([{process, self()}, {process, Next}]),
                                 lists:sort(get_monitors(Pool))),
                    ok = gen_server:cast(Pool, {cancel_waiting, {lease, First}}),
                    Worker;
                repair ->
                    kill_repair_worker(Worker),
                    {Sup, {error, test_start_rejected}} = start_event(Counter, 2),
                    {Sup, {ok, Replacement}} = start_event(Counter, 3),
                    ?assertNotEqual(Worker, Replacement),
                    Replacement
            end,
            receive {Next, Assigned, Current} -> ?assertNotEqual(First, Current)
            after 1500 -> error(missing_lease_handoff)
            end,
            [{Assigned, MRef}] = pool_call(Pool, get_all_monitors),
            %% A repeated cancellation must not release the next borrower's lease.
            case Action of
                cancel ->
                    ok = gen_server:cast(Pool, {cancel_waiting, {lease, First}}),
                    ?assertEqual([{Assigned, MRef}], pool_call(Pool, get_all_monitors));
                _ -> ok
            end,
            ok = poolboy:checkin(Pool, Assigned, First),
            ok = poolboy:checkin(Pool, Assigned),
            ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
            ?assertEqual([{Assigned, MRef}], pool_call(Pool, get_all_monitors)),
            ?assertEqual([{process, Next}], get_monitors(Pool))
        after
            Next ! release,
            normal = await_down(Next, Watch)
        end,
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A raw wildcard must not act as an ETS pattern against other callers' rows.
lease_wildcard_messages_test() ->
    check_wildcard_messages(lease).

legacy_wildcard_messages_test() ->
    check_wildcard_messages(legacy).

%% Two holders, so a wildcard that reached ETS would match more than one row.
check_wildcard_messages(Api) ->
    {Pool, _} = start_probe_pool(2, 0, [], []),
    try
        Checkout = fun() ->
            case Api of
                legacy -> {poolboy:checkout(Pool, false, 1000), legacy};
                lease -> poolboy:checkout_lease(Pool, false, 1000)
            end
        end,
        Leases = [Checkout(), Checkout()],
        Holders = lists:sort(pool_call(Pool, get_all_monitors)),
        Monitors = get_monitors(Pool),
        ?assertEqual(2, length(Holders)),

        ok = gen_server:cast(Pool, {cancel_waiting, '_'}),
        ok = gen_server:cast(Pool, {cancel_waiting, {lease, '_'}}),
        Pool ! {'DOWN', '_', process, self(), forged},
        %% The same sender's status call is handled after all three messages.
        ?assertEqual({full, 0, 0, 2}, poolboy:status(Pool)),
        ?assertEqual(Holders, lists:sort(pool_call(Pool, get_all_monitors))),
        ?assertEqual(Monitors, get_monitors(Pool)),
        ?assert(is_process_alive(Pool)),

        lists:foreach(fun
            ({Worker, legacy}) -> ok = poolboy:checkin(Pool, Worker);
            ({Worker, Ref}) -> ok = poolboy:checkin(Pool, Worker, Ref)
        end, Leases),
        ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], pool_call(Pool, get_all_monitors)),
        ?assertEqual([], get_monitors(Pool))
    after
        case is_process_alive(Pool) of
            true -> pool_call(Pool, stop);
            false -> ok
        end
    end.

%% Returning an idle worker twice must not create a second free slot.
duplicate_idle_checkin_test() ->
    {Pool, Counter} = start_probe_pool(1, 0, [], []),
    try
        {_, {ok, Worker}} = start_event(Counter, 1),
        Worker = poolboy:checkout(Pool, false, 1000),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual([Worker], pool_call(Pool, get_avail_workers)),
        ?assertEqual([], get_monitors(Pool)),
        Worker = poolboy:checkout(Pool, false, 1000),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A duplicate PID-only return is indistinguishable from a delegated return.
duplicate_checkin_after_reassignment_test() ->
    check_reassigned_return(legacy).

%% Neither the first reference nor a PID-only return may free the new lease.
lease_duplicate_checkin_after_reassignment_test() ->
    check_reassigned_return(lease).

%% Reassign the same worker to a live second borrower after an idle interval.
%% The first borrower's status calls fence its casts before we inspect ownership.
check_reassigned_return(Api) ->
    {Pool, Counter} = start_probe_pool(1, 0, [], []),
    try
        {_, {ok, Worker}} = start_event(Counter, 1),
        Checkout = fun() ->
            case Api of
                legacy ->
                    Worker = poolboy:checkout(Pool, false, 1000),
                    legacy;
                lease ->
                    {Worker, Ref} = poolboy:checkout_lease(Pool, false, 1000),
                    true = is_reference(Ref),
                    Ref
            end
        end,
        Checkin = fun
            (legacy) -> poolboy:checkin(Pool, Worker);
            (Ref) -> poolboy:checkin(Pool, Worker, Ref)
        end,
        First = Checkout(),
        [{Worker, OldRef}] = pool_call(Pool, get_all_monitors),
        ok = Checkin(First),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),

        Parent = self(),
        {Next, Watch} = spawn_monitor(fun() ->
            Current = Checkout(),
            Parent ! {self(), Current},
            receive release -> ok after 2000 -> error(missing_release) end,
            ok = Checkin(Current),
            {ready, 1, 0, 0} = gen_server:call(Pool, status, 1000)
        end),
        try
            receive
                {Next, Current} when Api =:= lease -> ?assertNotEqual(First, Current);
                {Next, legacy} when Api =:= legacy -> ok
            after 1000 -> error(missing_checkout)
            end,
            [{Worker, NewRef}] = pool_call(Pool, get_all_monitors),
            ?assertNotEqual(OldRef, NewRef),
            ?assertEqual([{process, Next}], get_monitors(Pool)),
            ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),

            ok = Checkin(First),
            case Api of
                legacy ->
                    %% The pool exposes the PID even though Next has not returned it.
                    ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
                    ?assertEqual([Worker], pool_call(Pool, get_avail_workers)),
                    ?assertEqual([], pool_call(Pool, get_all_monitors)),
                    ?assertEqual([], get_monitors(Pool)),
                    ?assert(is_process_alive(Next));
                lease ->
                    ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
                    ?assertEqual([{Worker, NewRef}], pool_call(Pool, get_all_monitors)),
                    ok = poolboy:checkin(Pool, Worker),
                    ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
                    ?assertEqual([{Worker, NewRef}], pool_call(Pool, get_all_monitors)),
                    ?assertEqual([{process, Next}], get_monitors(Pool))
            end
        after
            Next ! release,
            normal = await_down(Next, Watch)
        end,
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual([Worker], pool_call(Pool, get_avail_workers)),
        ?assertEqual([], pool_call(Pool, get_all_monitors)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% Cancel B only after A, B and C are all waiting behind the same lease.
cancel_middle_waiter_test() ->
    {Pool, Counter} = start_probe_pool(1, 0, [], []),
    try
        {_, {ok, Worker}} = start_event(Counter, 1),
        Worker = poolboy:checkout(Pool, true, 1000),
        A = queue_checkout(Pool),
        CancelRef = make_ref(),
        B = send_pool_request(Pool, {checkout, CancelRef, true}),
        C = queue_checkout(Pool),
        %% get_monitors fences the requests and includes the current borrower.
        ?assertEqual(4, length(get_monitors(Pool))),
        ok = gen_server:cast(Pool, {cancel_waiting, CancelRef}),
        ?assertEqual(3, length(get_monitors(Pool))),

        ok = poolboy:checkin(Pool, Worker),
        {reply, Worker} = await_pool_reply(A, 1000),
        ?assertEqual(timeout, await_pool_reply(C, 0)),
        ok = poolboy:checkin(Pool, Worker),
        {reply, Worker} = await_pool_reply(C, 1000),
        ok = poolboy:checkin(Pool, Worker),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual(timeout, await_pool_reply(B, 0)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% A delayed start can finish before the pool processes a cancellation.
%% Keep the original caller alive so DOWN cannot cause the handoff instead.
cancel_after_assignment_test() ->
    {Pool, Counter} = start_probe_pool(1, 1, [], [2]),
    try
        {Sup, {ok, Base}} = start_event(Counter, 1),
        Base = poolboy:checkout(Pool, true, 1000),
        CancelRef = make_ref(),
        Request = send_pool_request(Pool, {checkout, CancelRef, true}),
        await_start_gate(Counter, 2, Sup),
        release_start_gate(Counter, 2, Sup),
        {Sup, {ok, Extra}} = start_event(Counter, 2),
        {reply, Extra} = await_pool_reply(Request, 1000),
        {Extra, OldRef} = lists:keyfind(Extra, 1, pool_call(Pool, get_all_monitors)),

        Parent = self(),
        {Next, Watch} = spawn_monitor(fun() ->
            Waiting = queue_checkout(Pool),
            %% Same-sender status proves the checkout reached the full pool.
            {full, 0, 1, 2} = gen_server:call(Pool, status, 1000),
            Parent ! {self(), queued},
            {reply, Extra} = await_pool_reply(Waiting, 1000),
            Parent ! {self(), Extra},
            receive use_worker -> ok after 1500 -> error(missing_release) end,
            ok = gen_server:call(Extra, work, 1000),
            ok = poolboy:checkin(Pool, Extra),
            {overflow, 0, 0, 1} = gen_server:call(Pool, status, 1000)
        end),
        receive {Next, queued} -> ok after 1000 -> error(missing_waiter) end,
        ok = gen_server:cast(Pool, {cancel_waiting, CancelRef}),
        receive {Next, Extra} -> ok after 1000 -> error(missing_handoff) end,
        {Extra, NewRef} = lists:keyfind(Extra, 1, pool_call(Pool, get_all_monitors)),
        ?assertNotEqual(OldRef, NewRef),

        %% Replaying the old cancellation must not return the new lease.
        ok = gen_server:cast(Pool, {cancel_waiting, CancelRef}),
        ?assertEqual(full, poolboy:checkout(Pool, false, 1000)),
        {Extra, NewRef} = lists:keyfind(Extra, 1, pool_call(Pool, get_all_monitors)),
        ?assert(lists:member({process, Next}, get_monitors(Pool))),
        Next ! use_worker,
        normal = await_down(Next, Watch),
        ok = poolboy:checkin(Pool, Base),
        ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
        ?assertEqual(2, atomics:get(Counter, 1)),
        ?assertEqual([], get_monitors(Pool))
    after
        ok = pool_call(Pool, stop)
    end.

%% Send several requests in order without creating another test process.
queue_checkout(Pool) ->
    send_pool_request(Pool, {checkout, make_ref(), true}).

%% Use the local gen_server call envelope to keep same-sender ordering on OTP 22.
send_pool_request(Pool, Request) ->
    Ref = make_ref(),
    Pool ! {'$gen_call', {self(), Ref}, Request},
    Ref.

%% A timed-out observation deliberately leaves a later reply available.
await_pool_reply(Ref, Timeout) ->
    receive
        {Ref, Reply} -> {reply, Reply}
    after Timeout -> timeout
    end.

%% Verify an actual worker exit, without waiting on a fixed sleep.
kill_repair_worker(Worker) ->
    Ref = monitor(process, Worker),
    exit(Worker, kill),
    killed = await_down(Worker, Ref).

%% The last field is the repair state; avoid duplicating the full record.
repair_state(Pool) ->
    State = sys:get_state(Pool),
    element(tuple_size(State), State).

%% Advance only the isolated pool's pause deadline, not the system clock.
expire_repair_pause(Pool) ->
    sys:replace_state(Pool, fun(State) ->
        Last = tuple_size(State),
        {paused, _} = element(Last, State),
        setelement(Last, State, {paused, erlang:monotonic_time(millisecond) - 1})
    end).

%% A failed or partially successful probe sets a full cooldown, not a timer.
assert_paused_until(Pool, AttemptAt) ->
    {paused, Until} = repair_state(Pool),
    ?assert(Until - AttemptAt >= 5000),
    ?assert(Until - erlang:monotonic_time(millisecond) =< 5000).

%% Check real timer spacing and the absence of a fifth background start.
assert_retry_exhaustion(Pool, Sup, Counter) ->
    {Sup, {error, test_start_rejected}, First} = timed_start_event(Counter, 3, 1000),
    {Sup, {error, test_start_rejected}, Second} = timed_start_event(Counter, 4, 1000),
    {Sup, {error, test_start_rejected}, Third} = timed_start_event(Counter, 5, 1000),
    {Sup, {error, test_start_rejected}, Fourth} = timed_start_event(Counter, 6, 2600),
    %% Allow for millisecond timestamp granularity.
    ?assert(Second - First >= 99),
    ?assert(Third - Second >= 499),
    ?assert(Fourth - Third >= 1999),
    assert_paused_until(Pool, Fourth),
    receive
        {Counter, 7, Sup, _, _} -> error(unexpected_background_start)
    after 150 -> ok
    end,
    ?assertEqual(6, atomics:get(Counter, 1)).

%% Keep the existing infinite checkout path for borrower lifecycle tests.
start_blocking_checkout(Pool) ->
    start_blocking_checkout(Pool, fun() -> poolboy:checkout(Pool, true, infinity) end).

%% Fence the actual blocking checkout sent by this caller, including transactions.
start_blocking_checkout(Pool, Request) ->
    {Pid, Ref} = spawn_monitor(Request),
    receive
        {trace, Pool, 'receive', {'$gen_call', {Pid, _}, {checkout, _, true}}} ->
            {Pid, Ref}
    after 1000 -> error(missing_blocking_checkout)
    end.

%% A test-side DOWN alone does not prove the pool has received its own DOWN.
await_pool_caller_down(Pool, Caller) ->
    receive
        {trace, Pool, 'receive', {'DOWN', _, process, Caller, killed}} -> ok
    after 1000 -> error(missing_waiter_down)
    end.

%% Match only the monitor installed before this scenario's trigger.
await_down(Pid, Ref) ->
    receive
        {'DOWN', Ref, process, Pid, Reason} -> Reason
    after 1500 -> error({missing_down, Pid})
    end.

%% Tell a worker to exit and await its impending doom.
kill_worker(Pid) ->
    erlang:monitor(process, Pid),
    pool_call(Pid, die),
    receive
        {'DOWN', _, process, Pid, _} ->
            ok
    end.

checkin_worker(Pid, Worker) ->
    %% There's no easy way to wait for a checkin to complete, because it's
    %% async and the supervisor may kill the process if it was an overflow
    %% worker. The only solution seems to be a nasty hardcoded sleep.
    poolboy:checkin(Pid, Worker),
    timer:sleep(500).


transaction_timeout_without_exit() ->
    {ok, Pid} = new_pool(1, 0),
    ?assertEqual({ready,1,0,0}, pool_call(Pid, status)),
    WorkerList = pool_call(Pid, get_all_workers),
    ?assertMatch([_], WorkerList),
    spawn(poolboy, transaction, [Pid,
        fun(Worker) ->
            ok = pool_call(Worker, work)
        end,
        0]),
    timer:sleep(100),
    ?assertEqual(WorkerList, pool_call(Pid, get_all_workers)),
    ?assertEqual({ready,1,0,0}, pool_call(Pid, status)),
    ok = pool_call(Pid, stop).


transaction_timeout() ->
    {ok, Pid} = new_pool(1, 0),
    ?assertEqual({ready,1,0,0}, pool_call(Pid, status)),
    WorkerList = pool_call(Pid, get_all_workers),
    ?assertMatch([_], WorkerList),
    ?assertExit(
        {timeout, _},
        poolboy:transaction(Pid,
            fun(Worker) ->
                ok = pool_call(Worker, work)
            end,
            0)),
    ?assertEqual(WorkerList, pool_call(Pid, get_all_workers)),
    ?assertEqual({ready,1,0,0}, pool_call(Pid, status)),
    ok = pool_call(Pid, stop).


pool_startup() ->
    %% Check basic pool operation.
    {ok, Pid} = new_pool(10, 5),
    ?assertEqual(10, length(pool_call(Pid, get_avail_workers))),
    poolboy:checkout(Pid),
    ?assertEqual(9, length(pool_call(Pid, get_avail_workers))),
    Worker = poolboy:checkout(Pid),
    ?assertEqual(8, length(pool_call(Pid, get_avail_workers))),
    checkin_worker(Pid, Worker),
    ?assertEqual(9, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(1, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

pool_overflow() ->
    %% Check that the pool overflows properly.
    {ok, Pid} = new_pool(5, 5),
    Workers = [poolboy:checkout(Pid) || _ <- lists:seq(0, 6)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(7, length(pool_call(Pid, get_all_workers))),
    [A, B, C, D, E, F, G] = Workers,
    checkin_worker(Pid, A),
    checkin_worker(Pid, B),
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, C),
    checkin_worker(Pid, D),
    ?assertEqual(2, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, E),
    checkin_worker(Pid, F),
    ?assertEqual(4, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, G),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(0, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

pool_empty() ->
    %% Checks that the the pool handles the empty condition correctly when
    %% overflow is enabled.
    {ok, Pid} = new_pool(5, 2),
    Workers = [poolboy:checkout(Pid) || _ <- lists:seq(0, 6)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(7, length(pool_call(Pid, get_all_workers))),
    [A, B, C, D, E, F, G] = Workers,
    Self = self(),
    spawn(fun() ->
        Worker = poolboy:checkout(Pid),
        Self ! got_worker,
        checkin_worker(Pid, Worker)
    end),

    %% Spawned process should block waiting for worker to be available.
    receive
        got_worker -> ?assert(false)
    after
        500 -> ?assert(true)
    end,
    checkin_worker(Pid, A),
    checkin_worker(Pid, B),

    %% Spawned process should have been able to obtain a worker.
    receive
        got_worker -> ?assert(true)
    after
        500 -> ?assert(false)
    end,
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, C),
    checkin_worker(Pid, D),
    ?assertEqual(2, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, E),
    checkin_worker(Pid, F),
    ?assertEqual(4, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, G),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(0, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

pool_empty_no_overflow() ->
    %% Checks the pool handles the empty condition properly when overflow is
    %% disabled.
    {ok, Pid} = new_pool(5, 0),
    Workers = [poolboy:checkout(Pid) || _ <- lists:seq(0, 4)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    [A, B, C, D, E] = Workers,
    Self = self(),
    spawn(fun() ->
        Worker = poolboy:checkout(Pid),
        Self ! got_worker,
        checkin_worker(Pid, Worker)
    end),

    %% Spawned process should block waiting for worker to be available.
    receive
        got_worker -> ?assert(false)
    after
        500 -> ?assert(true)
    end,
    checkin_worker(Pid, A),
    checkin_worker(Pid, B),

    %% Spawned process should have been able to obtain a worker.
    receive
        got_worker -> ?assert(true)
    after
        500 -> ?assert(false)
    end,
    ?assertEqual(2, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, C),
    checkin_worker(Pid, D),
    ?assertEqual(4, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    checkin_worker(Pid, E),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(0, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

worker_death() ->
    %% Check that dead workers are only restarted when the pool is not full
    %% and the overflow count is 0. Meaning, don't restart overflow workers.
    {ok, Pid} = new_pool(5, 2),
    Worker = poolboy:checkout(Pid),
    kill_worker(Worker),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    [A, B, C|_Workers] = [poolboy:checkout(Pid) || _ <- lists:seq(0, 6)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(7, length(pool_call(Pid, get_all_workers))),
    kill_worker(A),
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(6, length(pool_call(Pid, get_all_workers))),
    kill_worker(B),
    kill_worker(C),
    ?assertEqual(1, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(4, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

worker_death_while_full() ->
    %% Check that if a worker dies while the pool is full and there is a
    %% queued checkout, a new worker is started and the checkout serviced.
    %% If there are no queued checkouts, a new worker is not started.
    {ok, Pid} = new_pool(5, 2),
    Worker = poolboy:checkout(Pid),
    kill_worker(Worker),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    [A, B|_Workers] = [poolboy:checkout(Pid) || _ <- lists:seq(0, 6)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(7, length(pool_call(Pid, get_all_workers))),
    Self = self(),
    spawn(fun() ->
        poolboy:checkout(Pid),
        Self ! got_worker,
        %% XXX: Don't release the worker. We want to also test what happens
        %% when the worker pool is full and a worker dies with no queued
        %% checkouts.
        timer:sleep(5000)
    end),

    %% Spawned process should block waiting for worker to be available.
    receive
        got_worker -> ?assert(false)
    after
        500 -> ?assert(true)
    end,
    kill_worker(A),

    %% Spawned process should have been able to obtain a worker.
    receive
        got_worker -> ?assert(true)
    after
        1000 -> ?assert(false)
    end,
    kill_worker(B),
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(6, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(6, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

worker_death_while_full_no_overflow() ->
    %% Check that if a worker dies while the pool is full and there's no
    %% overflow, a new worker is started unconditionally and any queued
    %% checkouts are serviced.
    {ok, Pid} = new_pool(5, 0),
    Worker = poolboy:checkout(Pid),
    kill_worker(Worker),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    [A, B, C|_Workers] = [poolboy:checkout(Pid) || _ <- lists:seq(0, 4)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    Self = self(),
    spawn(fun() ->
        poolboy:checkout(Pid),
        Self ! got_worker,
        %% XXX: Do not release, need to also test when worker dies and no
        %% checkouts queued.
        timer:sleep(5000)
    end),

    %% Spawned process should block waiting for worker to be available.
    receive
        got_worker -> ?assert(false)
    after
        500 -> ?assert(true)
    end,
    kill_worker(A),

    %% Spawned process should have been able to obtain a worker.
    receive
        got_worker -> ?assert(true)
    after
        1000 -> ?assert(false)
    end,
    kill_worker(B),
    ?assertEqual(1, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    kill_worker(C),
    ?assertEqual(2, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(3, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

pool_full_nonblocking_no_overflow() ->
    %% Check that when the pool is full, checkouts return 'full' when the
    %% option to use non-blocking checkouts is used.
    {ok, Pid} = new_pool(5, 0),
    Workers = [poolboy:checkout(Pid) || _ <- lists:seq(0, 4)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(full, poolboy:checkout(Pid, false)),
    ?assertEqual(full, poolboy:checkout(Pid, false)),
    A = hd(Workers),
    checkin_worker(Pid, A),
    ?assertEqual(A, poolboy:checkout(Pid)),
    ?assertEqual(5, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

pool_full_nonblocking() ->
    %% Check that when the pool is full, checkouts return 'full' when the
    %% option to use non-blocking checkouts is used.
    {ok, Pid} = new_pool(5, 5),
    Workers = [poolboy:checkout(Pid) || _ <- lists:seq(0, 9)],
    ?assertEqual(0, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(10, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(full, poolboy:checkout(Pid, false)),
    A = hd(Workers),
    checkin_worker(Pid, A),
    NewWorker = poolboy:checkout(Pid, false),
    ?assertEqual(false, is_process_alive(A)), %% Overflow workers get shutdown
    ?assert(is_pid(NewWorker)),
    ?assertEqual(full, poolboy:checkout(Pid, false)),
    ?assertEqual(10, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

owner_death() ->
    %% Check that a dead owner (a process that dies with a worker checked out)
    %% causes the pool to dismiss the worker and prune the state space.
    {ok, Pid} = new_pool(5, 5),
    spawn(fun() ->
        poolboy:checkout(Pid),
        receive after 500 -> exit(normal) end
    end),
    timer:sleep(1000),
    ?assertEqual(5, length(pool_call(Pid, get_avail_workers))),
    ?assertEqual(5, length(pool_call(Pid, get_all_workers))),
    ?assertEqual(0, length(pool_call(Pid, get_all_monitors))),
    ok = pool_call(Pid, stop).

checkin_after_exception_in_transaction() ->
    {ok, Pool} = new_pool(2, 0),
    ?assertEqual(2, length(pool_call(Pool, get_avail_workers))),
    Tx = fun(Worker) ->
        ?assert(is_pid(Worker)),
        ?assertEqual(1, length(pool_call(Pool, get_avail_workers))),
        throw(it_on_the_ground),
        ?assert(false)
    end,
    try
        poolboy:transaction(Pool, Tx)
    catch
        throw:it_on_the_ground -> ok
    end,
    ?assertEqual(2, length(pool_call(Pool, get_avail_workers))),
    ok = pool_call(Pool, stop).

pool_returns_status() ->
    {ok, Pool} = new_pool(2, 0),
    ?assertEqual({ready, 2, 0, 0}, poolboy:status(Pool)),
    poolboy:checkout(Pool),
    ?assertEqual({ready, 1, 0, 1}, poolboy:status(Pool)),
    poolboy:checkout(Pool),
    ?assertEqual({full, 0, 0, 2}, poolboy:status(Pool)),
    ok = pool_call(Pool, stop),

    {ok, Pool2} = new_pool(1, 1),
    ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool2)),
    poolboy:checkout(Pool2),
    ?assertEqual({overflow, 0, 0, 1}, poolboy:status(Pool2)),
    poolboy:checkout(Pool2),
    ?assertEqual({full, 0, 1, 2}, poolboy:status(Pool2)),
    ok = pool_call(Pool2, stop),

    {ok, Pool3} = new_pool(0, 2),
    ?assertEqual({overflow, 0, 0, 0}, poolboy:status(Pool3)),
    poolboy:checkout(Pool3),
    ?assertEqual({overflow, 0, 1, 1}, poolboy:status(Pool3)),
    poolboy:checkout(Pool3),
    ?assertEqual({full, 0, 2, 2}, poolboy:status(Pool3)),
    ok = pool_call(Pool3, stop),

    {ok, Pool4} = new_pool(0, 0),
    ?assertEqual({full, 0, 0, 0}, poolboy:status(Pool4)),
    ok = pool_call(Pool4, stop).

demonitors_previously_waiting_processes() ->
    {ok, Pool} = new_pool(1,0),
    Self = self(),
    Pid = spawn(fun() ->
        W = poolboy:checkout(Pool),
        Self ! ok,
        timer:sleep(500),
        poolboy:checkin(Pool, W),
        receive ok -> ok end
    end),
    receive ok -> ok end,
    Worker = poolboy:checkout(Pool),
    ?assertEqual(1, length(get_monitors(Pool))),
    poolboy:checkin(Pool, Worker),
    timer:sleep(500),
    ?assertEqual(0, length(get_monitors(Pool))),
    Pid ! ok,
    ok = pool_call(Pool, stop).

demonitors_when_checkout_cancelled() ->
    {ok, Pool} = new_pool(1,0),
    Self = self(),
    Pid = spawn(fun() ->
        poolboy:checkout(Pool),
        try poolboy:checkout(Pool, true, 1000)
        catch
            exit:{timeout, {gen_server, call, _}} -> ok
        end,
        Self ! ok,
        receive ok -> ok end
    end),
    timer:sleep(500),
    ?assertEqual(2, length(get_monitors(Pool))),
    receive ok -> ok end,
    ?assertEqual(1, length(get_monitors(Pool))),
    Pid ! ok,
    ok = pool_call(Pool, stop).

default_strategy_lifo() ->
    %% Default strategy is LIFO
    {ok, Pid} = new_pool(2, 0),
    Worker1 = poolboy:checkout(Pid),
    ok = poolboy:checkin(Pid, Worker1),
    Worker1 = poolboy:checkout(Pid),
    ok = pool_call(Pid, stop).

lifo_strategy() ->
    {ok, Pid} = new_pool(2, 0, lifo),
    Worker1 = poolboy:checkout(Pid),
    ok = poolboy:checkin(Pid, Worker1),
    Worker1 = poolboy:checkout(Pid),
    ok = pool_call(Pid, stop).

fifo_strategy() ->
    {ok, Pid} = new_pool(2, 0, fifo),
    Worker1 = poolboy:checkout(Pid),
    ok = poolboy:checkin(Pid, Worker1),
    Worker2 = poolboy:checkout(Pid),
    ?assert(Worker1 =/= Worker2),
    Worker1 = poolboy:checkout(Pid),
    ok = pool_call(Pid, stop).

reuses_waiting_monitor_on_worker_exit() ->
    {ok, Pool} = new_pool(1,0),

    Self = self(),
    Pid = spawn(fun() ->
        Worker = poolboy:checkout(Pool),
        Self ! {worker, Worker},
        poolboy:checkout(Pool),
        receive ok -> ok end
    end),

    Worker = receive {worker, Worker1} -> Worker1 end,
    Ref = monitor(process, Worker),
    exit(Worker, kill),
    receive
        {'DOWN', Ref, _, _, _} ->
            ok
    end,

    ?assertEqual(1, length(get_monitors(Pool))),

    Pid ! ok,
    ok = pool_call(Pool, stop).

get_monitors(Pid) ->
    %% Synchronise with the Pid to ensure it has handled all expected work.
    _ = sys:get_status(Pid),
    [{monitors, Monitors}] = erlang:process_info(Pid, [monitors]),
    Monitors.

new_pool(Size, MaxOverflow) ->
    poolboy:start_link([{name, {local, poolboy_test}},
                        {worker_module, poolboy_test_worker},
                        {size, Size}, {max_overflow, MaxOverflow}]).

new_pool(Size, MaxOverflow, Strategy) ->
    poolboy:start_link([{name, {local, poolboy_test}},
                        {worker_module, poolboy_test_worker},
                        {size, Size}, {max_overflow, MaxOverflow},
                        {strategy, Strategy}]).

%% A stop reply can precede the release of the registered pool name.
pool_call(Pid, stop) when is_pid(Pid) ->
    Ref = monitor(process, Pid),
    try
        ok = poolboy:stop(Pid),
        normal = await_down(Pid, Ref),
        ok
    after
        demonitor(Ref, [flush])
    end;
pool_call(ServerRef, Request) ->
    gen_server:call(ServerRef, Request).
