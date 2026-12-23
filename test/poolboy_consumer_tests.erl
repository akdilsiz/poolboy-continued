%% What a consumer of the pool observes when its connection misbehaves. The
%% test process is the peer; the worker below owns one socket to it. A unix
%% domain socket needs no network interface, so it also works in the isolated
%% test sandboxes.
-module(poolboy_consumer_tests).
-behaviour(gen_server).
-behaviour(poolboy_worker).

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("eunit/include/eunit.hrl").

%% The first borrower times out and returns before the peer has answered.
early_return_legacy_test() ->
    check_late_reply(legacy, idle).

early_return_lease_test() ->
    check_late_reply(lease, idle).

%% The reply arrives after the same worker went to a second borrower.
late_reply_legacy_test() ->
    check_late_reply(legacy, reassigned).

late_reply_lease_test() ->
    check_late_reply(lease, reassigned).

%% FIN with a request outstanding: the pool learns of the exit before the
%% borrower returns the worker.
fin_outstanding_legacy_test() ->
    check_fin_outstanding(legacy).

fin_outstanding_lease_test() ->
    check_fin_outstanding(lease).

%% The other order: the return reaches the pool before the worker has exited.
fin_return_before_exit_legacy_test() ->
    check_return_before_exit(legacy).

fin_return_before_exit_lease_test() ->
    check_return_before_exit(lease).

%% FIN while idle: the pool replaces the worker before anyone asks for it.
fin_idle_test() ->
    with_peer_pool(fun(Pool, Listener, Peer) ->
        [Worker] = idle_workers(Pool),
        ok = gen_tcp:shutdown(Peer, write),
        await_peer_closed(Worker),
        retire_and_await(Pool, Worker),
        NewPeer = accept(Listener),
        New = assert_replaced(Pool, Worker),

        {Borrower, Watch} = start_borrower(legacy, Pool, <<"first">>),
        ?assertEqual(New, borrowed(Borrower)),
        ?assertEqual(<<"first">>, recv_command(NewPeer)),
        answer(NewPeer, <<"first">>),
        ?assertEqual({ok, <<"reply:first">>}, outcome(Borrower)),
        finish(Borrower, Watch),
        assert_idle(Pool, New),
        [Peer, NewPeer]
    end).

%% The pool has no health check. Until the worker exits, a checkout still
%% receives it although its connection is already closed.
fin_idle_lent_before_exit_test() ->
    with_peer_pool(fun(Pool, Listener, Peer) ->
        [Worker] = idle_workers(Pool),
        ok = gen_tcp:shutdown(Peer, write),
        await_peer_closed(Worker),
        1 = erlang:trace(Worker, true, ['receive']),
        {Borrower, Watch} = start_borrower(legacy, Pool, <<"first">>),
        ?assertEqual(Worker, borrowed(Borrower)),
        await_command(Worker, Borrower, <<"first">>),
        retire_and_await(Pool, Worker),

        ?assertEqual({exit, shutdown}, outcome(Borrower)),
        NewPeer = accept(Listener),
        New = assert_replaced(Pool, Worker),
        finish(Borrower, Watch),
        assert_idle(Pool, New),
        %% Neither connection ever carries the failed command.
        [Peer, NewPeer]
    end).

%% A return only ends the lease. The busy worker is free at once, and the next
%% borrower's command waits behind the abandoned one.
check_late_reply(Api, When) ->
    with_peer_pool(fun(Pool, _Listener, Peer) ->
        [Worker] = idle_workers(Pool),
        ReturnAgain = time_out_and_return(Api, Pool),
        assert_idle(Pool, Worker),
        ?assertEqual(<<"first">>, recv_command(Peer)),
        case When of
            idle ->
                answer(Peer, <<"first">>),
                assert_late_reply(Worker),
                assert_idle(Pool, Worker);
            reassigned -> ok
        end,

        1 = erlang:trace(Worker, true, ['receive']),
        {Next, Watch} = start_borrower(Api, Pool, <<"second">>),
        ?assertEqual(Worker, borrowed(Next)),
        await_command(Worker, Next, <<"second">>),
        case When of
            reassigned -> answer(Peer, <<"first">>);
            idle -> ok
        end,
        ?assertEqual(<<"second">>, recv_command(Peer)),
        answer(Peer, <<"second">>),
        ?assertEqual({ok, <<"reply:second">>}, outcome(Next)),
        case When of
            reassigned -> assert_late_reply(Worker);
            idle -> ok
        end,

        %% A repeated lease return must not free the second borrower's lease.
        ok = ReturnAgain(),
        ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),
        ?assertEqual([{process, Next}], process_monitors(Pool)),
        finish(Next, Watch),
        assert_idle(Pool, Worker),
        [Peer]
    end).

%% The borrower gets the worker's error, and the pool drops its lease on the
%% worker's EXIT, so the later return of the dead PID changes nothing.
check_fin_outstanding(Api) ->
    with_peer_pool(fun(Pool, Listener, Peer) ->
        [Worker] = idle_workers(Pool),
        {Borrower, Watch} = start_borrower(Api, Pool, <<"first">>),
        ?assertEqual(<<"first">>, recv_command(Peer)),
        ok = gen_tcp:shutdown(Peer, write),
        await_peer_closed(Worker),
        ?assertEqual({error, closed}, outcome(Borrower)),
        retire_and_await(Pool, Worker),

        %% The dead worker's lease is gone although its borrower still runs.
        NewPeer = accept(Listener),
        New = assert_replaced(Pool, Worker),
        finish(Borrower, Watch),
        assert_idle(Pool, New),

        {Next, NextWatch} = start_borrower(Api, Pool, <<"second">>),
        ?assertEqual(New, borrowed(Next)),
        ?assertEqual(<<"second">>, recv_command(NewPeer)),
        answer(NewPeer, <<"second">>),
        ?assertEqual({ok, <<"reply:second">>}, outcome(Next)),
        finish(Next, NextWatch),
        assert_idle(Pool, New),
        [Peer, NewPeer]
    end).

%% A queued borrower receives the returned worker even though it is about to
%% exit. Its command fails without being sent, and nothing retries it.
check_return_before_exit(Api) ->
    with_peer_pool(fun(Pool, Listener, Peer) ->
        [Worker] = idle_workers(Pool),
        {First, FirstWatch} = start_borrower(Api, Pool, <<"first">>),
        ?assertEqual(<<"first">>, recv_command(Peer)),
        {Next, NextWatch} = queue_borrower(Api, Pool, <<"second">>),
        ?assertEqual({full, 0, 0, 1}, poolboy:status(Pool)),

        1 = erlang:trace(Worker, true, ['receive']),
        ok = gen_tcp:shutdown(Peer, write),
        await_peer_closed(Worker),
        ?assertEqual({error, closed}, outcome(First)),
        finish(First, FirstWatch),
        ?assertEqual(Worker, borrowed(Next)),
        await_command(Worker, Next, <<"second">>),
        retire_and_await(Pool, Worker),

        ?assertEqual({exit, shutdown}, outcome(Next)),
        NewPeer = accept(Listener),
        New = assert_replaced(Pool, Worker),
        finish(Next, NextWatch),
        assert_idle(Pool, New),
        [Peer, NewPeer]
    end).

%% The first borrower gives up on its command and returns the worker while the
%% peer still owes the reply. The result repeats a lease return; a repeated
%% PID-only transaction return has no defined owner and is not attempted.
time_out_and_return(legacy, Pool) ->
    Use = fun(Worker) -> command(Worker, <<"first">>, 0) end,
    ?assertExit({timeout, {gen_server, call, _}},
                poolboy:transaction(Pool, Use, 1000)),
    fun() -> ok end;
time_out_and_return(lease, Pool) ->
    {Worker, Ref} = poolboy:checkout_lease(Pool, false, 1000),
    ?assertExit({timeout, {gen_server, call, _}},
                command(Worker, <<"first">>, 0)),
    ok = poolboy:checkin(Pool, Worker, Ref),
    fun() ->
        ok = poolboy:checkin(Pool, Worker, Ref),
        poolboy:checkin(Pool, Worker)
    end.

%% The reply from the same worker to this process fences the late one. Before
%% OTP 24 gen_server:call has no reply alias, so the timed out borrower finds
%% the late reply in its mailbox; from OTP 24 it is dropped.
assert_late_reply(Worker) ->
    ok = gen_server:call(Worker, ping, 1000),
    Expected = case list_to_integer(erlang:system_info(otp_release)) < 24 of
        true -> [<<"reply:first">>];
        false -> []
    end,
    ?assertEqual(Expected, late_replies()).

%% Drain replies that reached this process without a waiting call.
late_replies() ->
    receive
        {Tag, {ok, Reply}} when is_reference(Tag) -> [Reply | late_replies()]
    after 0 -> []
    end.

%% Start a borrower that reports its worker and outcome, then keeps the worker
%% until told to return it.
start_borrower(Api, Pool, Command) ->
    Parent = self(),
    spawn_monitor(fun() ->
        lend(Api, Pool, fun(Worker) ->
            Parent ! {self(), worker, Worker},
            Outcome = try command(Worker, Command, 2000)
            catch
                exit:{Reason, {gen_server, call, _}} -> {exit, Reason}
            end,
            Parent ! {self(), outcome, Outcome},
            receive finish -> ok after 2000 -> error(missing_finish) end
        end),
        %% Its own status call fences the asynchronous return before it exits.
        poolboy:status(Pool)
    end).

%% Return only once the pool has the new borrower's checkout request.
queue_borrower(Api, Pool, Command) ->
    1 = erlang:trace(Pool, true, ['receive']),
    try
        {Pid, _} = Borrower = start_borrower(Api, Pool, Command),
        receive
            {trace, Pool, 'receive', {'$gen_call', {Pid, _}, _}} -> Borrower
        after 1000 -> error(missing_waiter)
        end
    after
        erlang:trace(Pool, false, ['receive'])
    end.

%% The legacy consumer path is transaction/3; the lease path is its analogue.
lend(legacy, Pool, Use) ->
    poolboy:transaction(Pool, Use, 2000);
lend(lease, Pool, Use) ->
    {Worker, Ref} = poolboy:checkout_lease(Pool, true, 2000),
    try
        Use(Worker)
    after
        ok = poolboy:checkin(Pool, Worker, Ref)
    end.

%% Bounded reads of one borrower's two reports.
borrowed(Pid) ->
    receive
        {Pid, worker, Worker} -> Worker
    after 1500 -> error(missing_checkout)
    end.

outcome(Pid) ->
    receive
        {Pid, outcome, Outcome} -> Outcome
    after 1500 -> error(missing_outcome)
    end.

%% A normal exit means the return was sent and the pool has processed it.
finish(Pid, Watch) ->
    Pid ! finish,
    ?assertEqual(normal, await_down(Pid, Watch)).

%% The consumer's request through its leased worker.
command(Worker, Command, Timeout) ->
    gen_server:call(Worker, {command, Command}, Timeout).

%% One base worker and no overflow: every borrower gets the same slot. Run
%% returns the peer sockets that must see no further command.
with_peer_pool(Run) ->
    Path = socket_path(),
    {ok, Listener} = gen_tcp:listen(0, [local, binary, {packet, 2},
                                        {active, false},
                                        {ifaddr, {local, Path}}]),
    try
        {ok, Pool} = poolboy:start([{worker_module, ?MODULE}, {size, 1},
                                    {max_overflow, 0}],
                                   [{peer_path, Path}, {observer, self()}]),
        try
            Peers = Run(Pool, Listener, accept(Listener)),
            stop_pool(Pool),
            %% The workers are gone, so any resent command precedes the close.
            lists:foreach(fun(Peer) ->
                ?assertEqual({error, closed}, gen_tcp:recv(Peer, 0, 1000))
            end, Peers)
        after
            case is_process_alive(Pool) of
                true -> stop_pool(Pool);
                false -> ok
            end
        end
    after
        close_peers(),
        ok = gen_tcp:close(Listener),
        _ = file:delete(Path)
    end.

%% A unique, short path: TMPDIR is set by the test sandboxes.
socket_path() ->
    Name = "pb-" ++ os:getpid() ++ "-" ++
        integer_to_list(erlang:unique_integer([positive])) ++ ".sock",
    Path = filename:join(os:getenv("TMPDIR", "/tmp"), Name),
    %% sockaddr_un holds 108 bytes on Linux, including the terminator.
    true = byte_size(unicode:characters_to_binary(Path)) < 108,
    Path.

%% Remember each accepted socket so a failed test can still close it.
accept(Listener) ->
    {ok, Peer} = gen_tcp:accept(Listener, 1000),
    self() ! {peer_socket, Peer},
    Peer.

%% Runs after every scenario, including a failed one.
close_peers() ->
    receive
        {peer_socket, Peer} ->
            ok = gen_tcp:close(Peer),
            close_peers()
    after 0 -> ok
    end.

%% The peer side of the protocol: one packet per command and per reply.
recv_command(Peer) ->
    {ok, Command} = gen_tcp:recv(Peer, 0, 1000),
    Command.

answer(Peer, Command) ->
    ok = gen_tcp:send(Peer, <<"reply:", Command/binary>>).

%% The worker has seen the close and is holding its exit.
await_peer_closed(Worker) ->
    receive
        {peer_closed, Worker} -> ok
    after 1000 -> error(missing_peer_close)
    end.

%% The command is in the worker's mailbox even while the worker is busy.
await_command(Worker, Caller, Command) ->
    receive
        {trace, Worker, 'receive',
         {'$gen_call', {Caller, _}, {command, Command}}} -> ok
    after 1000 -> error(missing_command)
    end.

%% Let the worker exit, and continue once the pool has its EXIT queued ahead
%% of any request this process sends next.
retire_and_await(Pool, Worker) ->
    1 = erlang:trace(Pool, true, ['receive']),
    try
        Worker ! retire,
        receive
            {trace, Pool, 'receive', {'EXIT', Worker, shutdown}} -> ok
        after 1000 -> error(missing_worker_exit)
        end
    after
        erlang:trace(Pool, false, ['receive'])
    end.

%% The idle workers, next to be handed out first.
idle_workers(Pool) ->
    gen_server:call(Pool, get_avail_workers, 1000).

%% Same probe as get_monitors/1 in poolboy_tests, which does not export it.
process_monitors(Pool) ->
    _ = sys:get_status(Pool),
    {monitors, Monitors} = erlang:process_info(Pool, monitors),
    Monitors.

%% Full capacity, one idle worker and no lease or monitor left behind.
assert_idle(Pool, Worker) ->
    ?assertEqual({ready, 1, 0, 0}, poolboy:status(Pool)),
    ?assertEqual([Worker], idle_workers(Pool)),
    ?assertEqual([], gen_server:call(Pool, get_all_monitors, 1000)),
    ?assertEqual([], process_monitors(Pool)).

%% The dead worker left the pool and exactly one new idle child took its slot.
assert_replaced(Pool, Dead) ->
    [New] = idle_workers(Pool),
    ?assertNotEqual(Dead, New),
    ?assertMatch([{_, New, worker, _}],
                 gen_server:call(Pool, get_all_workers, 1000)),
    assert_idle(Pool, New),
    New.

%% Stop and wait, like pool_call/2 and await_down/2 in poolboy_tests.
stop_pool(Pool) ->
    Watch = monitor(process, Pool),
    ok = poolboy:stop(Pool),
    normal = await_down(Pool, Watch),
    ok.

await_down(Pid, Ref) ->
    receive
        {'DOWN', Ref, process, Pid, Reason} -> Reason
    after 1500 -> error({missing_down, Pid})
    end.

%% Synthetic pool worker: one command at a time over its own socket, and a
%% process exit once the peer has closed it.
start_link(Args) ->
    gen_server:start_link(?MODULE, Args, []).

init(Args) ->
    Path = proplists:get_value(peer_path, Args),
    {ok, Socket} = gen_tcp:connect({local, Path}, 0,
                                   [local, binary, {packet, 2},
                                    {active, true}], 1000),
    {ok, {Socket, proplists:get_value(observer, Args)}}.

handle_call({command, Command}, From, {Socket, _} = State) ->
    ok = gen_tcp:send(Socket, Command),
    receive
        {tcp, Socket, Reply} -> {reply, {ok, Reply}, State};
        {tcp_closed, Socket} ->
            gen_server:reply(From, {error, closed}),
            retire(State)
    after 2000 -> {stop, missing_peer_reply, State}
    end;
handle_call(ping, _From, State) ->
    {reply, ok, State}.

handle_cast(_Message, State) ->
    {noreply, State}.

handle_info({tcp_closed, Socket}, {Socket, _} = State) ->
    retire(State);
handle_info(_Message, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% Hold the exit until the test allows it, so it can order a return or a
%% checkout before the pool is able to learn of the death.
retire({_, Observer} = State) ->
    Observer ! {peer_closed, self()},
    receive
        retire -> ok
    after 2000 -> ok
    end,
    {stop, shutdown, State}.
