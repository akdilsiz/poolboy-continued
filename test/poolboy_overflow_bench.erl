%% Opt-in cost of a load just above the base size, never part of EUnit.
%% Every worker opens a real TCP connection to an echo server on loopback.
%% The runner starts one fresh VM per round, delay and arm.
-module(poolboy_overflow_bench).
-behaviour(gen_server).
-behaviour(poolboy_worker).

-export([run/3]).
-export([start_link/1, init/1, handle_call/3, handle_cast/2]).

-define(LOOPBACK, {127, 0, 0, 1}).
-define(CALLERS, 17).
-define(WARMUP_MS, 500).
-define(WINDOW_MS, 3000).
-define(TIMEOUT_MS, 5000).

%% Values of the shared phase flag.
-define(WARMUP, 0).
-define(MEASURE, 1).
-define(STOP, 2).

%% Every arm may lend 17 workers, one per caller, so nobody has to queue.
arm("immediate") -> {15, 2, 0};
arm("kept") -> {15, 2, 1000};
arm("fixed") -> {17, 0, 0}.

%% Any timeout, failed connection or residual lease crashes the VM before the
%% result line, so a failed window is never reported.
run(Round, DelayMs, Arm) ->
    {Size, Overflow, Ttl} = arm(Arm),
    Opened = counters:new(1, []),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, ?LOOPBACK},
                                       {nodelay, true}, {backlog, 1024}]),
    {ok, Port} = inet:port(Listener),
    _ = spawn_link(fun() -> accept(Listener, DelayMs) end),
    {ok, Pool} = poolboy:start([{worker_module, ?MODULE}, {size, Size},
                                {max_overflow, Overflow}, {overflow_ttl, Ttl}],
                               [{port, Port}, {opened, Opened}]),

    {Elapsed, NewConnections, Samples} = drive(Pool, Opened),
    {_, _, _, 0} = poolboy:status(Pool),
    %% A connection opened by a fixed pool would mean that one was lost.
    true = Arm =/= "fixed" orelse counters:get(Opened, 1) =:= Size,
    ok = gen_server:stop(Pool, normal, ?TIMEOUT_MS),

    Sorted = lists:sort(Samples),
    Operations = length(Sorted),
    io:format("OVERFLOW_RESULT round=~B delay_ms=~B arm=~s size=~B overflow=~B "
              "ttl_ms=~B callers=~B window_ns=~B operations=~B ops_sec=~B "
              "connections=~B p50_ns=~B p99_ns=~B schedulers=~B~n",
              [Round, DelayMs, Arm, Size, Overflow, Ttl, ?CALLERS, Elapsed,
               Operations, Operations * 1000000000 div Elapsed, NewConnections,
               percentile(50, Sorted), percentile(99, Sorted),
               erlang:system_info(schedulers_online)]).

%% An operation counts when it starts inside the window.
drive(Pool, Opened) ->
    Phase = atomics:new(1, []),
    Parent = self(),
    Pids = [spawn_link(fun() ->
        Samples = caller(Pool, Phase, []),
        %% Fence this caller's asynchronous returns before the final checks.
        _ = poolboy:status(Pool),
        Parent ! {self(), Samples}
    end) || _ <- lists:seq(1, ?CALLERS)],

    timer:sleep(?WARMUP_MS),
    Before = counters:get(Opened, 1),
    Start = erlang:monotonic_time(nanosecond),
    ok = atomics:put(Phase, 1, ?MEASURE),
    timer:sleep(?WINDOW_MS),
    ok = atomics:put(Phase, 1, ?STOP),
    Elapsed = erlang:monotonic_time(nanosecond) - Start,
    NewConnections = counters:get(Opened, 1) - Before,
    Samples = [receive {Pid, Values} -> Values
               after 2 * ?TIMEOUT_MS -> error(caller_timeout) end || Pid <- Pids],
    {Elapsed, NewConnections, lists:append(Samples)}.

caller(Pool, Phase, Samples) ->
    case atomics:get(Phase, 1) of
        ?WARMUP ->
            _ = timed_request(Pool),
            caller(Pool, Phase, Samples);
        ?MEASURE ->
            caller(Pool, Phase, [timed_request(Pool) | Samples]);
        ?STOP ->
            Samples
    end.

timed_request(Pool) ->
    Start = erlang:monotonic_time(nanosecond),
    Worker = poolboy:checkout(Pool, true, ?TIMEOUT_MS),
    ok = gen_server:call(Worker, request, ?TIMEOUT_MS),
    ok = poolboy:checkin(Pool, Worker),
    erlang:monotonic_time(nanosecond) - Start.

%% Nearest rank on an already sorted list.
percentile(P, Sorted) ->
    lists:nth((P * length(Sorted) + 99) div 100, Sorted).

accept(Listener, DelayMs) ->
    {ok, Socket} = gen_tcp:accept(Listener),
    Pid = spawn(fun() ->
        receive go -> echo(Socket, DelayMs) end
    end),
    ok = gen_tcp:controlling_process(Socket, Pid),
    Pid ! go,
    accept(Listener, DelayMs).

%% The delay stands for the work of a real server. A retired worker closes the
%% connection, which ends this process.
echo(Socket, DelayMs) ->
    case gen_tcp:recv(Socket, 4) of
        {ok, Data} ->
            _ = DelayMs > 0 andalso timer:sleep(DelayMs),
            _ = gen_tcp:send(Socket, Data),
            echo(Socket, DelayMs);
        {error, _} ->
            gen_tcp:close(Socket)
    end.

start_link(Args) ->
    gen_server:start_link(?MODULE, Args, []).

%% Closing without lingering leaves no TIME_WAIT entry. Otherwise the arm that
%% reconnects on every call could run out of local ports during the window.
init(Args) ->
    {ok, Socket} = gen_tcp:connect(?LOOPBACK, proplists:get_value(port, Args),
                                   [binary, {active, false}, {nodelay, true},
                                    {linger, {true, 0}}], ?TIMEOUT_MS),
    ok = counters:add(proplists:get_value(opened, Args), 1, 1),
    {ok, Socket}.

handle_call(request, _From, Socket) ->
    ok = gen_tcp:send(Socket, <<"ping">>),
    {ok, <<"ping">>} = gen_tcp:recv(Socket, 4, ?TIMEOUT_MS),
    {reply, ok, Socket}.

handle_cast(_Message, Socket) ->
    {noreply, Socket}.
