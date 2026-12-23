%% Poolboy Continued - Worker checkout, waiting callers and lease tracking.

-module(poolboy).
-behaviour(gen_server).

-export([checkout/1, checkout/2, checkout/3, checkout_lease/3, checkin/2,
         checkin/3, transaction/2, transaction/3,
         child_spec/2, child_spec/3, child_spec/4, start/1,
         start/2, start_link/1, start_link/2, stop/1, status/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).
-export_type([pool/0]).

-define(TIMEOUT, 5000).
-define(FIRST_RETRY, 100).
-define(REPAIR_DELAYS, [?FIRST_RETRY, 500, 2000]).
-define(PROBE_COOLDOWN, 5000).

-ifdef(pre17).
-type pid_queue() :: queue().
-else.
-type pid_queue() :: queue:queue().
-endif.

-ifdef(OTP_RELEASE). %% this implies 21 or higher
-define(EXCEPTION(Class, Reason, Stacktrace), Class:Reason:Stacktrace).
-define(GET_STACK(Stacktrace), Stacktrace).
-else.
-define(EXCEPTION(Class, Reason, _), Class:Reason).
-define(GET_STACK(_), erlang:get_stacktrace()).
-endif.

-type pool() ::
    Name :: (atom() | pid()) |
    {Name :: atom(), node()} |
    {local, Name :: atom()} |
    {global, GlobalName :: any()} |
    {via, Module :: atom(), ViaName :: any()}.

% Copied from gen:start_ret/0
-type start_ret() :: {'ok', pid()} | 'ignore' | {'error', term()}.

-record(state, {
    supervisor :: undefined | pid(),
    workers :: undefined | pid_queue(),
    waiting :: pid_queue(),
    monitors :: ets:tid(),
    size = 5 :: non_neg_integer(),
    overflow = 0 :: non_neg_integer(),
    max_overflow = 10 :: non_neg_integer(),
    strategy = lifo :: lifo | fifo,
    repair = none :: none | {retry, reference(), [pos_integer()]} | {paused, integer()}
}).

-spec checkout(Pool :: pool()) -> pid().
checkout(Pool) ->
    checkout(Pool, true).

-spec checkout(Pool :: pool(), Block :: boolean()) -> pid() | full.
checkout(Pool, Block) ->
    checkout(Pool, Block, ?TIMEOUT).

%% @doc Borrow a worker or return full when waiting is disabled and capacity
%% is exhausted. A rejected overflow start or a blocking request to a fixed
%% pool with no workers and no retries left exits with worker_start_failed.
-spec checkout(Pool :: pool(), Block :: boolean(), Timeout :: timeout())
    -> pid() | full.
checkout(Pool, Block, Timeout) ->
    checkout_request(Pool, {checkout, make_ref(), Block}, Timeout).

%% @doc Borrow a worker with a fresh return reference. The original caller
%% remains monitored. Full, timeout and worker rejection follow checkout/3.
%% Use a distinct request so an older manager cannot grant an unprotected PID.
-spec checkout_lease(pool(), boolean(), timeout()) -> {pid(), reference()} | full.
checkout_lease(Pool, Block, Timeout) ->
    Ref = make_ref(),
    case checkout_request(Pool, {checkout_lease, {lease, Ref}, Block}, Timeout) of
        Worker when is_pid(Worker) -> {Worker, Ref};
        full -> full;
        {error, invalid_message} -> exit(unsupported_lease_checkout)
    end.

%% The cancellation key must be identical to the key stored for this request.
checkout_request(Pool, {_, CRef, _} = Request, Timeout) ->
    try gen_server:call(Pool, Request, Timeout) of
        worker_start_failed -> exit(worker_start_failed);
        Reply -> Reply
    catch
        ?EXCEPTION(Class, Reason, Stacktrace) ->
            gen_server:cast(Pool, {cancel_waiting, CRef}),
            erlang:raise(Class, Reason, ?GET_STACK(Stacktrace))
    end.

%% @doc Return a legacy checkout once. PID-only returns cannot release leases
%% obtained with checkout_lease/3.
-spec checkin(Pool :: pool(), Worker :: pid()) -> ok.
checkin(Pool, Worker) when is_pid(Worker) ->
    gen_server:cast(Pool, {checkin, Worker}).

%% @doc Return a matching lease asynchronously, including from a delegate.
%% ok means sent, not accepted. Stale or mismatched pairs have no effect.
-spec checkin(pool(), pid(), reference()) -> ok.
checkin(Pool, Worker, Ref) when is_pid(Worker), is_reference(Ref) ->
    gen_server:cast(Pool, {checkin, Worker, Ref}).

-spec transaction(Pool :: pool(), Fun :: fun((Worker :: pid()) -> any()))
    -> any().
transaction(Pool, Fun) ->
    transaction(Pool, Fun, ?TIMEOUT).

-spec transaction(Pool :: pool(), Fun :: fun((Worker :: pid()) -> any()),
    Timeout :: timeout()) -> any().
transaction(Pool, Fun, Timeout) ->
    Worker = poolboy:checkout(Pool, true, Timeout),
    try
        Fun(Worker)
    after
        ok = poolboy:checkin(Pool, Worker)
    end.

-spec child_spec(PoolId :: term(), PoolArgs :: proplists:proplist())
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs) ->
    child_spec(PoolId, PoolArgs, []).

-spec child_spec(PoolId :: term(),
                 PoolArgs :: proplists:proplist(),
                 WorkerArgs :: proplists:proplist())
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs, WorkerArgs) ->
    child_spec(PoolId, PoolArgs, WorkerArgs, tuple).

-spec child_spec(PoolId :: term(),
                 PoolArgs :: proplists:proplist(),
                 WorkerArgs :: proplists:proplist(),
                 ChildSpecFormat :: 'tuple' | 'map')
    -> supervisor:child_spec().
child_spec(PoolId, PoolArgs, WorkerArgs, tuple) ->
    {PoolId, {poolboy, start_link, [PoolArgs, WorkerArgs]},
     permanent, 5000, worker, [poolboy]};
child_spec(PoolId, PoolArgs, WorkerArgs, map) ->
    #{id => PoolId,
      start => {poolboy, start_link, [PoolArgs, WorkerArgs]},
      restart => permanent,
      shutdown => 5000,
      type => worker,
      modules => [poolboy]}.

-spec start(PoolArgs :: proplists:proplist())
    -> start_ret().
start(PoolArgs) ->
    start(PoolArgs, PoolArgs).

-spec start(PoolArgs :: proplists:proplist(),
            WorkerArgs:: proplists:proplist())
    -> start_ret().
start(PoolArgs, WorkerArgs) ->
    start_pool(start, PoolArgs, WorkerArgs).

-spec start_link(PoolArgs :: proplists:proplist())
    -> start_ret().
start_link(PoolArgs)  ->
    %% for backwards compatability, pass the pool args as the worker args as well
    start_link(PoolArgs, PoolArgs).

-spec start_link(PoolArgs :: proplists:proplist(),
                 WorkerArgs:: proplists:proplist())
    -> start_ret().
start_link(PoolArgs, WorkerArgs)  ->
    start_pool(start_link, PoolArgs, WorkerArgs).

-spec stop(Pool :: pool()) -> ok.
stop(Pool) ->
    gen_server:call(Pool, stop).

-spec status(Pool :: pool()) -> {atom(), integer(), integer(), integer()}.
status(Pool) ->
    gen_server:call(Pool, status).

init({PoolArgs, WorkerArgs}) ->
    process_flag(trap_exit, true),
    Waiting = queue:new(),
    Monitors = ets:new(monitors, [private]),
    init(PoolArgs, WorkerArgs, #state{waiting = Waiting, monitors = Monitors}).

init([{worker_module, Mod} | Rest], WorkerArgs, State) when is_atom(Mod) ->
    {ok, Sup} = poolboy_sup:start_link(Mod, WorkerArgs),
    init(Rest, WorkerArgs, State#state{supervisor = Sup});
init([{size, Size} | Rest], WorkerArgs, State) when is_integer(Size) ->
    init(Rest, WorkerArgs, State#state{size = Size});
init([{max_overflow, MaxOverflow} | Rest], WorkerArgs, State) when is_integer(MaxOverflow) ->
    init(Rest, WorkerArgs, State#state{max_overflow = MaxOverflow});
init([{strategy, lifo} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{strategy = lifo});
init([{strategy, fifo} | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State#state{strategy = fifo});
init([_ | Rest], WorkerArgs, State) ->
    init(Rest, WorkerArgs, State);
init([], _WorkerArgs, #state{size = Size, supervisor = Sup} = State) ->
    Workers = prepopulate(Size, Sup),
    {ok, State#state{workers = Workers}}.

handle_cast({checkin, Pid}, State) ->
    {noreply, return_worker(Pid, legacy, State)};
handle_cast({checkin, Pid, Ref}, State) when is_reference(Ref) ->
    {noreply, return_worker(Pid, {lease, Ref}, State)};

%% Request keys and monitor refs go into ETS match patterns, where a raw '_'
%% would match other callers' rows. Only the shapes the pool issues may pass.
handle_cast({cancel_waiting, CRef}, State)
  when is_reference(CRef);
       tuple_size(CRef) =:= 2, element(1, CRef) =:= lease,
       is_reference(element(2, CRef)) ->
    case ets:match(State#state.monitors, {'$1', CRef, '$2'}) of
        [[Pid, MRef]] ->
            demonitor(MRef, [flush]),
            true = ets:delete(State#state.monitors, Pid),
            NewState = handle_checkin(Pid, State),
            {noreply, NewState};
        [] ->
            Cancel = fun({_, Ref, MRef}) when Ref =:= CRef ->
                             demonitor(MRef, [flush]),
                             false;
                        (_) ->
                             true
                     end,
            Waiting = queue:filter(Cancel, State#state.waiting),
            {noreply, State#state{waiting = Waiting}}
    end;

handle_cast(_Msg, State) ->
    {noreply, State}.

%% Reuse the existing queues and ETS row. The tag follows every handoff.
handle_call({checkout_lease, {lease, Ref} = Key, Block}, From, State)
  when is_reference(Ref) ->
    handle_call({checkout, Key, Block}, From, State);
handle_call({checkout, CRef, Block}, {FromPid, _} = From, State0) ->
    %% A probe must serve older waiters before this request can take a PID.
    State = case State0#state.repair of
        {paused, Until} -> probe_if_due(Until, State0);
        _ -> State0
    end,
    #state{supervisor = Sup,
           workers = Workers,
           monitors = Monitors,
           overflow = Overflow,
           max_overflow = MaxOverflow,
           strategy = Strategy} = State,
    case get_worker_with_strategy(Workers, Strategy) of
        {{value, Pid},  Left} ->
            MRef = erlang:monitor(process, FromPid),
            true = ets:insert(Monitors, {Pid, CRef, MRef}),
            {reply, Pid, State#state{workers = Left}};
        {empty, _Left} when MaxOverflow > 0, Overflow < MaxOverflow ->
            case start_worker(Sup) of
                {ok, Pid} ->
                    MRef = erlang:monitor(process, FromPid),
                    true = ets:insert(Monitors, {Pid, CRef, MRef}),
                    {reply, Pid, State#state{overflow = Overflow + 1}};
                {error, _Reason} ->
                    {reply, worker_start_failed, State}
            end;
        {empty, _Left} when Block =:= false ->
            {reply, full, State};
        {empty, _Left} ->
            %% During backoff a timer can serve the queue. Once paused, only
            %% an outstanding lease can return a worker without new demand.
            Stranded = case State#state.repair of
                {paused, _} -> ets:info(Monitors, size) =:= 0;
                _ -> false
            end,
            case Stranded of
                true -> {reply, worker_start_failed, State};
                false ->
                    MRef = erlang:monitor(process, FromPid),
                    Waiting = queue:in({From, CRef, MRef}, State#state.waiting),
                    {noreply, State#state{waiting = Waiting}}
            end
    end;

handle_call(status, _From, State) ->
    #state{workers = Workers,
           monitors = Monitors,
           overflow = Overflow} = State,
    StateName = state_name(State),
    {reply, {StateName, queue:len(Workers), Overflow, ets:info(Monitors, size)}, State};
%% Undocumented, but 1.5.2 callers got a list with the next worker first, so
%% the internal queue must not leak into the reply.
handle_call(get_avail_workers, _From, State) ->
    #state{workers = Workers, strategy = Strategy} = State,
    Idle = case Strategy of
        fifo -> queue:to_list(Workers);
        lifo -> lists:reverse(queue:to_list(Workers))
    end,
    {reply, Idle, State};
handle_call(get_all_workers, _From, State) ->
    Sup = State#state.supervisor,
    WorkerList = supervisor:which_children(Sup),
    {reply, WorkerList, State};
handle_call(get_all_monitors, _From, State) ->
    Monitors = ets:select(State#state.monitors,
                          [{{'$1', '_', '$2'}, [], [{{'$1', '$2'}}]}]),
    {reply, Monitors, State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(_Msg, _From, State) ->
    Reply = {error, invalid_message},
    {reply, Reply, State}.

handle_info({timeout, Ref, repair}, #state{repair = {retry, Ref, Delays}} = State) ->
    {noreply, repair_worker(State, Delays)};
handle_info({'DOWN', MRef, _, _, _}, State) when is_reference(MRef) ->
    case ets:match(State#state.monitors, {'$1', '_', MRef}) of
        [[Pid]] ->
            true = ets:delete(State#state.monitors, Pid),
            NewState = handle_checkin(Pid, State),
            {noreply, NewState};
        [] ->
            Waiting = queue:filter(fun ({_, _, R}) -> R =/= MRef end, State#state.waiting),
            {noreply, State#state{waiting = Waiting}}
    end;
handle_info({'EXIT', Pid, _Reason}, State) ->
    Monitors = State#state.monitors,
    case ets:lookup(Monitors, Pid) of
        [{Pid, _, MRef}] ->
            true = erlang:demonitor(MRef),
            true = ets:delete(Monitors, Pid),
            NewState = handle_worker_exit(Pid, State),
            {noreply, NewState};
        [] ->
            case queue:member(Pid, State#state.workers) of
                true ->
                    W = filter_worker_by_pid(Pid, State#state.workers),
                    case State#state.max_overflow of
                        0 -> {noreply, fixed_worker_exit(State#state{workers = W})};
                        _ ->
                            NewWorker = new_worker(State#state.supervisor),
                            {noreply, State#state{workers = queue:in(NewWorker, W)}}
                    end;
                false ->
                    {noreply, State}
            end
    end;

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    case State#state.repair of
        {retry, Ref, _} -> erlang:cancel_timer(Ref);
        _ -> ok
    end,
    Workers = queue:to_list(State#state.workers),
    ok = lists:foreach(fun (W) -> unlink(W) end, Workers),
    true = exit(State#state.supervisor, shutdown),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

start_pool(StartFun, PoolArgs, WorkerArgs) ->
    case proplists:get_value(name, PoolArgs) of
        undefined ->
            gen_server:StartFun(?MODULE, {PoolArgs, WorkerArgs}, []);
        Name ->
            gen_server:StartFun(Name, ?MODULE, {PoolArgs, WorkerArgs}, [])
    end.

%% Initial population and elastic pool replacement still require success.
-spec new_worker(pid()) -> pid().
new_worker(Sup) ->
    {ok, Pid} = start_worker(Sup),
    Pid.

%% Link only a new child. Let the caller decide whether capacity is optional.
-spec start_worker(pid()) -> {ok, pid()} | {error, term()}.
start_worker(Sup) ->
    case supervisor:start_child(Sup, []) of
        {ok, Pid} = Started ->
            true = link(Pid),
            Started;
        {error, _} = Error ->
            Error
    end.

get_worker_with_strategy(Workers, fifo) ->
    queue:out(Workers);
get_worker_with_strategy(Workers, lifo) ->
    queue:out_r(Workers).

dismiss_worker(Sup, Pid) ->
    true = unlink(Pid),
    supervisor:terminate_child(Sup, Pid).

filter_worker_by_pid(Pid, Workers) ->
    queue:filter(fun (WPid) -> WPid =/= Pid end, Workers).

prepopulate(N, _Sup) when N < 1 ->
    queue:new();
prepopulate(N, Sup) ->
    prepopulate(N, Sup, queue:new()).

prepopulate(0, _Sup, Workers) ->
    Workers;
prepopulate(N, Sup, Workers) ->
    prepopulate(N-1, Sup, queue:in(new_worker(Sup), Workers)).

%% Only untagged legacy checkouts accept a PID-only return. Never remove a
%% monitor or advance the waiting queue on a stale or mismatched return.
return_worker(Pid, Key, State = #state{monitors = Monitors}) ->
    case ets:lookup(Monitors, Pid) of
        [{Pid, CRef, MRef}] when Key =:= legacy, is_reference(CRef);
                                Key =:= CRef, Key =/= legacy ->
            true = erlang:demonitor(MRef),
            true = ets:delete(Monitors, Pid),
            handle_checkin(Pid, State);
        _ ->
            State
    end.

handle_checkin(Pid, State) ->
    #state{supervisor = Sup,
           waiting = Waiting,
           monitors = Monitors,
           overflow = Overflow} = State,
    case queue:out(Waiting) of
        {{value, {From, CRef, MRef}}, Left} ->
            true = ets:insert(Monitors, {Pid, CRef, MRef}),
            gen_server:reply(From, Pid),
            State#state{waiting = Left};
        {empty, Empty} when Overflow > 0 ->
            ok = dismiss_worker(Sup, Pid),
            State#state{waiting = Empty, overflow = Overflow - 1};
        {empty, Empty} ->
            Workers = queue:in(Pid, State#state.workers),
            State#state{workers = Workers, waiting = Empty, overflow = 0}
    end.

%% Losing another worker must not reset a fixed pool's retry budget.
-spec fixed_worker_exit(#state{}) -> #state{}.
fixed_worker_exit(State) ->
    case State#state.repair of
        none -> repair_worker(State, ?REPAIR_DELAYS);
        {retry, _, _} -> State;
        {paused, _} -> fail_stranded_waiters(State)
    end.

%% A leased exit has already released its monitor and ETS entry.
handle_worker_exit(_, #state{max_overflow = 0} = State) ->
    fixed_worker_exit(State);
handle_worker_exit(Pid, State) ->
    #state{supervisor = Sup,
           monitors = Monitors,
           overflow = Overflow} = State,
    case queue:out(State#state.waiting) of
        {{value, {From, CRef, MRef}}, LeftWaiting} ->
            NewWorker = new_worker(State#state.supervisor),
            true = ets:insert(Monitors, {NewWorker, CRef, MRef}),
            gen_server:reply(From, NewWorker),
            State#state{waiting = LeftWaiting};
        {empty, Empty} when Overflow > 0 ->
            State#state{overflow = Overflow - 1, waiting = Empty};
        {empty, Empty} ->
            W = filter_worker_by_pid(Pid, State#state.workers),
            Workers = queue:in(new_worker(Sup), W),
            State#state{workers = Workers, waiting = Empty}
    end.

%% A timer represents a missing slot, never an idle worker or a lease.
-spec repair_worker(#state{}, [pos_integer()] | probe) -> #state{}.
repair_worker(State, Budget) ->
    Missing = State#state.size - worker_count(State),
    case Missing > 0 andalso start_worker(State#state.supervisor) of
        false -> State#state{repair = none};
        {ok, Pid} ->
            %% Fixed pools have no overflow to retire. Reuse FIFO handoff.
            Next = handle_checkin(Pid, State),
            case Missing of
                1 -> Next#state{repair = none};
                _ when Budget =:= probe -> pause_repair(Next);
                _ -> schedule_repair(Next, ?FIRST_RETRY, Budget)
            end;
        {error, _} ->
            case Budget of
                [Delay | Rest] -> schedule_repair(State, Delay, Rest);
                _ -> pause_repair(State)
            end
    end.

%% Count actual capacity only on the recovery path, not on normal checkout.
-spec worker_count(#state{}) -> non_neg_integer().
worker_count(State) ->
    queue:len(State#state.workers) + ets:info(State#state.monitors, size).

%% A new reference makes late notifications from previous attempts harmless.
-spec schedule_repair(#state{}, pos_integer(), [pos_integer()]) -> #state{}.
schedule_repair(State, Delay, Rest) ->
    Ref = erlang:start_timer(Delay, self(), repair),
    State#state{repair = {retry, Ref, Rest}}.

%% After exhaustion there is no timer. A later checkout can probe once.
-spec pause_repair(#state{}) -> #state{}.
pause_repair(State) ->
    Until = erlang:monotonic_time(millisecond) + ?PROBE_COOLDOWN,
    fail_stranded_waiters(State#state{repair = {paused, Until}}).

%% With no worker left even an infinite checkout must get a terminal reply.
-spec fail_stranded_waiters(#state{}) -> #state{}.
fail_stranded_waiters(State) ->
    case worker_count(State) of
        0 ->
            lists:foreach(fun({From, _, MRef}) ->
                demonitor(MRef, [flush]),
                gen_server:reply(From, worker_start_failed)
            end, queue:to_list(State#state.waiting)),
            State#state{waiting = queue:new()};
        _ -> State
    end.

%% Serialize demand probes and keep idle checkouts independent of backoff.
-spec probe_if_due(integer(), #state{}) -> #state{}.
probe_if_due(Until, State) ->
    case queue:is_empty(State#state.workers) andalso
         erlang:monotonic_time(millisecond) >= Until of
        true -> repair_worker(State, probe);
        false -> State
    end.

state_name(State = #state{overflow = Overflow}) when Overflow < 1 ->
    #state{max_overflow = MaxOverflow, workers = Workers} = State,
    case queue:len(Workers) == 0 of
        true when MaxOverflow < 1 -> full;
        true -> overflow;
        false -> ready
    end;
state_name(#state{overflow = MaxOverflow, max_overflow = MaxOverflow}) ->
    full;
state_name(_State) ->
    overflow.
