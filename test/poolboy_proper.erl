%% Random operation sequences against a model of the pool. Needs PropEr, so only
%% make qc compiles the properties; a normal EUnit run sees an empty module.
-module(poolboy_proper).

-ifdef(PROPER).
-behaviour(proper_statem).

-include_lib("proper/include/proper.hrl").
-include_lib("eunit/include/eunit.hrl").

-export([initial_state/0, command/1, precondition/2, postcondition/3, next_state/3]).
-export([start_pool/1, checkout/2, checkout_wait/2, checkout_timeout/2, return/2, return_wrong/2,
         return_again/2, kill_lent/2, kill_idle/1, dead_owner/2, hand_over/2,
         expire_ttl/1, refuse_starts/2, expire_repair/1, expire_pause/1]).
-export([start_link/1]).

%% Long enough that the pool's own timer never fires during a sequence. The
%% model sends the message itself, so a period ends at a known point.
-define(LONG_TTL, 600000).
-define(SETTLE_MS, 5000).
-define(UNLIMITED, (1 bsl 30)).

-type lease() :: {legacy, pid()} | {lease, pid(), reference()}.

-record(model, {
    mode :: exact | faulty,
    pool :: undefined | term(),
    size = 0 :: non_neg_integer(),
    max = 0 :: non_neg_integer(),
    ttl = 0 :: non_neg_integer(),
    idle = 0 :: non_neg_integer(),
    overflow = 0 :: non_neg_integer(),
    %% Fewest idle workers in this period, or none while no period runs.
    unused = none :: none | non_neg_integer(),
    lent = [] :: [term()],
    returned = [] :: [term()]
}).

%% The exact mode predicts every count. In the faulty mode worker starts may
%% be refused at any time and only the rules that always hold are checked.
proper_test_() ->
    {setup, fun mute_reports/0, fun restore_reports/1,
     [{atom_to_list(Name), {timeout, 600, fun() ->
         ?assert(proper:quickcheck(Property, [{numtests, Count}, {to_file, user}]))
      end}} || {Name, Property, Count} <- [{exact, prop_sequence(exact), 5000},
                                           {faulty, prop_sequence(faulty), 5000},
                                           {concurrent, prop_concurrent(), 1000}]]}.

%% Every killed worker writes a supervisor report, thousands in one run.
mute_reports() ->
    #{level := Level} = logger:get_primary_config(),
    ok = logger:set_primary_config(level, none),
    Level.

restore_reports(Level) ->
    ok = logger:set_primary_config(level, Level).

prop_sequence(Mode) ->
    ?FORALL(Commands, commands(?MODULE, #model{mode = Mode}),
        begin
            Switch = new_switch(),
            {History, Model, Result} = run_commands(?MODULE, Commands),
            Settled = case Result of
                ok -> settle(Model);
                _ -> not_checked
            end,
            ok = drop_switch(Switch),
            ?WHENFAIL(io:format("History: ~p~nModel: ~p~nResult: ~p~nSettled: ~p~n",
                                [History, Model, Result, Settled]),
                      aggregate(command_names(Commands),
                                Result =:= ok andalso Settled =:= ok))
        end).

%% Several callers at once. No worker may have two owners, and afterwards the
%% pool must hold its base workers and nothing else.
prop_concurrent() ->
    ?FORALL({{Size, Max, Ttl, Strategy}, Plans},
            {{range(1, 4), range(0, 3), oneof([0, ?LONG_TTL]), oneof([lifo, fifo])},
             non_empty(list(list(oneof([legacy, lease, transaction, kill, exit]))))},
        begin
            Switch = new_switch(),
            Pool = start_pool([{size, Size}, {max_overflow, Max},
                               {overflow_ttl, Ttl}, {strategy, Strategy}]),
            Owners = ets:new(owners, [public, set]),
            Callers = [spawn_monitor(fun() -> run_plan(Pool, Owners, Plan) end)
                       || Plan <- Plans],
            Reasons = [receive {'DOWN', Ref, process, Pid, Reason} -> Reason end
                       || {Pid, Ref} <- Callers],
            Quiet = wait_until(fun() -> poolboy:health(Pool) =:= healthy()
                                   andalso element(4, poolboy:status(Pool)) =:= 0 end),
            ok = expire_all(Pool),
            Status = poolboy:status(Pool),
            Children = length(children(Pool)),
            ok = poolboy:stop(Pool),
            true = ets:delete(Owners),
            ok = drop_switch(Switch),
            ?WHENFAIL(io:format("Exits: ~p~nQuiet: ~p~nStatus: ~p~nWorkers: ~p~n",
                                [Reasons, Quiet, Status, Children]),
                      lists:all(fun(R) -> R =:= normal end, Reasons)
                      andalso Quiet
                      andalso Status =:= {ready, Size, 0, 0}
                      andalso Children =:= Size)
        end).

run_plan(_Pool, _Owners, []) ->
    ok;
run_plan(Pool, Owners, [transaction | Plan]) ->
    ok = poolboy:transaction(Pool, fun(Worker) -> use(Owners, Worker) end, ?SETTLE_MS),
    run_plan(Pool, Owners, Plan);
run_plan(Pool, _Owners, [exit | _]) ->
    %% The pool takes the worker back when its owner is gone.
    _ = poolboy:checkout(Pool, true, ?SETTLE_MS),
    ok;
run_plan(Pool, Owners, [kill | Plan]) ->
    Worker = poolboy:checkout(Pool, true, ?SETTLE_MS),
    ok = use(Owners, Worker),
    %% If this caller ended first, the pool could still lend the dying worker.
    ok = kill(Pool, Worker),
    run_plan(Pool, Owners, Plan);
run_plan(Pool, Owners, [Api | Plan]) ->
    Lease = take(Pool, Api, true, ?SETTLE_MS),
    ok = use(Owners, worker(Lease)),
    ok = give_back(Pool, Lease),
    run_plan(Pool, Owners, Plan).

%% A second owner of the same worker finds the row and crashes its caller.
use(Owners, Worker) ->
    true = ets:insert_new(Owners, {Worker}),
    ok = gen_server:call(Worker, ping, ?SETTLE_MS),
    true = ets:delete(Owners, Worker),
    ok.

%% ----------------------------------------------------------------------------
%% Model

initial_state() ->
    #model{mode = exact}.

command(#model{pool = undefined} = M) ->
    {call, ?MODULE, start_pool, [pool_options(M#model.mode)]};
command(#model{pool = Pool} = M) ->
    Lent = M#model.lent,
    Returned = M#model.returned,
    oneof([{call, ?MODULE, checkout, [Pool, api()]},
           {call, ?MODULE, checkout, [Pool, api()]},
           {call, ?MODULE, dead_owner, [Pool, api()]},
           {call, ?MODULE, kill_idle, [Pool]},
           {call, ?MODULE, expire_ttl, [Pool]}]
          ++ [{call, ?MODULE, Name, [Pool, elements(Lent)]}
              || Lent =/= [], Name <- [return, return, return_wrong, kill_lent]]
          ++ [{call, ?MODULE, return_again, [Pool, elements(Returned)]} || Returned =/= []]
          ++ mode_commands(M)).

%% Waiting is predictable only while the pool is full and starts succeed.
mode_commands(#model{mode = exact, pool = Pool, lent = Lent} = M) ->
    case is_full(M) of
        true ->
            [{call, ?MODULE, checkout_timeout, [Pool, api()]}]
            ++ [{call, ?MODULE, hand_over, [Pool, elements(Lent)]} || Lent =/= []];
        false -> []
    end;
mode_commands(#model{mode = faulty, pool = Pool}) ->
    [{call, ?MODULE, checkout_wait, [Pool, api()]},
     {call, ?MODULE, refuse_starts, [Pool, boolean()]},
     {call, ?MODULE, expire_repair, [Pool]},
     {call, ?MODULE, expire_pause, [Pool]}].

api() ->
    oneof([legacy, lease]).

%% A faulty pool may start short of workers: the refusal begins at a random one.
pool_options(Mode) ->
    ?LET({Size, Max, Ttl, Strategy, Start, Good},
         {range(0, 4), range(0, 3), oneof([0, ?LONG_TTL]), oneof([lifo, fifo]),
          oneof([required, optional]), range(0, 4)},
         [{size, Size}, {max_overflow, Max}, {overflow_ttl, Ttl}, {strategy, Strategy}]
         ++ case Mode of
             exact -> [{initial_start, Start}];
             faulty -> [{initial_start, optional}, {good_starts, Good}]
         end).

%% Shrinking may drop commands, so the conditions are repeated here.
precondition(#model{pool = undefined}, {call, _, Name, _}) ->
    Name =:= start_pool;
precondition(_, {call, _, start_pool, _}) ->
    false;
precondition(M, {call, _, checkout_timeout, _}) ->
    is_full(M);
precondition(M, {call, _, hand_over, [_, Lease]}) ->
    is_full(M) andalso lists:member(Lease, M#model.lent);
precondition(M, {call, _, Name, [_, Lease]})
  when Name =:= return; Name =:= return_wrong; Name =:= kill_lent ->
    lists:member(Lease, M#model.lent);
precondition(M, {call, _, return_again, [_, Lease]}) ->
    lists:member(Lease, M#model.returned);
precondition(_, _) ->
    true.

next_state(M, Pool, {call, _, start_pool, [Options]}) ->
    Size = proplists:get_value(size, Options),
    M#model{pool = Pool, size = Size, idle = Size,
            max = proplists:get_value(max_overflow, Options),
            ttl = proplists:get_value(overflow_ttl, Options)};
next_state(M, Lease, {call, _, Name, _}) when Name =:= checkout; Name =:= checkout_wait ->
    %% A refused checkout is known only when it runs, so the faulty model keeps
    %% every result and the commands skip those without a worker.
    case M#model.mode =:= exact andalso is_full(M) of
        true -> M;
        false -> (lend(M))#model{lent = [Lease | M#model.lent]}
    end;
next_state(M, _, {call, _, return, [_, Lease]}) ->
    Next = take_back(M),
    Next#model{lent = lists:delete(Lease, M#model.lent),
               returned = [Lease | M#model.returned]};
next_state(M, _, {call, _, hand_over, [_, Lease]}) ->
    %% The waiting caller gets this worker and returns it.
    Next = take_back(M),
    Next#model{lent = lists:delete(Lease, M#model.lent),
               returned = [Lease | M#model.returned]};
next_state(M, _, {call, _, dead_owner, _}) ->
    case is_full(M) of
        true -> M;
        false -> take_back(lend(M))
    end;
next_state(M, _, {call, _, kill_lent, [_, Lease]}) ->
    Next = lose_lent(M),
    Next#model{lent = lists:delete(Lease, M#model.lent)};
next_state(#model{idle = 0} = M, _, {call, _, kill_idle, _}) ->
    M;
next_state(M, _, {call, _, kill_idle, _}) ->
    lose_lent(idle_changed(M, -1));
next_state(#model{unused = none} = M, _, {call, _, expire_ttl, _}) ->
    M;
next_state(M, _, {call, _, expire_ttl, _}) ->
    Count = min(M#model.unused, M#model.overflow),
    new_period(M#model{idle = M#model.idle - Count, overflow = M#model.overflow - Count});
next_state(M, _, _) ->
    M.

is_full(M) ->
    M#model.idle =:= 0 andalso M#model.overflow >= M#model.max.

lend(#model{idle = 0} = M) ->
    M#model{overflow = M#model.overflow + 1};
lend(M) ->
    idle_changed(M, -1).

take_back(#model{overflow = 0} = M) ->
    M#model{idle = M#model.idle + 1};
take_back(#model{ttl = 0} = M) ->
    M#model{overflow = M#model.overflow - 1};
take_back(#model{unused = none} = M) ->
    new_period(M#model{idle = M#model.idle + 1});
take_back(M) ->
    idle_changed(M, 1).

%% A lost worker above the base size is not replaced, any other is at once.
lose_lent(#model{overflow = 0} = M) ->
    M#model{idle = M#model.idle + 1};
lose_lent(#model{overflow = 1} = M) ->
    M#model{overflow = 0, unused = none};
lose_lent(M) ->
    M#model{overflow = M#model.overflow - 1}.

idle_changed(#model{unused = none} = M, Change) ->
    M#model{idle = M#model.idle + Change};
idle_changed(M, Change) ->
    Idle = M#model.idle + Change,
    M#model{idle = Idle, unused = min(M#model.unused, Idle)}.

new_period(#model{overflow = 0} = M) ->
    M#model{unused = none};
new_period(M) ->
    M#model{unused = M#model.idle}.

postcondition(M, {call, _, Name, _} = Call, Result) ->
    Next = next_state(M, Result, Call),
    expected(Name, M, Result) andalso consistent(Next, observe(Next#model.pool)).

%% Results of single commands. A faulty pool may refuse any start.
expected(checkout, #model{mode = exact} = M, Result) ->
    case is_full(M) of
        true -> Result =:= full;
        false -> is_lease(Result)
    end;
expected(checkout, _, Result) ->
    is_lease(Result) orelse Result =:= full orelse Result =:= worker_start_failed;
expected(checkout_wait, _, Result) ->
    is_lease(Result) orelse Result =:= timeout orelse Result =:= worker_start_failed;
expected(checkout_timeout, _, Result) ->
    Result =:= timeout;
expected(hand_over, _, Result) ->
    Result =:= same_worker;
expected(_, _, _) ->
    true.

%% Rules for both modes: the pool tracks exactly the workers that are lent,
%% every process is accounted for and the limit holds.
consistent(M, {Status, #{state := Health, missing := Missing}, Lent, Idle, Children}) ->
    {Name, IdleCount, Overflow, LentCount} = Status,
    Held = [worker(Lease) || Lease <- M#model.lent, is_lease(Lease)],
    lists:sort(Held) =:= lists:sort(Lent)
        andalso IdleCount =:= length(Idle)
        andalso LentCount =:= length(Lent)
        andalso Idle -- Lent =:= Idle
        andalso lists:sort(Idle ++ Lent) =:= lists:sort(Children)
        andalso Overflow =< M#model.max
        andalso Missing =:= M#model.size + Overflow - IdleCount - LentCount
        andalso Missing >= 0
        andalso (Health =/= ok orelse Missing =:= 0)
        andalso (M#model.mode =:= faulty orelse
                 {Name, IdleCount, Overflow, Missing} =:=
                     {state_name(M), M#model.idle, M#model.overflow, 0}).

state_name(#model{idle = Idle}) when Idle > 0 -> ready;
state_name(#model{max = 0}) -> full;
state_name(#model{max = Max, overflow = Max}) -> full;
state_name(_) -> overflow.

%% A repair timer may change the pool between two calls. Two equal readings in
%% a row describe one moment.
observe(Pool) ->
    observe(Pool, read(Pool)).

observe(Pool, Previous) ->
    case read(Pool) of
        Previous -> Previous;
        Next -> observe(Pool, Next)
    end.

read(Pool) ->
    {poolboy:status(Pool), poolboy:health(Pool),
     [Pid || {Pid, _} <- gen_server:call(Pool, get_all_monitors)],
     gen_server:call(Pool, get_avail_workers), children(Pool)}.

%% The supervisor may hear of a killed worker later than the pool does.
children(Pool) ->
    [Pid || {_, Pid, _, _} <- gen_server:call(Pool, get_all_workers),
            is_pid(Pid), is_process_alive(Pid)].

%% Whatever happened before, a pool whose workers start again must recover all
%% of them, give back its overflow and stop cleanly.
settle(#model{pool = Pool} = M) when is_pid(Pool) ->
    ok = set_starts(?UNLIMITED),
    lists:foreach(fun(Lease) -> give_back(Pool, Lease) end, M#model.lent),
    Recovered = wait_until(fun() -> recover(M) end),
    ok = expire_all(Pool),
    Expected = {case M#model.size of 0 -> empty_state(M); _ -> ready end, M#model.size, 0, 0},
    Status = poolboy:status(Pool),
    ok = poolboy:stop(Pool),
    case Recovered andalso Status =:= Expected of
        true -> ok;
        false -> {Recovered, Status, Expected}
    end;
settle(_) ->
    ok.

empty_state(#model{max = 0}) -> full;
empty_state(_) -> overflow.

%% A paused pool tries again only for a request that finds no idle worker.
recover(#model{pool = Pool, size = Size, max = Max}) ->
    case poolboy:health(Pool) of
        #{state := ok} -> true;
        #{state := repairing} ->
            _ = expire_repair(Pool),
            false;
        #{state := paused} ->
            _ = expire_pause(Pool),
            Leases = [take(Pool, legacy, false, ?SETTLE_MS) || _ <- lists:seq(0, Size + Max)],
            lists:foreach(fun(Lease) -> give_back(Pool, Lease) end, Leases),
            false
    end.

healthy() ->
    #{state => ok, missing => 0}.

%% ----------------------------------------------------------------------------
%% Commands

start_pool(Options) ->
    ok = set_starts(proplists:get_value(good_starts, Options, ?UNLIMITED)),
    {ok, Pool} = poolboy:start([{worker_module, ?MODULE} | Options], []),
    Pool.

checkout(Pool, Api) ->
    take(Pool, Api, false, ?SETTLE_MS).

%% The short limit also lets a grant and the caller's timeout cross.
checkout_wait(Pool, Api) ->
    take(Pool, Api, true, 5).

checkout_timeout(Pool, Api) ->
    take(Pool, Api, true, 5).

return(Pool, Lease) ->
    give_back(Pool, Lease).

%% Neither a foreign reference nor the wrong API may release a lease. A PID
%% alone releases a legacy checkout, so that one gets only the reference.
return_wrong(Pool, {lease, Worker, _}) ->
    ok = poolboy:checkin(Pool, Worker, make_ref()),
    poolboy:checkin(Pool, Worker);
return_wrong(Pool, {legacy, Worker}) ->
    poolboy:checkin(Pool, Worker, make_ref());
return_wrong(_Pool, _NoWorker) ->
    ok.

%% A late second return of a lease, possibly after the worker was lent again.
%% Legacy returns cannot be told apart, which is why leases exist.
return_again(Pool, {lease, _, _} = Lease) ->
    give_back(Pool, Lease);
return_again(_Pool, _Lease) ->
    ok.

kill_lent(Pool, Lease) ->
    case is_lease(Lease) of
        true -> kill(Pool, worker(Lease));
        false -> ok
    end.

kill_idle(Pool) ->
    case gen_server:call(Pool, get_avail_workers) of
        [] -> ok;
        [Worker | _] -> kill(Pool, Worker)
    end.

%% Borrow in a process that ends without returning.
dead_owner(Pool, Api) ->
    {Owner, Ref} = spawn_monitor(fun() -> exit({took, take(Pool, Api, false, ?SETTLE_MS)}) end),
    receive
        {'DOWN', Ref, process, Owner, {took, Lease}} ->
            true = not is_lease(Lease) orelse
                wait_until(fun() -> not is_lent(Pool, worker(Lease)) end),
            ok
    end.

%% Return a worker while another caller waits for it.
hand_over(Pool, Lease) ->
    Parent = self(),
    {Caller, Ref} = spawn_monitor(fun() ->
        Next = take(Pool, lease, true, ?SETTLE_MS),
        ok = give_back(Pool, Next),
        %% The pool has handled the return before the model reads its state.
        _ = poolboy:status(Pool),
        Parent ! {self(), worker(Next)}
    end),
    true = wait_until(fun() -> waiting(Pool) =:= 1 end),
    ok = give_back(Pool, Lease),
    Worker = receive {Caller, Pid} -> Pid end,
    receive {'DOWN', Ref, process, Caller, normal} -> ok end,
    case worker(Lease) of
        Worker -> same_worker;
        _ -> other_worker
    end.

%% End the current overflow_ttl period now, if one runs.
expire_ttl(Pool) ->
    State = sys:get_state(Pool),
    case element(tuple_size(State) - 1, State) of
        {Ref, _, _} ->
            Pool ! {timeout, Ref, shrink},
            ok;
        none -> ok
    end.

refuse_starts(_Pool, true) -> set_starts(0);
refuse_starts(_Pool, false) -> set_starts(?UNLIMITED).

%% Run the pending repair attempt now, if there is one.
expire_repair(Pool) ->
    case repair_state(Pool) of
        {retry, Ref, _} ->
            Pool ! {timeout, Ref, repair},
            ok;
        _ -> ok
    end.

%% Let the next request probe, instead of waiting for the cooldown.
expire_pause(Pool) ->
    _ = sys:replace_state(Pool, fun(State) ->
        Last = tuple_size(State),
        case element(Last, State) of
            {paused, _} ->
                setelement(Last, State, {paused, erlang:monotonic_time(millisecond) - 1});
            _ -> State
        end
    end),
    ok.

%% ----------------------------------------------------------------------------
%% Helpers

-spec take(pid(), legacy | lease, boolean(), timeout()) ->
    lease() | full | timeout | worker_start_failed.
take(Pool, Api, Block, Timeout) ->
    try
        case Api of
            legacy -> poolboy:checkout(Pool, Block, Timeout);
            lease -> poolboy:checkout_lease(Pool, Block, Timeout)
        end
    of
        full -> full;
        {Worker, Ref} -> {lease, Worker, Ref};
        Worker -> {legacy, Worker}
    catch
        exit:worker_start_failed -> worker_start_failed;
        exit:{timeout, _} -> timeout
    end.

give_back(Pool, {legacy, Worker}) -> poolboy:checkin(Pool, Worker);
give_back(Pool, {lease, Worker, Ref}) -> poolboy:checkin(Pool, Worker, Ref);
give_back(_Pool, _NoWorker) -> ok.

is_lease({legacy, _}) -> true;
is_lease({lease, _, _}) -> true;
is_lease(_) -> false.

worker(Lease) ->
    element(2, Lease).

%% Wait until the pool has seen the exit, not only until the worker is gone.
kill(Pool, Worker) ->
    true = exit(Worker, kill),
    true = wait_until(fun() ->
        not is_lent(Pool, Worker) andalso
            not lists:member(Worker, gen_server:call(Pool, get_avail_workers))
    end),
    ok.

is_lent(Pool, Worker) ->
    lists:keymember(Worker, 1, gen_server:call(Pool, get_all_monitors)).

%% The waiting queue follows the supervisor and the idle workers.
waiting(Pool) ->
    queue:len(element(4, sys:get_state(Pool))).

repair_state(Pool) ->
    State = sys:get_state(Pool),
    element(tuple_size(State), State).

%% One period keeps the workers used during it, so the second one retires them.
expire_all(Pool) ->
    ok = expire_ttl(Pool),
    expire_ttl(Pool).

wait_until(Condition) ->
    wait_until(Condition, erlang:monotonic_time(millisecond) + ?SETTLE_MS).

wait_until(Condition, Deadline) ->
    case Condition() of
        true -> true;
        false ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(1),
                    wait_until(Condition, Deadline);
                false -> false
            end
    end.

%% ----------------------------------------------------------------------------
%% Workers. The switch holds how many more starts may succeed.

%% A sequence that crashed leaves its table behind.
new_switch() ->
    _ = ets:info(?MODULE) =/= undefined andalso ets:delete(?MODULE),
    ets:new(?MODULE, [named_table, public]).

drop_switch(Switch) ->
    true = ets:delete(Switch),
    ok.

set_starts(Count) ->
    true = ets:insert(?MODULE, {starts, Count}),
    ok.

%% One atomic step, because a repair may start a worker while the test sets the
%% switch. The counter stops at -1.
start_link(_Args) ->
    case ets:update_counter(?MODULE, starts, {2, -1, -1, -1}) of
        -1 -> {error, refused};
        _ -> poolboy_test_worker:start_link([])
    end.

-endif.
