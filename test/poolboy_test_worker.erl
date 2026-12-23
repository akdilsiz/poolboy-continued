-module(poolboy_test_worker).
-behaviour(gen_server).
-behaviour(poolboy_worker).

-export([start_link/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

%% The probe reports each outcome and can gate selected starts before returning.
%% A gate lets the test queue pool requests before any repair timer is scheduled.
%% In RejectStarts a bare attempt number is a rejection; {Attempt, ignore} and
%% {Attempt, info} choose the other results a start function may return.
-spec start_link(list()) ->
    {ok, pid()} | {ok, pid(), info} | {error, term()} | ignore.
start_link([{start_probe, {Observer, Counter, RejectStarts, GateStarts}}]) ->
    Attempt = atomics:add_get(Counter, 1, 1),
    case lists:member(Attempt, GateStarts) of
        true ->
            Observer ! {Counter, Attempt, self(), start_gate},
            receive
                {Counter, Attempt, continue} -> ok
            after 1000 -> error({start_gate_timeout, Attempt})
            end;
        false -> ok
    end,
    Result = start_result(Attempt, RejectStarts),
    Time = erlang:monotonic_time(millisecond),
    Observer ! {Counter, Attempt, self(), Result, Time},
    Result;
start_link(_Args) ->
    gen_server:start_link(?MODULE, [], []).

%% Only an accepted result starts a process, so a refusal leaves no child.
start_result(Attempt, RejectStarts) ->
    case lists:member(Attempt, RejectStarts) of
        true -> {error, test_start_rejected};
        false ->
            case proplists:get_value(Attempt, RejectStarts) of
                undefined -> start_link([]);
                ignore -> ignore;
                info ->
                    {ok, Pid} = start_link([]),
                    {ok, Pid, info}
            end
    end.

init([]) ->
    {ok, undefined}.

handle_call(die, _From, State) ->
    {stop, {error, died}, dead, State};
handle_call(_Event, _From, State) ->
    {reply, ok, State}.

handle_cast(_Event, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.
