REBAR = rebar3

.PHONY: all compile test qc clean dialyze

all: compile

compile:
	@$(REBAR) compile

test:
	@$(REBAR) eunit

qc: compile
	@$(REBAR) as qc eunit --module=poolboy_proper

clean:
	@$(REBAR) clean

dialyze:
	@$(REBAR) dialyzer
