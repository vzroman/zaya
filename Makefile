
BASEDIR := $(shell pwd)

compile:
	./rebar3 compile

clean_db:
	rm -rf DB
	rm -rf logs

clean_build:
	rm -rf _build
	rm -rf rebar.lock

clean_all: clean_db clean_build

rebuild: clean_all compile

shell:
	ERL_FLAGS="+pc unicode -args_file config/vm.args -config config/sys.config" ./rebar3 shell
