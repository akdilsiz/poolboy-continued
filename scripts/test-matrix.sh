#!/usr/bin/env bash
# Run from any directory with LOG (summary file) and SAFE_RUN (sandbox launcher).
# Default: full EUnit. Benchmark modes are opt-in and separate from tests.
set -euo pipefail

mode=${1:-eunit}
case "$mode" in
    eunit|--queued-failure|--lease-bench) targets=(22.3.4.26 27.2.2 28.5 29.1.3) ;;
    --lease-aa|--transition) targets=(28.5) ;;
    --lease-aa-docker|--lease-gc|--lease-profile|--version-compare|--overflow-bench) targets=(28.5.0.11) ;;
    *) echo 'Expected eunit, --queued-failure, --transition, --lease-bench, --lease-aa, --lease-aa-docker, --lease-gc, --lease-profile, --version-compare or --overflow-bench' >&2; exit 2 ;;
esac
if (( $# > 1 )); then echo 'Expected one mode' >&2; exit 2; fi

: "${LOG:?Set LOG to a new absolute summary log path}"
: "${SAFE_RUN:?Set SAFE_RUN to the absolute path of the protected runner}"
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." || exit 1
[[ -f src/poolboy.app.src && -f test/poolboy_tests.erl && $(git rev-parse --show-toplevel) == "$PWD" ]] || {
    echo 'Not the Poolboy repository root' >&2; exit 1;
}
[[ $LOG == /* && $SAFE_RUN == /* && -x $SAFE_RUN ]] || {
    echo 'Check LOG and SAFE_RUN; no unprotected fallback' >&2; exit 1;
}
mkdir -p -- "$(dirname -- "$LOG")"
(set -C; : > "$LOG") || exit 1

# Send only the source inputs. Never reuse a host build or include a crash dump.
inputs=(Makefile rebar.config rebar.lock src/poolboy{,_sup,_worker}.erl
        src/poolboy.app.src test/poolboy{_tests,_test_worker,_proper,_consumer_tests}.erl)
if [[ $mode == --transition || $mode == --version-compare ]]; then
    : "${PREVIOUS_POOLBOY:?Set PREVIOUS_POOLBOY to the absolute path of the old dependency}"
    [[ $PREVIOUS_POOLBOY == /* && $PREVIOUS_POOLBOY != *:* ]] || exit 2
    previous_src=$(realpath -e -- "$PREVIOUS_POOLBOY/src")
    [[ $previous_src != "$PWD/src" && $previous_src != *:* ]] || exit 2
    previous_version=$(sed -nE 's/.*\{vsn, *"([^"]+)"\}.*/\1/p' "$previous_src/poolboy.app.src")
elif [[ $mode == --lease-* ]]; then
    inputs+=(test/poolboy_lease_bench.erl)
fi
case "$mode" in
    --lease-aa-docker) inputs+=(test/poolboy_aa_resources.erl) ;;
    --lease-gc|--lease-profile) inputs+=(test/poolboy_lease_diagnostics.erl) ;;
    --version-compare) inputs+=(test/poolboy_version_bench.erl) ;;
    --overflow-bench) inputs+=(test/poolboy_overflow_bench.erl) ;;
esac
for file in "${inputs[@]}"; do
    [[ -f $file && ! -L $file ]] || { echo "Invalid matrix input: $file" >&2; exit 1; }
done
snapshot=$(sha256sum "${inputs[@]}" | sha256sum)
image=erlang@sha256:f5c84265a0bda184dfcc756b27057eadb21d808745222934d13de2418441b4ce

# This function runs inside the container or the native sandbox, not on the host.
run_suite() {
    local mode=$1 expected=$2 erl=$3 lib=$4 rebar_version=$5 original=$6
    shift 6
    if [[ $rebar_version == bundled ]]; then
        mkdir -p "$HOME"
        if [[ ! -f /sys/fs/cgroup/cgroup.controllers ]] || ! grep -qx '0::/' /proc/self/cgroup; then
            echo 'A private cgroup v2 root is required'; exit 1
        fi
        for file in cpu.stat memory.current; do
            [[ -r /sys/fs/cgroup/$file ]] || { echo "Missing counter: $file"; exit 1; }
        done
    fi
    mkdir -p "$TMPDIR/poolboy-matrix"
    cd "$TMPDIR/poolboy-matrix" || exit 1
    tar -xf -
    if [[ $mode == --transition || $mode == --version-compare ]]; then
        local previous_src=$1 previous_version=$2 previous_digest
        shift 2
    fi
    [[ $(sha256sum "$@" | sha256sum) == "$original" ]] || {
        echo 'Source snapshot changed'; exit 1;
    }
    sha256sum src/poolboy.erl test/poolboy{_tests,_test_worker,_consumer_tests}.erl
    export REBAR_OFFLINE=1
    "$erl" -noshell -eval '
        R = erlang:system_info(otp_release),
        {ok,V} = file:read_file(filename:join([code:root_dir(),"releases",R,"OTP_VERSION"])),
        [Expected] = init:get_plain_arguments(),
        case string:trim(binary_to_list(V)) of
            Expected -> ok;
            _ -> io:format("OTP VERSION MISMATCH~n"), halt(1)
        end,
        {ok,_} = application:ensure_all_started(ssl),
        {ok,_} = application:ensure_all_started(inets),
        io:format("OTP VERSION VERIFIED; SSL AND INETS OK~n"), halt(0).' -extra "$expected"

    rebar() {
        if [[ $lib == docker ]]; then
            rebar3 "$@"
        else
            "$erl" -pz "$lib"/*/ebin -noshell -boot start_clean -s rebar3 main -extra "$@"
        fi
    }
    local version
    version=$(rebar version)
    echo "$version"
    if [[ $rebar_version == bundled ]]; then
        # The immutable image ID selects the bundled Rebar3 for all arms.
        [[ $version =~ rebar\ 3\.[0-9]+\.[0-9]+\ on\ Erlang/OTP\ 28\  ]] || {
            echo 'Docker requires Rebar3 running on OTP 28'; exit 1;
        }
    elif [[ $version != *"rebar $rebar_version on Erlang/OTP ${expected%%.*} "* ]]; then
        echo 'REBAR VERSION MISMATCH'; exit 1
    fi
    if [[ $mode == --transition || $mode == --version-compare ]]; then
        # Pin both providers, not just their versions. Never load the old build files.
        local previous="$TMPDIR/previous" file
        local -a sources=(src/poolboy{.app.src,.erl,_sup.erl,_worker.erl})
        mkdir -p "$previous/src" "$previous/ebin"
        for file in "${sources[@]}"; do
            [[ -f $previous_src/${file#src/} && ! -L $previous_src/${file#src/} ]] || exit 1
            cp -- "$previous_src/${file#src/}" "$previous/src/"
        done
        local old_digest new_digest
        old_digest=$(cd "$previous" && sha256sum "${sources[@]}" | sha256sum)
        new_digest=$(sha256sum "${sources[@]}" | sha256sum)
        case "$mode $previous_version" in
            '--transition 1.5.2'|'--version-compare 1.5.2')
                previous_digest=1d5a3d8f65dfd2d97c5d2d53cb0d17a4c53d6dcd187a7f9888a7962aec9d0d68 ;;
            '--version-compare 1.6.0')
                previous_digest=f5038aeb7a82eb18daad13f925f65e5ae6bea51c89607713c675a7b3eabd29d7 ;;
            *) echo "Unsupported previous version: $previous_version"; exit 1 ;;
        esac
        [[ ${old_digest%% *} == "$previous_digest" &&
           ${new_digest%% *} == aec8ada26645d6517e6f5b933e4d1cc324489db68c99837e4dd194f16476af94 ]] || {
            echo 'TRANSITION SOURCE MISMATCH'; exit 1;
        }
        echo "TRANSITION_SOURCE old=${old_digest%% *} candidate=${new_digest%% *}"
        (cd "$previous" && cp src/poolboy.app.src ebin/poolboy.app &&
            "$erl" -noshell -eval '
                lists:foreach(fun(M) ->
                    {ok,M} = compile:file(filename:join("src", atom_to_list(M)),
                                          [{outdir,"ebin"},report_errors,report_warnings])
                end, [poolboy_worker,poolboy_sup,poolboy]), halt(0).')
    fi
    rebar compile
    echo 'COMPILE PASSED'
    if [[ $mode == eunit ]]; then
        rebar eunit -v
        echo 'EUNIT COMPLETED'
        return
    fi

    # Use the compiled library, not an ambient provider or a previous test build.
    if [[ $mode == --version-compare ]]; then
        sha256sum test/poolboy_version_bench.erl
    elif [[ $mode == --overflow-bench ]]; then
        sha256sum test/poolboy_overflow_bench.erl
    elif [[ $mode == --lease-* ]]; then
        sha256sum test/poolboy_lease_bench.erl
    fi
    local ebin="$PWD/_build/default/lib/poolboy/ebin"
    local program='
        [Dir, Expected | Args] = init:get_plain_arguments(),
        Release = erlang:system_info(otp_release),
        {ok, Version} = file:read_file(filename:join([code:root_dir(),"releases",Release,"OTP_VERSION"])),
        Expected = string:trim(binary_to_list(Version)),
        lists:foreach(fun(M) ->
            Beam = filename:join(Dir, atom_to_list(M) ++ ".beam"),
            {module,M} = code:ensure_loaded(M),
            Beam = code:which(M)
        end, [poolboy,poolboy_sup,poolboy_worker]),
        Helpers = case Args of
            ["transition", _, _] -> [poolboy_tests];
            ["queued-failure"] -> [poolboy_tests];
            ["version", _, _, _] -> [poolboy_version_bench];
            ["overflow", _, _, _] -> [poolboy_overflow_bench];
            ["gc", _, _] -> [poolboy_lease_bench,poolboy_lease_diagnostics];
            ["profile", _, _] -> [poolboy_lease_bench,poolboy_lease_diagnostics];
            [_, _, _] -> [poolboy_lease_bench,poolboy_aa_resources];
            _ -> [poolboy_lease_bench]
        end,
        lists:foreach(fun(M) ->
            File = filename:join("test", atom_to_list(M) ++ ".erl"),
            {ok,M,Bin} = compile:file(File, [binary,report_errors,report_warnings]),
            {module,M} = code:load_binary(M, File, Bin)
        end, [poolboy_test_worker | Helpers]),
        ok = case Args of
            ["queued-failure"] ->
                Test = fun poolboy_tests:fixed_repair_rejects_empty_pool_waiters_test/0,
                ok = eunit:test(Test, [verbose]),
                io:format("QUEUED TRANSACTION PASSED~n");
            ["transition", Phase, Vsn] ->
                ok = poolboy_tests:transition(Dir, Vsn),
                io:format("TRANSITION_OK phase=~s version=~s~n", [Phase, Vsn]);
            ["version", Build, Round, Index] -> poolboy_version_bench:run(
                Build, list_to_integer(Round), list_to_integer(Index));
            ["overflow", Round, Delay, Arm] -> poolboy_overflow_bench:run(
                list_to_integer(Round), list_to_integer(Delay), Arm);
            [] -> poolboy_lease_bench:run();
            ["gc", Round, Index] -> poolboy_lease_bench:diagnose(
                gc, list_to_integer(Round), list_to_integer(Index));
            ["profile", Round, Index] -> poolboy_lease_bench:diagnose(
                profile, list_to_integer(Round), list_to_integer(Index));
            [Pair, Arm] -> poolboy_lease_bench:calibrate(list_to_integer(Pair), Arm);
            [Pair, Arm, Index] -> poolboy_lease_bench:calibrate(
                list_to_integer(Pair), Arm, list_to_integer(Index))
        end,
        halt(0).'
    if [[ $mode == --queued-failure ]]; then
        "$erl" -noshell -pa "$ebin" -eval "$program" -extra "$ebin" "$expected" queued-failure
        return
    fi
    if [[ $mode == --transition ]]; then
        # Both the VM exit and its drain receipt gate the next cold start.
        local phase dir vsn
        for phase in initial upgrade rollback; do
            if [[ $phase == upgrade ]]; then
                dir=$ebin; vsn=1.6.1
            else
                dir="$previous/ebin"; vsn=1.5.2
            fi
            echo "TRANSITION_START phase=$phase version=$vsn"
            "$erl" -noshell -pa "$dir" -eval "$program" -extra \
                "$dir" "$expected" transition "$phase" "$vsn" |
                awk -v marker="TRANSITION_OK phase=$phase version=$vsn" '
                    {print} $0==marker {seen++} END {exit (seen!=1)}'
        done
        echo 'TRANSITION COMPLETED'
        return
    fi
    if [[ $mode == --version-compare ]]; then
        # One fresh VM per window. Both builds of a case run back to back and
        # swap places every round. The starting case rotates to spread drift.
        local round offset index build dir
        local -a builds
        sha256sum "$previous"/ebin/poolboy.beam "$ebin"/poolboy.beam
        for ((round=1; round<=12; round++)); do
            for ((offset=0; offset<10; offset++)); do
                index=$(( (offset + round - 1) % 10 + 1 ))
                if (( (round + index) % 2 )); then builds=("$previous_version" 1.6.1); else builds=(1.6.1 "$previous_version"); fi
                for build in "${builds[@]}"; do
                    dir=$ebin
                    if [[ $build == "$previous_version" ]]; then dir="$previous/ebin"; fi
                    echo "VERSION_START build=$build round=$round case=$index"
                    "$erl" -noshell -pa "$dir" -eval "$program" -extra \
                        "$dir" "$expected" version "$build" "$round" "$index"
                done
            done
        done
        echo 'VERSION COMPARISON COMPLETED'
        return
    fi
    if [[ $mode == --overflow-bench ]]; then
        # One fresh VM per window. The arms rotate so that each one runs first,
        # second and third equally often.
        local round delay offset
        local -a arms=(immediate kept fixed)
        for ((round=1; round<=9; round++)); do
            for delay in 0 1; do
                for ((offset=0; offset<3; offset++)); do
                    "$erl" -noshell -pa "$ebin" -eval "$program" -extra "$ebin" "$expected" \
                        overflow "$round" "$delay" "${arms[(round + offset) % 3]}"
                done
            done
        done
        echo 'OVERFLOW BENCH COMPLETED'
        return
    fi
    if [[ $mode == --lease-gc || $mode == --lease-profile ]]; then
        # Four balanced rounds. Profile one caller only; GC also covers contention.
        local kind=${mode#--lease-} round index end_index=4 pos
        if [[ $kind == profile ]]; then end_index=2; fi
        sha256sum test/poolboy_lease_diagnostics.erl "$ebin"/poolboy{,_sup,_worker}.beam
        for ((round=1; round<=4; round++)); do
            for ((pos=1; pos<=end_index; pos++)); do
                if (( round % 2 )); then index=$pos; else index=$((end_index+1-pos)); fi
                echo "DIAG_START mode=$kind round=$round case=$index"
                "$erl" -noshell -pa "$ebin" -eval "$program" -extra \
                    "$ebin" "$expected" "$kind" "$round" "$index"
            done
        done
        echo "DIAG_COMPLETED mode=$kind"
    elif [[ $mode == --lease-aa-docker ]]; then
        # Compile once. Adjacent arms use separate VMs and exactly the same case.
        sha256sum test/poolboy_aa_resources.erl "$ebin"/poolboy{,_sup,_worker}.beam
        local pair arm index offset
        local -a arms
        for ((pair=1; pair<=10; pair++)); do
            for ((offset=0; offset<4; offset++)); do
                index=$(( (offset + (pair - 1) / 2) % 4 + 1 ))
                if (( (pair + index) % 2 )); then arms=(b a); else arms=(a b); fi
                for arm in "${arms[@]}"; do
                    echo "AA_START pair=$pair arm=$arm case=$index"
                    "$erl" -noshell -pa "$ebin" -eval "$program" -extra \
                        "$ebin" "$expected" "$pair" "$arm" "$index"
                done
            done
        done
        echo 'DOCKER AA COMPLETED'
    elif [[ $mode == --lease-aa ]]; then
        # Both arms use the same BEAM files. Alternate which label runs first.
        local pair arm
        local -a arms
        sha256sum "$ebin"/poolboy{,_sup,_worker}.beam
        for ((pair=1; pair<=10; pair++)); do
            if (( pair % 2 )); then arms=(a b); else arms=(b a); fi
            for arm in "${arms[@]}"; do
                echo "AA_START pair=$pair arm=$arm"
                "$erl" -noshell -pa "$ebin" -eval "$program" -extra "$ebin" "$expected" "$pair" "$arm"
            done
        done
        echo 'LEASE AA COMPLETED'
    else
        "$erl" -noshell -pa "$ebin" -eval "$program" -extra "$ebin" "$expected"
        echo 'LEASE BENCH COMPLETED'
    fi
}

# Pass the function as a command so stdin stays available for the tar stream.
job="$(declare -f run_suite)"$'\n''run_suite "$@"'
run_target() {
    local v=$1 selection=$1 otp rb lib
    git branch --show-current
    git rev-parse HEAD
    if [[ $v == 28.5.0.11 ]]; then
        # Never mount the checkout, host home or Docker socket in the guest.
        # The mutable erlang:28.5 tag resolved to OTP 28.5.0.11 on this image.
        local id=sha256:a352701da4ba68f5b29e3794e6cfbaa5ba09946a8a5404c41738a64727f9a7de
        local -a engine=(docker --host unix:///var/run/docker.sock)
        [[ $("${engine[@]}" image inspect --format '{{.Id}}' "$id") == "$id" ]] || {
            echo "Pinned local OTP $v image unavailable: $id"; exit 1;
        }
        echo "AA_IMAGE $id"
        local readonly_paths=$PWD
        local -a extra=() previous_inputs=()
        if [[ $mode == --version-compare ]]; then
            # Stream the old sources under their own prefix; the guest sees no mount.
            readonly_paths+=":$previous_src"
            extra=(previous "$previous_version")
            previous_inputs=(--transform 's,^\./,previous/,' -C "$previous_src"
                             ./poolboy{.app.src,.erl,_sup.erl,_worker.erl})
        fi
        TMPDIR= SECRET_SAFE_HOME= SECRET_SAFE_UNSHARE_NET=1 SECRET_SAFE_RO_PATHS="$readonly_paths" \
            "$SAFE_RUN" -- tar -cf - "${inputs[@]}" "${previous_inputs[@]}" |
            "${engine[@]}" run --rm -i --pull=never --network none --cgroupns=private \
                --read-only --tmpfs /tmp:rw,nosuid,nodev,mode=1777 --user 65534:65534 \
                --cap-drop=ALL --security-opt no-new-privileges --workdir /tmp \
                --env HOME=/tmp/home --env TMPDIR=/tmp --entrypoint bash "$id" \
                -euo pipefail -c "$job" -- "$mode" "$v" erl docker bundled "$snapshot" \
                "${extra[@]}" "${inputs[@]}"
    elif [[ $v == 22.3.4.26 ]]; then
        tar -cf - "${inputs[@]}" | docker run --rm -i --pull=never --network none \
            --env TMPDIR=/tmp "$image" bash -euo pipefail -c "$job" -- \
            "$mode" "$v" erl docker 3.20.0 "$snapshot" "${inputs[@]}"
    else
        if [[ $v == 28.5 ]]; then selection=ref:OTP-28.5; fi
        otp=$(asdf where erlang "$selection")
        rb=$(readlink -f "$(command -v rebar3)")
        lib=$(dirname "$(dirname "$rb")")/vsns/3.28.1/lib
        [[ -x $otp/bin/erl && -f $lib/rebar/ebin/rebar3.beam ]] || {
            echo 'Missing local OTP or Rebar3 3.28.1'; exit 1;
        }
        local -a extra=()
        local readonly_paths="$PWD:$otp:$lib"
        if [[ $mode == --transition ]]; then
            readonly_paths+=":$previous_src"
            extra+=("$previous_src" "$previous_version")
        fi
        tar -cf - "${inputs[@]}" | TMPDIR= SECRET_SAFE_HOME= SECRET_SAFE_UNSHARE_NET=1 \
            SECRET_SAFE_RO_PATHS="$readonly_paths" "$SAFE_RUN" -- \
            bash -euo pipefail -c "$job" -- "$mode" "$v" "$otp/bin/erl" "$lib" \
            3.28.1 "$snapshot" "${extra[@]}" "${inputs[@]}"
    fi
}

mask() {
    sed -E 's/\x1B\[[0-9;]*[a-zA-Z]//g; s#https?://[^[:space:]]+#[URL]#g; s/([0-9]{1,3}\.){3}[0-9]{1,3}/[IP]/g; s/([[:alnum:]_-]+\.)+[[:alpha:]]{2,}/[HOST]/g'
}

# A summary from an older test build must not satisfy the current gate.
complete_eunit() {
    local file=$1 count=$2 name
    [[ $count =~ ^[1-9][0-9]*$ ]] && (( count >= 149 )) || return 1
    grep -qx 'COMPILE PASSED' "$file" || return 1
    grep -qx 'EUNIT COMPLETED' "$file" || return 1
    for name in fifo_replacement_order lifo_replacement_order \
        duplicate_checkin_after_reassignment lease_generation lease_delegated_return \
        lease_timeout lease_overflow lease_owner_down lease_handoff lease_repair_handoff \
        lease_cancel_after_assignment; do
        grep -Fq "poolboy_tests: ${name}_test..." "$file" || return 1
    done
    for name in early_return_legacy early_return_lease late_reply_legacy \
        late_reply_lease fin_outstanding_legacy fin_outstanding_lease \
        fin_return_before_exit_legacy fin_return_before_exit_lease \
        fin_idle fin_idle_lent_before_exit; do
        grep -Fq "poolboy_consumer_tests: ${name}_test..." "$file" || return 1
    done
    ! grep -Eq 'context cleanup failed|tests were cancelled|\*failed\*' "$file"
}

# Require both boundaries for every VM, not just a total row count. All four
# cases must run as adjacent, opposite arms in each of the ten rounds.
complete_docker_aa() {
    awk '
        /^AA_START / {
            if (active || NF != 4) bad=1
            active=1; pair=substr($2,6)+0; arm=substr($3,5); idx=substr($4,6)+0
            if (pair != int(n/8)+1 || idx < 1 || idx > 4 || arm !~ /^[ab]$/) bad=1
            if (seen[pair,idx,arm]++ || (n%2 && (last != idx || prev == arm))) bad=1
            last=idx; prev=arm; boundaries=0
        }
        /^AA_(VM|CGROUP|HOST) / {
            if (!active || ($2 != "phase=before_batch" && $2 != "phase=after_batch")) bad=1
            if (record[n,$1,$2]++) bad=1
            boundaries++
        }
        /^AA_SAMPLE / {
            if (!active || boundaries != 6 || NF != 10) bad=1
            if ($2 != "pair=" pair || $3 != "arm=" arm) bad=1
            if ($4 != (idx <= 2 ? "scenario=serial" : "scenario=elastic")) bad=1
            if ($5 != (idx <= 2 ? "strategy=lifo" : "strategy=fifo")) bad=1
            if ($6 != (idx%2 ? "api=legacy" : "api=lease")) bad=1
            if ($7 != (idx <= 2 ? "callers=1" : "callers=64")) bad=1
            if ($8 != "operations=2097152" || substr($9,12)+0 < 3000000000) bad=1
            if (n && $10 != schedulers) bad=1
            schedulers=$10; n++; active=0
        }
        /^DOCKER AA COMPLETED$/ {done++}
        END {exit (bad || active || n != 80 || done != 1)}
    ' "$1"
}

# Reject missing, mislabelled or out-of-order windows even on exit zero. Both
# builds of a case must be adjacent and swap places in every round.
complete_versions() {
    awk -v previous="$previous_version" '
        BEGIN {
            split("idle lifo 8 0 1,idle fifo 8 0 1,idle lifo 256 0 1,idle fifo 256 0 1," \
                  "fixed lifo 8 0 64,elastic lifo 4 4 64,handoff lifo 1 0 8," \
                  "status lifo 8 0 1,status lifo 256 0 1,churn lifo 1 1 1", cases, ",")
        }
        /^VERSION_START / {
            if (active || done) bad=1
            active=1; round=int(n/20)+1
            idx=(int((n%20)/2)+round-1)%10+1
            build=((round+idx+n)%2 ? previous : "1.6.1")
            key="build=" build " round=" round " case=" idx
            if ($0 != "VERSION_START " key) bad=1
        }
        /^VERSION_RESULT / {
            split(cases[idx], c, " ")
            settings="name=" c[1] " strategy=" c[2] " size=" c[3] " overflow=" c[4] " callers=" c[5]
            if (!active || NF!=16 || ($2 " " $3 " " $4)!=key) bad=1
            if (($5 " " $6 " " $7 " " $8 " " $9)!=settings) bad=1
            if ($10 !~ /^window_ns=/ || substr($10,11)+0<2500000000) bad=1
            if ($11 !~ /^operations=[1-9][0-9]*$/ || $12 !~ /^ops_sec=[1-9][0-9]*$/) bad=1
            if ($13 !~ /^samples=/ || substr($13,9)+0<1000) bad=1
            if ($14 !~ /^p50_ns=[1-9][0-9]*$/ || $15 !~ /^p99_ns=[1-9][0-9]*$/) bad=1
            if ($16 !~ /^schedulers=[1-9][0-9]*$/ || (n && $16!=sched)) bad=1
            sched=$16; n++; active=0
        }
        /^VERSION COMPARISON COMPLETED$/ {done++}
        END {exit (bad || active || n!=240 || done!=1)}
    ' "$1"
}

# Require every round, delay and arm exactly once, even on exit zero.
complete_overflow() {
    awk '
        /^OVERFLOW_RESULT / {
            if (NF != 15 || $2 !~ /^round=[1-9]$/ || $3 !~ /^delay_ms=[01]$/ ||
                $4 !~ /^arm=(immediate|kept|fixed)$/ || seen[$2,$3,$4]++) bad=1
            n++
        }
        /^OVERFLOW BENCH COMPLETED$/ {done++}
        END {exit (bad || n!=54 || done!=1)}
    ' "$1"
}

# Require a complete, unique result for each warm-started VM. Neither mode
# is an EUnit pass or a throughput measurement.
complete_diagnostics() {
    awk -v mode="${mode#--lease-}" '
        BEGIN {cases=(mode=="gc" ? 4 : 2)}
        /^DIAG_START / {
            if (active || $2 != "mode=" mode || done) bad=1
            active=1; round=int(n/cases)+1; pos=n%cases+1
            idx=(round%2 ? pos : cases+1-pos)
            if ($3 != "round=" round || $4 != "case=" idx) bad=1
            gc=caller=manager=0
        }
        /^GC_TOTAL / {
            if (!active || mode!="gc" || $2 !~ /^active_us=[1-9][0-9]*$/ ||
                $3 !~ /^gc_us=[0-9]+$/ || $6 !~ /^collections=[1-9][0-9]*$/) bad=1
            gc++
        }
        /^PROFILE_FUNCTION / {
            if (!active || mode!="profile" || $5 !~ /^words=[1-9][0-9]*$/) bad=1
            rows[n,$2]++; words[n,$2]+=substr($5,7)
        }
        /^PROFILE_TOTAL / {
            if (!active || mode!="profile" || !rows[n,$2] ||
                $3 != "functions=" rows[n,$2] || $4 != "words=" words[n,$2]) bad=1
            if ($2=="role=caller") caller++; else if ($2=="role=manager") manager++; else bad=1
        }
        /^DIAG_RESULT / {
            if (!active || $2 != "mode=" mode || $3 != "round=" round || $4 != "case=" idx) bad=1
            if ($5 != (idx<=2 ? "scenario=serial" : "scenario=elastic")) bad=1
            if ($6 != (idx<=2 ? "strategy=lifo" : "strategy=fifo")) bad=1
            if ($7 != (idx%2 ? "api=legacy" : "api=lease")) bad=1
            if ($8 != (idx<=2 ? "callers=1" : "callers=64")) bad=1
            if ($9 != (mode=="gc" ? "operations=2097152" : "operations=32768")) bad=1
            if (mode=="gc" ? gc!=1 : (caller!=1 || manager!=1)) bad=1
            if (NF!=11 || (n && ($10!=size || $11!=schedulers))) bad=1
            size=$10; schedulers=$11; n++; active=0
        }
        /^DIAG_COMPLETED / {if ($2 != "mode=" mode || active) bad=1; done++}
        END {exit (bad || active || n!=4*cases || done!=1)}
    ' "$1"
}

failed=0
for v in "${targets[@]}"; do
    out="${LOG%.log}-otp-$v.log"
    (set -C; : > "$out") || exit 1
    echo "=== OTP $v ===" | tee -a "$out"
    # Keep strict error handling inside each run but continue to the next OTP.
    set +e
    (set -e; run_target "$v") 2>&1 | mask | tee -a "$out"
    rc=$?
    set -e
    if (( rc != 0 )); then
        result="FAILED (exit $rc; check detailed log)"
        failed=1
    elif [[ $mode == --queued-failure ]]; then
        if grep -qx 'COMPILE PASSED' "$out" && grep -qx 'QUEUED TRANSACTION PASSED' "$out" &&
            grep -Eq '^[[:space:]]*Test passed\.$' "$out"; then
            result='QUEUED TRANSACTION PASS (1 test)'
        else
            result='FAILED (incomplete queued transaction evidence)'
            failed=1
        fi
    elif [[ $mode == --transition ]]; then
        if grep -qx 'TRANSITION COMPLETED' "$out" && [[ $(grep -c '^TRANSITION_OK ' "$out") == 3 ]]; then
            result='TRANSITION PASS (1.5.2 -> 1.6.1 -> 1.5.2)'
        else
            result='FAILED (incomplete transition)'
            failed=1
        fi
    elif [[ $mode == --version-compare ]]; then
        if complete_versions "$out"; then
            result="VERSION COMPARISON COMPLETE (10 cases, 12 pairs each; $previous_version vs 1.6.1)"
        else
            result='FAILED (missing or inconsistent version windows)'
            failed=1
        fi
    elif [[ $mode == --overflow-bench ]]; then
        if complete_overflow "$out"; then
            result='OVERFLOW BENCH COMPLETE (3 pools, 2 server delays, 9 rounds)'
        else
            result='FAILED (missing or inconsistent overflow windows)'
            failed=1
        fi
    elif [[ $mode == --lease-gc || $mode == --lease-profile ]]; then
        if complete_diagnostics "$out"; then
            result="${mode#--lease-} COMPLETE (4 rounds; diagnostics only)"
        else
            result="FAILED (missing or inconsistent ${mode#--lease-} results)"
            failed=1
        fi
    elif [[ $mode == --lease-aa-docker ]]; then
        if complete_docker_aa "$out"; then
            result='DOCKER A/A COMPLETE (40 adjacent pairs; precision not assessed)'
        else
            result='FAILED (missing or inconsistent Docker A/A samples)'
            failed=1
        fi
    elif [[ $mode == --lease-aa ]]; then
        if [[ $(grep -c '^AA_SAMPLE ' "$out") == 80 ]] &&
            grep -qx 'LEASE AA COMPLETED' "$out"; then
            result='A/A COMPLETE (10 pairs, 80 windows; precision not assessed)'
        else
            result='FAILED (incomplete A/A pilot)'
            failed=1
        fi
    elif [[ $mode == --lease-bench ]]; then
        # 3 scenarios x 2 strategies x 4 paired rounds x 2 APIs.
        if [[ $(grep -c '^LEASE_SAMPLE ' "$out") == 48 ]] &&
            grep -qx 'LEASE BENCH COMPLETED' "$out"; then
            result='BENCH COMPLETED (48 measurements; not an EUnit result)'
        else
            result='FAILED (incomplete benchmark)'
            failed=1
        fi
    else
        passed=$(sed -nE 's/^[[:space:]]*All ([0-9]+) tests passed\..*/\1/p' "$out")
        if complete_eunit "$out" "$passed"; then
            result="PASS ($passed tests)"
        else
            result="FAILED (incomplete EUnit evidence; reported ${passed:-no count})"
            failed=1
        fi
    fi
    echo "OTP $v $result" | tee -a "$LOG"
done
echo '===== MATRIX SUMMARY ====='
cat "$LOG"
echo "Summary: $LOG"
exit "$failed"
