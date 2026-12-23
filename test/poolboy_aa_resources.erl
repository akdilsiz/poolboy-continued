%% Linux cgroup v2 boundaries for the Docker A/A pilot. No polling or host mounts.
-module(poolboy_aa_resources).
-export([snapshot/1]).

%% The runner requests a private cgroup namespace. Optional kernel counters
%% are reported as unavailable rather than being silently treated as zero.
snapshot(Phase) ->
    Cpu = words(cgroup("cpu.stat")),
    Usage = integer_after("usage_usec", Cpu),
    Memory = scalar(cgroup("memory.current")),
    case is_integer(Usage) andalso is_integer(Memory) of
        true -> ok;
        false -> error(missing_cgroup_cpu_or_memory)
    end,
    IO = words(cgroup("io.stat")),
    io:format("AA_CGROUP phase=~p cpu_us=~p user_us=~p system_us=~p "
              "throttles=~p throttled_us=~p memory_bytes=~p peak_bytes=~p "
              "pids=~p read_bytes=~p write_bytes=~p oom_kills=~p "
              "cpu_stall_us=~p memory_stall_us=~p io_stall_us=~p~n",
              [Phase, Usage, integer_after("user_usec", Cpu),
               integer_after("system_usec", Cpu), integer_after("nr_throttled", Cpu),
               integer_after("throttled_usec", Cpu), Memory,
               scalar(cgroup("memory.peak")), scalar(cgroup("pids.current")),
               sum_fields("rbytes=", IO), sum_fields("wbytes=", IO),
               integer_after("oom_kill", words(cgroup("memory.events"))),
               stall("cpu.pressure"), stall("memory.pressure"), stall("io.pressure")]),
    host_snapshot(Phase).

%% These are Linux kernel interfaces, not paths in a particular checkout.
cgroup(File) -> filename:join("/sys/fs/cgroup", File).

%% Read only the named aggregate counters, never process or device identities.
words(Path) ->
    case file:read_file(Path) of
        {ok, Bytes} -> string:lexemes(binary_to_list(Bytes), " \t\n");
        {error, _} -> unavailable
    end.

%% Kernel scalar fields may be absent or have a nonnumeric sentinel.
scalar(Path) ->
    case words(Path) of
        [Text] -> counter_value(Text);
        _ -> unavailable
    end.

%% Preserve the difference between a zero counter and an unavailable field.
counter_value(Text) ->
    case string:to_integer(Text) of
        {N, []} when N >= 0 -> N;
        _ -> unavailable
    end.

%% Find a named field without relying on the kernel's line ordering.
integer_after(Key, [Key, Value | _]) -> counter_value(Value);
integer_after(Key, [_ | Rest]) -> integer_after(Key, Rest);
integer_after(_, _) -> unavailable.

%% io.stat may be empty on a tmpfs-only workload.
sum_fields(_, unavailable) -> unavailable;
sum_fields(Prefix, Fields) ->
    lists:sum([list_to_integer(lists:nthtail(length(Prefix), Field))
               || Field <- Fields, lists:prefix(Prefix, Field)]).

%% PSI 'some' total is accumulated stall time in microseconds, not a percent.
stall(File) ->
    case words(cgroup(File)) of
        ["some" | Fields] ->
            case [Field || Field <- Fields, lists:prefix("total=", Field)] of
                [First | _] -> counter_value(lists:nthtail(6, First));
                [] -> unavailable
            end;
        _ -> unavailable
    end.

%% Shared host context only. Frequency is the mean of visible CPU readings
%% at this boundary, not a per-container average over the measurement window.
host_snapshot(Phase) ->
    Load = case words("/proc/loadavg") of
        [One, Five, Fifteen | _] -> string:join([One, Five, Fifteen], ",");
        _ -> "unavailable"
    end,
    Paths = filelib:wildcard("/sys/devices/system/cpu/cpu[0-9]*/cpufreq/scaling_cur_freq"),
    Freqs = [KHz || Path <- Paths, KHz <- [scalar(Path)], is_integer(KHz)],
    Mean = case Freqs of
        [] -> unavailable;
        _ -> lists:sum(Freqs) div length(Freqs)
    end,
    io:format("AA_HOST phase=~p load_1_5_15=~s freq_khz=~p cpu_readings=~B~n",
              [Phase, Load, Mean, length(Freqs)]).
