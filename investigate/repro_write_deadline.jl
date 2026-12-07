# Does a TCP write deadline end a write that is blocked because the peer
# stopped reading? Reseau only: no HTTP.jl, no Nitro.
#
#   julia --project investigate/repro_write_deadline.jl all
#   julia --project investigate/repro_write_deadline.jl <shape> <timing> <client> <pool>
#
#   shape   one     one 64 MiB write
#           chunks  64 KiB writes in a loop
#   timing  before  deadline set before the write starts
#           parked  deadline set once the writer has stalled
#   client  reseau  Reseau TCP.connect, same process
#           sockets Sockets.connect (libuv), same process
#           proc    a second julia process that connects and sleeps
#   pool    default | interactive   where the writer task runs
#
# Each variant prints one `RESULT|...` line. `all` runs every variant in its
# own process, with a hard cap, and prints a Markdown table.

using Reseau
using Sockets

const TCP = Reseau.TCP
const BODY_BYTES = 64 * 1024 * 1024
const CHUNK_BYTES = 64 * 1024
const DEADLINE_NS = 300_000_000
const CAP_S = 20.0

const SHAPES = ("one", "chunks")
const TIMINGS = ("before", "parked")
const CLIENTS = ("reseau", "sockets", "proc")
const POOLS = ("default", "interactive")

# The idle client must stay reachable for the whole run: once it is garbage,
# its finalizer closes the socket and the write fails with a reset instead.
const PEER = Ref{Any}(nothing)

mutable struct Progress
    @atomic bytes::Int
    @atomic started_ns::Int64
    @atomic deadline_set_ns::Int64
    @atomic finished_ns::Int64
end

function client_proc_cmd(port::Integer)
    code = "using Sockets; s = Sockets.connect(ip\"127.0.0.1\", $port); println(\"connected\"); flush(stdout); sleep(120)"
    return `$(Base.julia_cmd()) --startup-file=no -e $code`
end

function do_write(conn, shape::String, progress::Progress)
    if shape == "one"
        body = zeros(UInt8, BODY_BYTES)
        n = write(conn, body)
        @atomic progress.bytes = n
    else
        chunk = zeros(UInt8, CHUNK_BYTES)
        sent = 0
        while sent < BODY_BYTES
            sent += write(conn, chunk)
            @atomic progress.bytes = sent
        end
    end
    return nothing
end

function describe(err)
    err === nothing && return "returned"
    err isa TCP.DeadlineExceededError && return "DeadlineExceededError"
    return first(replace(sprint(showerror, err), '\n' => ' ', '|' => '/'), 80)
end

function run_variant(shape::String, timing::String, client::String, pool::String)
    listener = TCP.listen(TCP.loopback_addr(0))
    port = Int(TCP.addr(listener).port)
    peer = PEER
    proc = nothing
    if client == "reseau"
        errormonitor(Threads.@spawn (peer[] = TCP.connect(TCP.loopback_addr(port))))
    elseif client == "sockets"
        errormonitor(@async (peer[] = Sockets.connect(ip"127.0.0.1", port)))
    else
        proc = run(pipeline(client_proc_cmd(port); stdout = devnull, stderr = devnull); wait = false)
    end
    conn = TCP.accept(listener)
    progress = Progress(0, 0, 0, 0)
    body = function ()
        try
            if timing == "before"
                now = Int64(time_ns())
                @atomic progress.deadline_set_ns = now
                TCP.set_write_deadline!(conn, now + DEADLINE_NS)
            end
            @atomic progress.started_ns = Int64(time_ns())
            do_write(conn, shape, progress)
            return nothing
        catch err
            return err
        finally
            @atomic progress.finished_ns = Int64(time_ns())
        end
    end
    writer = pool == "interactive" ? (Threads.@spawn :interactive body()) : (Threads.@spawn :default body())
    if timing == "parked"
        # The writer counts as stalled once its byte count stops moving. A
        # single big write has no progress to watch, so it gets a fixed wait.
        last = -1
        while shape == "chunks"
            sleep(0.25)
            cur = @atomic progress.bytes
            (cur == last || istaskdone(writer)) && break
            last = cur
        end
        shape == "one" && sleep(0.5)
        now = Int64(time_ns())
        @atomic progress.deadline_set_ns = now
        TCP.set_write_deadline!(conn, now + DEADLINE_NS)
    end
    cap_start = time()
    while !istaskdone(writer) && time() - cap_start < CAP_S
        sleep(0.02)
    end
    done = istaskdone(writer)
    outcome = done ? describe(fetch(writer)) : "no completion"
    set_ns = @atomic progress.deadline_set_ns
    end_ns = done ? (@atomic progress.finished_ns) : Int64(time_ns())
    elapsed_s = round((end_ns - set_ns) / 1.0e9; digits = 3)
    bytes = @atomic progress.bytes
    println(join((
        "RESULT", shape, timing, client, pool, outcome, elapsed_s,
        shape == "chunks" ? string(bytes) : (done ? string(bytes) : "?"),
        "$(Threads.nthreads(:default))+$(Threads.nthreads(:interactive))",
    ), "|"))
    flush(stdout)
    # A stuck writer cannot be unwound; leave the process without closing.
    proc === nothing || kill(proc)
    exit(0)
end

function run_all()
    script = abspath(@__FILE__)
    rows = String[]
    for shape in SHAPES, timing in TIMINGS, client in CLIENTS, pool in POOLS
        cmd = `$(Base.julia_cmd()) --startup-file=no --project=$(Base.active_project()) $script $shape $timing $client $pool`
        out = IOBuffer()
        p = run(pipeline(cmd; stdout = out, stderr = stderr); wait = false)
        t0 = time()
        while process_running(p) && time() - t0 < CAP_S + 40
            sleep(0.1)
        end
        if process_running(p)
            kill(p, Base.SIGKILL)
            wait(p)
        end
        line = ""
        for l in split(String(take!(out)), '\n')
            startswith(l, "RESULT|") && (line = String(l))
        end
        if isempty(line)
            line = join(("RESULT", shape, timing, client, pool, "process hung or died (exit $(p.exitcode))", "-", "?", "?"), "|")
        end
        println(line)
        flush(stdout)
        push!(rows, line)
    end
    println()
    println("| shape | deadline | client | writer pool | outcome | s after deadline set | bytes written | threads |")
    println("|---|---|---|---|---|---|---|---|")
    for row in rows
        println("| ", join(split(row, '|')[2:end], " | "), " |")
    end
    bad = count(r -> split(r, '|')[6] != "DeadlineExceededError", rows)
    println()
    println("SUMMARY: $(length(rows) - bad) of $(length(rows)) variants ended with DeadlineExceededError")
    return nothing
end

if length(ARGS) == 1 && ARGS[1] == "all"
    run_all()
elseif length(ARGS) == 4 && ARGS[1] in SHAPES && ARGS[2] in TIMINGS && ARGS[3] in CLIENTS && ARGS[4] in POOLS
    run_variant(ARGS...)
else
    println(stderr, "usage: repro_write_deadline.jl all | <one|chunks> <before|parked> <reseau|sockets|proc> <default|interactive>")
    exit(2)
end
