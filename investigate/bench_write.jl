# Throughput of one large `write(conn, body)` to a peer that reads everything.
# Used to compare a build with and without a cap on the size of one WSASend.
#
#   julia --project investigate/bench_write.jl

using Reseau

const TCP = Reseau.TCP
const BODY_BYTES = 256 * 1024 * 1024

function one_round(body::Vector{UInt8})
    listener = TCP.listen(TCP.loopback_addr(0))
    port = Int(TCP.addr(listener).port)
    reader = Threads.@spawn begin
        peer = TCP.connect(TCP.loopback_addr(port))
        buf = Vector{UInt8}(undef, 1 << 20)
        total = 0
        while total < BODY_BYTES
            total += readbytes!(peer, buf; all = false)
        end
        close(peer)
        total
    end
    conn = TCP.accept(listener)
    t0 = time_ns()
    n = write(conn, body)
    got = fetch(reader)
    elapsed_s = (time_ns() - t0) / 1.0e9
    close(conn)
    close(listener)
    @assert n == BODY_BYTES && got == BODY_BYTES
    return elapsed_s
end

function main()
    body = zeros(UInt8, BODY_BYTES)
    one_round(body)   # warm up
    times = [one_round(body) for _ in 1:7]
    sort!(times)
    mib = BODY_BYTES / 2^20
    println("BENCH|write 256 MiB to a reading peer|median ", round(mib / times[4]; digits = 0),
        " MiB/s|best ", round(mib / times[1]; digits = 0), " MiB/s|worst ", round(mib / times[end]; digits = 0),
        " MiB/s|threads ", Threads.nthreads(:default), "+", Threads.nthreads(:interactive))
    return nothing
end

main()
