# jolt-tcp

A [Teensyp](https://github.com/weavejester/teensyp)-compatible TCP server and
blocking client for [Jolt](https://github.com/jolt-lang/jolt) **0.8.32 or newer**.
It uses Jolt's fiber-aware `java.net.Socket` and `ServerSocket` rather than a
separate native socket library or readiness reactor. The public API remains in
the `teensyp.*` namespaces.

## Server

```clojure
(require '[teensyp.server :as tcp]
         '[teensyp.buffer :as buf])

(defn echo
  ([socket] nil)                         ; accept: initial connection state
  ([state socket bytes]                 ; read: consume from a Buffer
   (when (pos? (buf/remaining bytes))
     (tcp/write socket
                (buf/wrap (buf/get-bytes! bytes (buf/remaining bytes)))))
   (when (tcp/peer-eof-notified? socket)
     (tcp/close socket))
   state)
  ([state exception] nil))              ; close: called last

(def server (tcp/run-server :port 3000 :handler echo))
;; ...
(tcp/stop-server server)
```

`run-server` also accepts an options map and returns a handle usable with
`with-open`. It listens on `127.0.0.1`; `:port 0` chooses an available port and
the returned handle's `:port` reports the bound one. The accept loop, each
connection's reader, and each connection's writer run on separate Jolt fibers.
Socket operations park those fibers while waiting for readiness. Handler calls
run on a bounded executor and are serial for each connection: accept, ordered
reads, then close. A separate callback executor lets a handler wait for its own
write completion without exhausting the handler workers.

Important options:

| Option | Default | Purpose |
| --- | ---: | --- |
| `:read-buffer-size` | 8192 | Maximum unconsumed read buffer, plus one byte to identify an overlong item |
| `:write-buffer-size` | 32768 | Maximum bytes admitted to a connection's write queue |
| `:write-queue-size` | 64 | Maximum queued write entries |
| `:pool-size` | 4 | Handler executor workers |
| `:callback-pool-size` | 2 | Write and control callback workers |
| `:max-connections` | 1024 | Maximum active connections; excess accepts close immediately |
| `:executor`, `:callback-executor` | created pools | Supplied executors are borrowed by default |
| `:shutdown-executor?`, `:shutdown-callback-executor?` | false | Transfer ownership of supplied executors |
| `:stop-timeout-ms` | 5000 | Maximum wait for shutdown; expiry throws `::stop-timeout` |
| `:reuse-address?` | false | Set `SO_REUSEADDR` before bind |
| `:recv-buffer-size` | unset | Set listener receive buffer size |
| `:error-logger` | prints | Receive server-side exceptions |

`write` queues a `teensyp.buffer/Buffer`; its optional callback runs only after
a successful full write. `write-completion` returns a promise settled with
`{:status :written}` or `{:status :failed :exception ex}`. Queue limits fail
synchronously. The writer sends the Buffer's backing byte-array slice directly;
the caller must leave that Buffer and its bytes unchanged until the write
callback or completion settles. The transport advances the Buffer position as
it sends. `close` queues retirement behind accepted writes; repeated
calls are safe, and close callbacks run after retirement. `pause-reads` and
`resume-reads` control backpressure; resume replays buffered bytes even if the
peer has sent nothing new. `peer-closed?` reports observed read EOF, while
`peer-eof-notified?` means the current handler view has received terminal EOF.
The peer may still be reading after half-close, so the handler decides when to
close after replying.

`socket-info` exposes numeric local and remote endpoint maps. The former raw
`:fd` diagnostic is `nil` because Jolt's owned `Socket` does not publish its
descriptor.

## Client

```clojure
(require '[teensyp.client :as client])

(with-open [conn (client/connect "127.0.0.1" 3000)]
  (client/send-all! conn (.getBytes "hello" "UTF-8"))
  (client/receive-at-most! conn 4096))
```

`connect` and `connect-endpoint` use one monotonic deadline across DNS and
address attempts. `:connect-timeout-ms` defaults to 30000; explicit `nil`
disables it. Send and receive take `:timeout-ms` or an absolute
`:deadline-nanos`. Same-direction operations are FIFO-serialized, including
time waiting in that queue; one read and one write can proceed concurrently.
`receive-into!` returns a positive count, zero for an empty slice, or `nil` at
EOF. `shutdown-write!` half-closes once. `close!` is idempotent. Jolt has no
per-write socket timeout, so an expired timed write retires that connection to
prevent its bytes from arriving after the caller observes a timeout.

## Compatibility and limits

`teensyp.buffer` remains byte-array backed for the Teensyp handler contract.
`teensyp.stream` retains its blocking `Conn` protocol and bounded core.async
handoff. `teensyp.ffi-net` is a compatibility name for the test client's public
API; it contains no FFI. Neither server nor client depends on `casselc/jolt-net`.

The TCP server intentionally does not provide TLS. Jolt's raw
`jolt.socket.native` and FFI remain available to applications that need native
socket operations, but calling a blocking native function on a connection fiber
would pin its carrier. Keep blocking FFI work on an appropriate executor or
separate carrier pool.

## Tests

```sh
jolt -A:test -m hegel.install
JOLT_HEGEL_REQUIRED=1 jolt -M:test
```

`jolt-hegel` is pinned in the test alias only. The gate runs public server and
client acceptance checks, buffer properties, and six generated real-loopback
properties covering split reads, line framing, queued callback order,
pause/resume, large writes, and stream lines. A focused [Quint lifecycle
model](model/README.md) checks write settlement and stop ownership. The
older reactor-specific design notes under `docs/` are historical and do not
specify this fiber implementation.

Current local runtime evidence is Jolt 0.8.32 on Linux x86_64. Other platforms
are gated only when their full native runtime jobs pass.

## License

EPL-2.0 OR GPL-2.0-or-later.
