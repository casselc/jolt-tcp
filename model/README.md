# TCP lifecycle model

`transport-lifecycle.qnt` specifies the observable ownership contract for one
connection and up to two accepted writes. It intentionally does not model a
particular reactor, poller, fiber, or socket implementation. A write is admitted
once, then either written or failed once; stopping closes admission and can
complete only after the connection has retired.

Run with Quint 0.35.0:

```sh
npx --yes @informalsystems/quint@0.35.0 typecheck model/transport-lifecycle.qnt
npx --yes @informalsystems/quint@0.35.0 test model/transport-lifecycle.qnt --main TransportLifecycleTests --backend=typescript --max-samples=1
npx --yes @informalsystems/quint@0.35.0 run model/transport-lifecycle.qnt --main TransportLifecycle --backend=typescript --invariant=allSafety --max-steps=12 --max-samples=10000 --seed=0x63f0137cb1874
```

The last command samples bounded interleavings; it is not exhaustive
verification. The model covers safety and constructive paths, not transport
liveness or a proof that the implementation refines it. Real loopback tests
must exercise the same close, write-outcome, and stop seams.

## Borrowed read-frame design

`read-frame-ownership.qnt` is a prospective contract for an opt-in bounded
read frame shared with an HTTP parser. It models one connection, a four-byte
symbolic frame, and one output credit. The handler borrows a view only while
dispatch runs; the reader may compact or refill after the handler releases it.
A queued write uses a separate snapshot, so later reads cannot mutate bytes
that the writer still owns. Pause preserves unread bytes, and close waits for
both the borrow and the queued write to finish.

```sh
npx --yes @informalsystems/quint@0.35.0 typecheck model/read-frame-ownership.qnt
npx --yes @informalsystems/quint@0.35.0 test model/read-frame-ownership.qnt --main ReadFrameOwnershipTests --backend=typescript --max-samples=1
npx --yes @informalsystems/quint@0.35.0 run model/read-frame-ownership.qnt --main ReadFrameOwnership --backend=typescript --invariant=allSafety --max-steps=14 --max-samples=10000 --seed=0x63f0137cb1874
```

This is an abstract safety model, not an implementation or a proof of
liveness. A reusable view cannot detect every stale reference by itself;
the proposed scoped-borrow API must explicitly require a snapshot for data
that outlives the callback. A retained-lease API would need a distinct token
and a bounded pool, and should get a separate model before implementation.
