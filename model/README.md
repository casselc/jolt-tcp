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
