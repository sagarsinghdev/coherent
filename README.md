# coherent

**An in-process cache for Go that gets evicted the moment the data changes, on every pod.**

[![Go Reference](https://pkg.go.dev/badge/github.com/sagarsinghdev/coherent.svg)](https://pkg.go.dev/github.com/sagarsinghdev/coherent)
[![CI](https://github.com/sagarsinghdev/coherent/actions/workflows/ci.yml/badge.svg)](https://github.com/sagarsinghdev/coherent/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/tag/sagarsinghdev/coherent?filter=v*&label=release&color=00ADD8)](https://github.com/sagarsinghdev/coherent/tags)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

You have a service that reads data another service owns: entitlements, pricing rules, feature
config, merchant settings. Calling the owner on every read costs milliseconds and couples your uptime
to theirs. Caching it with a TTL means every change is wrong somewhere in your fleet for up to the
TTL.

`coherent` keeps a local cache in each process and has the owner push an invalidation when a key
changes. Hits stay in memory (about 20 ns). Changes reach every pod in about one network round trip.
The TTL stays only as a safety net.

```go
cache := coherent.NewMemCache[string, Plan](coherent.Options[string, Plan]{
    MaxEntries: 50_000,
    TTL:        5 * time.Minute, // safety net only
})
plans := coherent.NewLoadingCache(cache, billing.FetchPlan) // read-through, one load per key

src, _ := grpcsource.NewString(billingClient, "checkout-"+podName)
go coherent.NewHandler[string, Plan](plans, src, nil).Run(ctx) // pass the LoadingCache, not cache

plan, err := plans.GetOrLoad(ctx, merchantID)
```

## When to use it, and when not to

| You have | Use |
|---|---|
| Data already in Redis, and you can use RESP3 | [rueidis](https://github.com/redis/rueidis) client-side caching. Redis tracks keys and invalidates for you. |
| Immutable data, or content-addressed keys | [groupcache](https://github.com/golang/groupcache). Nothing to invalidate. |
| Only one process | [Otter](https://github.com/maypok86/otter) or [Ristretto](https://github.com/dgraph-io/ristretto). |
| A Go service that owns the data and can publish "key X changed", and readers that must not serve old values for minutes | **coherent** |

coherent's bet is that the **owner** is the right place to say what changed. The owner knows the key
the moment it commits, whatever database sits behind it. You don't need Redis, a CDC pipeline or a
shared store; you need one `Publish(key)` call after each write.

## Guarantees

What coherent promises, and the limits of each promise:

- **An invalidation is never lost silently.** A consumer that falls behind is disconnected, not skipped.
  Every reconnect flushes the local cache before key-level events resume.
- **A load that overlaps an invalidation is not cached.** The caller still gets the value it loaded;
  the next read loads again.
- **Duplicate and out-of-order invalidations are harmless.** Eviction is idempotent.
- **While disconnected, a consumer can serve values up to TTL old.** Between the stream breaking and
  reconnecting, nothing can tell the consumer what changed. Set the TTL to the staleness you can
  tolerate during an outage.
- **Within a process, a read after an invalidation is applied misses.** Across processes, freshness is
  bounded by delivery latency, not linearizable. Don't use coherent for data where any stale read is a
  correctness bug, such as balances or inventory counts.

## How it works

```mermaid
flowchart LR
  subgraph owner["Owner service"]
    W["commit write"] --> P["Publish(key)"]
    P --> CM["ConnectionManager"]
  end
  CM -- "invalidate key" --> A
  CM -- "invalidate key" --> B
  CM -- "invalidate key" --> C
  subgraph fleet["Consumer fleet"]
    A["pod 1: local cache"]
    B["pod 2: local cache"]
    C["pod 3: local cache"]
  end
  A & B & C -. "miss: load from owner" .-> W
```

Every pod keeps its own in-memory cache and answers hits without a network call. When the owner
commits a change, it publishes the key once and every connected pod evicts its copy. The next read on
each pod loads the new value.

Three small interfaces, so each piece can be swapped:

| Interface | Role | Bundled |
|---|---|---|
| `Cache[K,V]` | storage | `MemCache` (LRU + TTL, zero deps); [Otter adapter](contrib/otter) |
| `InvalidationSource[K]` | stream of invalidations | `MemorySource` (in-process); [gRPC source](examples/grpc) |
| `Handler[K,V]` | applies invalidations to a cache | yes |

The [`server`](server) package has the owner side: `ConnectionManager` for fan-out to connected
consumers and `ReplayService` with `MemLog` for watermark replay. The
[`examples/grpc`](examples/grpc) module has a working owner and consumer over gRPC, with tests.

## Failure modes it handles

**A load racing an invalidation.** The naive version of this pattern caches a value that was already
out of date. coherent records every invalidation and refuses to cache a load that overlapped one.

```mermaid
sequenceDiagram
  participant R as Reader (pod 1)
  participant L as LoadingCache
  participant O as Owner
  R->>L: GetOrLoad(plan:42), miss
  L->>O: fetch plan:42
  O-->>O: reads v1, reply in flight
  Note over O: plan:42 changes to v2
  O->>L: invalidate plan:42
  Note over L: nothing cached yet, so the delete alone does nothing
  O-->>L: reply: v1
  alt naive cache
    L->>L: Set(plan:42, v1)
    Note over L: stale v1 served until TTL
  else coherent
    Note over L: invalidation seen during the load, so v1 is not cached
    L-->>R: v1, and the next read loads v2
  end
```

**A pod that falls behind.** If a pod can't keep up with invalidations, the owner disconnects it
rather than skipping events. The pod reconnects, flushes its cache and refills on demand.

```mermaid
sequenceDiagram
  participant O as Owner
  participant P as Pod (slow)
  O->>P: invalidate a, b, c ... buffer full
  O-xP: disconnect (never a silent skip)
  P->>O: reconnect
  P->>P: Clear() local cache
  O->>P: live invalidations resume
  Note over P: reads refill from the owner
```

## Install

```sh
go get github.com/sagarsinghdev/coherent
```

The core module has no dependencies outside the standard library. The gRPC transport and the Otter
backend are separate modules, so you only pull in what you use.

## Benchmarks

`MemCache` on an Apple M2 Pro, Go 1.26. Reproduce with `make bench`; methodology in [`bench/`](bench).

| Benchmark | Time/op | Allocs/op |
|---|---:|---:|
| `Get` hit, one goroutine | ~17.5 ns | 0 |
| `Set` | ~19 ns | 0 |
| `Get` hit, high parallel contention | ~154 ns | 0 |
| Invalidation applied in-process (publish to evicted) | ~4.9 µs | 2 |

`MemCache` uses one lock, so heavy multi-core read contention costs more than a lock-free cache. Swap
in the [Otter adapter](contrib/otter) for that; nothing above the storage layer changes.

## Status

`v0.x`: the API may still change before `v1.0.0`. Changes are in [CHANGELOG.md](CHANGELOG.md).

Next: a sharded `MemCache`, OpenTelemetry metrics (connection state, invalidations applied, loads
skipped), and moving the gRPC source out of `examples/` into an importable `transport/grpc` module.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Issues and PRs are welcome, especially failure-mode reports.

## License

[Apache-2.0](LICENSE).
