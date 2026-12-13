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
    WR[commit write] --> PUB["Publish(key)"]
    PUB --> CM[server.ConnectionManager]
    CM --> GS[gRPC stream]
  end
  subgraph consumer["Every consumer pod"]
    GS --> SRC[InvalidationSource]
    SRC --> H["Handler: Delete(key) / Clear()"]
    H --> LC[(LoadingCache)]
    APP["GetOrLoad(key)"] -->|hit| LC
    LC -.->|"miss: load from owner"| WR
  end
```

Three small interfaces, so each piece can be swapped:

| Interface | Role | Bundled |
|---|---|---|
| `Cache[K,V]` | storage | `MemCache` (LRU + TTL, zero deps); [Otter adapter](contrib/otter) |
| `InvalidationSource[K]` | stream of invalidations | `MemorySource` (in-process); [gRPC source](examples/grpc) |
| `Handler[K,V]` | applies invalidations to a cache | yes |

The [`server`](server) package has the owner side: `ConnectionManager` for fan-out to connected
consumers and `ReplayService` with `MemLog` for watermark replay. The
[`examples/grpc`](examples/grpc) module has a working owner and consumer over gRPC, with tests.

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
