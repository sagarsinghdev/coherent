# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-13

### Fixed
- **Stale value cached after an invalidation.** If an invalidation arrived while a `LoadingCache` load
  was in flight, the value read before the change was cached after it and served until TTL (forever
  with no TTL). `LoadingCache` now records invalidations and never caches a load that one overlapped.
  **Pass the `LoadingCache` itself to `NewHandler`** so it sees them.
- A panicking `Loader` no longer blocks every concurrent caller for that key forever; they get an error.
- One caller's cancelled context no longer fails every other caller sharing the same load. Each caller
  waits as long as its own context allows; the load is cancelled once all callers have gone.
- `server.ConnectionManager` no longer drops an event silently when a consumer's buffer is full. It
  disconnects that consumer, which reconnects and clears its cache.
- A consumer reconnecting with the same subscriber ID no longer has its new stream torn down by the old
  stream exiting late (which made two pods sharing an ID kick each other off indefinitely).
- `examples/grpc` reference server: concurrent `Publish` calls can no longer append and broadcast in
  different orders, which could make a consumer skip an event on replay.

### Changed
- **Breaking:** `ConnectionManager.Register` returns `(events, unregister)`; `Deregister(id)` is removed.
  `Dropped()` is replaced by `Disconnected()`.
- **Breaking (examples/grpc):** `refserver.Server.Dropped` is replaced by `Disconnected`. A replaced or
  lagging subscription now ends with gRPC `Unavailable` instead of a clean EOF.
- **Minimum Go version is now 1.26** (was 1.24) for all three modules. Go 1.24 and 1.25 no longer get
  security fixes, and current gRPC needs 1.26. Build with Go 1.26.12 / 1.27.5 or later to pick up the
  December 2026 standard-library security fixes.

### Security
- `examples/grpc` now requires `google.golang.org/grpc` v1.86.0, past the fix for CVE-2026-84304
  (GO-2026-6348, HTTP/2 heap exhaustion, fixed in v1.83.1). The core module has no dependencies and
  does not import gRPC.
- CI now runs `govulncheck` on every module.

## [0.2.0]

Replay on reconnect now works out of the box.

### Added
- `server.MemLog`: a bounded, zero-dependency in-memory event log that implements the source side of
  replay (a `RecordReader` with real retention and retention-gap detection). Makes watermark replay
  work without any external log — swap it for a durable-log-backed `RecordReader` (e.g. Kafka) when you
  need cross-restart retention.
- `examples/grpc` reference server now performs the full `register → replay(from watermark) → drain →
  live` sequence, backed by `MemLog`. End-to-end tests cover replay of missed events and the
  retention-gap cache-clear.
- Core test for graceful degradation: reads are still served from cache after the invalidation source
  goes away.

### Changed
- **Breaking (examples/grpc):** `refserver.New` now takes `(bufSize, retention int)` — the second
  argument is the replay-log capacity.

## [0.1.0]

First public release.

### Added
- Core interfaces: `Cache[K,V]`, `InvalidationSource[K]`, and `Handler[K,V]`.
- `MemCache`: bundled zero-dependency LRU cache with optional TTL and a Caffeine-style
  `RemovalListener` (`RemovalCause`: explicit / replaced / expired / size).
- `LoadingCache` with read-through loading and singleflight cache-stampede protection.
- `MemorySource`: in-process invalidation source for tests and single-binary usage.
- `server.ConnectionManager`: non-blocking broadcast registry for owner-side fan-out.
- `server.ReplayService`: watermark-based replay with retention-gap detection.
- **gRPC streaming transport** (`examples/grpc`, separate module): a reusable `grpcsource.Source`
  implementing `InvalidationSource` (reconnect with backoff, watermark resume, clear-on-reconnect,
  generic `KeyDecoder`), generated protobuf/gRPC code, a `refserver` reference owner server, and an
  end-to-end example over an in-process connection.
- **Otter backend adapter** (`contrib/otter`, separate module): `otteradapter.Cache`, an Otter v2
  implementation of `Cache[K,V]` for lock-free, high-concurrency storage.
- Reproducible benchmarks and methodology in [`bench/`](bench): local hit cost and end-to-end
  invalidation apply latency.
- Runnable `Example` tests for the package wiring, `LoadingCache`, and `MemCache` removal listeners.
- GitHub Actions CI: build + `go vet` + `-race` tests + `golangci-lint`, matrixed across the core and
  optional modules and two Go versions.

### Notes
- The core module (`github.com/sagarsinghdev/coherent`) is standard-library only. Optional transports
  and backends live in separate modules so they never add weight to the core.
- Pre-1.0: the public API may change. Breaking changes will be called out here.
