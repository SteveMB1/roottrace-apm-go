# Changelog

All notable changes to the RootTrace APM wrapper for Go.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- The module path is now `github.com/byteaffinity/roottrace-apm-go`. The
  repository moved to the `byteaffinity` organization, and for Go the path in
  `go.mod` *is* the fetch URL, so the old path stops resolving. Update the
  import in your code and run `go mod tidy`; there are no API changes.
- `pkgPrefix`, which strips this wrapper's own frames out of captured stacks,
  follows the module path and changed with it.

## [0.3.0] - 2026-08-02

### Added

- **Security sink reporting**, so a spawn or a deserialization reached inside a
  request is filed against the request that reached it.
  - `ReportSink(tx, kind, target)` records that a dangerous call site ran.
    `WrapCmd(tx, cmd)` covers the common case and hands the command straight
    back, so an existing call site is instrumented by wrapping it rather than
    restructured around it.
  - **Explicit, unlike Python and Node.** Those runtimes let a library replace
    `subprocess.Popen` or `child_process.spawn` on the module object. Go
    resolves `os/exec` at compile time and offers no import hook; the
    alternatives are rewriting your build or `//go:linkname` into the standard
    library, and neither is a trade a dependency makes on your behalf.
  - **Only the executable is recorded, never argv.** An attacker's arguments
    are the exfiltration, and a wrapper that captured them would have moved the
    breach rather than reported it.
  - **Buffered to 100 and drops the newest.** A process being driven by an
    attacker outruns any flush interval, an unbounded buffer inside the victim
    is its own denial of service, and the first reports of a campaign are the
    ones worth keeping. The retry path is capped the same way, so a server that
    keeps failing cannot do what the cap exists to prevent.
  - Unknown kinds are rejected in-process rather than at ingest, where one bad
    kind would fail the whole batch and take honest events with it.
  - Shipped to `POST /api/apm/security-events` on its own, because a finding
    outlives the telemetry that produced it.

### Changed

- The module path is now `github.com/SteveMB1/roottrace-apm-go`, matching the
  repository that holds it. For Go the path in `go.mod` *is* the fetch URL, so
  the previous value would not have resolved. It also appears as `pkgPrefix`,
  which strips this wrapper's own frames out of captured stacks.

## [0.2.0] - 2026-07-30

### Added

- **Continuous profiling**, off until enabled from the RootTrace UI. The SDK
  polls `GET /api/apm/config` on the background loop and starts nothing on its
  own, so turning it off during the incident it is causing is a toggle rather
  than a redeploy. Deliberately not part of `Flush()`: a caller asking to flush
  wants its buffered metrics sent, not the process-wide CPU profiler restarted.
  - **Real CPU time from `runtime/pprof`**, uploaded as pprof bytes exactly as
    the runtime produced them. Go is the reason RootTrace accepts pprof at all,
    and there is no conversion step here to get wrong.
  - **A sampled heap profile too**, when enabled. The runtime keeps it
    continuously whether anyone reads it or not, so it is close to free, and it
    answers what a CPU profile cannot: what is still *holding* memory. Stored
    under its own profile type, never merged into a CPU flame graph.
  - **The sample rate is fixed at 100Hz.** `pprof.StartCPUProfile` calls
    `runtime.SetCPUProfileRate(100)` itself and the runtime refuses to change
    the rate while a profile is running. A rate configured in the UI is logged
    as inapplicable rather than silently ignored.
  - **Fails closed**, and clamps every bound independently of the server.
  - If another part of the process already holds the CPU profiler
    (`net/http/pprof`, a test harness, a competing agent), the SDK says so and
    carries on without profiling. There is one per process and it is not ours
    to take.
- `Apm.Profiling()`, `Apm.ProfilesURL()`, and `Apm.ConfigURL()`.

## [0.1.0] - 2026-07-15

First release. Implements apm/PROTOCOL.md, matching the Python, Node.js, and
Java wrappers.

### Added

- `Init(Config)` with environment-variable fallbacks (`ROOTTRACE_APM_SERVICE`,
  `ROOTTRACE_APM_TOKEN` / `ROOTTRACE_COLLECTOR_TOKEN`, `ROOTTRACE_API_URL`,
  `ROOTTRACE_APM_INTERVAL_SECONDS`), fail-fast validation of the service,
  token, and api url, and a background flush goroutine. `Close` stops it and
  sends a final flush.
- Counter, gauge, and timer instruments with tags. Timers report
  count/sum/min/max plus the shared duration histogram (`buckets`).
- Transactions and spans carried on `context.Context`, aggregated into
  `(name, type)` groups with success/failed counts, a histogram, and a
  span-type breakdown. The two slowest per flush ship as trace samples with
  their span trees and W3C trace ids.
- Error capture (`CaptureError`, and automatically from a non-nil error
  passed to `Transaction.End`), grouped by a fingerprint over the error type,
  culprit, and top stack frames, with stacks from `runtime.Callers`.
- `NewRoundTripper` for outbound calls: `traceparent` propagation,
  `http.client.duration` / `http.client.requests` metrics, and http spans.
- `Middleware` for inbound requests: traceparent adoption, low-cardinality
  transaction names, request context for trace samples, and failure marking on
  5xx or a panic (re-panicked unchanged).
- Go runtime metrics on every flush: `go.goroutines`, `go.heap.alloc_bytes`,
  `go.heap.sys_bytes`, `go.gc.collections`, `go.gc.pause_ms`, and
  `process.uptime_seconds`.
- Kubernetes context detection, explicit or in-cluster.
- Merge-back of unsent aggregates on a failed flush, honoring the buffer caps
  by dropping the oldest data, plus 4xx drop and 429 `Retry-After` backoff.

[0.3.0]: https://github.com/byteaffinity/roottrace-apm-go/releases/tag/v0.3.0
[0.2.0]: https://github.com/byteaffinity/roottrace-apm-go/releases/tag/v0.2.0
[0.1.0]: https://github.com/byteaffinity/roottrace-apm-go/releases/tag/v0.1.0
