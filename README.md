# RootTrace APM for Go

Aggregates counters, gauges, timers, transactions, errors, and trace samples
in memory and posts one ingest payload per flush interval to the RootTrace
API. Standard library only: no dependencies.

The wire contract is [apm/PROTOCOL.md](../PROTOCOL.md); this wrapper is
behaviorally identical to the Python, Node.js, and Java ones.

Source: [byteaffinity/roottrace-apm-go](https://github.com/byteaffinity/roottrace-apm-go).

> **Source-only preview.** The repository exists, but no module tag has been
> published, so the proxy has nothing to serve. Evaluate the `apm/go` tree from
> a pinned RootTrace source release with a local `replace` directive, and do
> not fetch `github.com/byteaffinity/roottrace-apm-go` from a module proxy until a
> release is announced.

```sh
go mod edit -replace github.com/byteaffinity/roottrace-apm-go=/path/to/roottrace/apm/go
go get github.com/byteaffinity/roottrace-apm-go
```

## Init

```go
import roottrace "github.com/byteaffinity/roottrace-apm-go"

apm, err := roottrace.Init(roottrace.Config{
    Service:        "checkout-api",
    Token:          os.Getenv("ROOTTRACE_APM_TOKEN"),
    ServiceVersion: os.Getenv("APP_VERSION"),
})
if err != nil {
    log.Fatal(err)
}
defer apm.Close()
```

Every field falls back to an environment variable, so a deploy can configure
the wrapper without touching code:

| `Config` field   | Environment variable                                        | Default                        |
| ---------------- | ----------------------------------------------------------- | ------------------------------ |
| `Service`        | `ROOTTRACE_APM_SERVICE`                                      | required                       |
| `Token`          | `ROOTTRACE_APM_TOKEN`, then `ROOTTRACE_COLLECTOR_TOKEN`      | required                       |
| `APIURL`         | `ROOTTRACE_API_URL`                                          | `https://api.roottrace.io/api` |
| `Interval`       | `ROOTTRACE_APM_INTERVAL_SECONDS`                             | 30s (clamped to 5s–3600s)      |
| `ServiceVersion` | `ROOTTRACE_APM_SERVICE_VERSION`                              | unset                          |
| `Deployment`     | `ROOTTRACE_APM_DEPLOYMENT`                                   | auto-detected in Kubernetes    |
| `Namespace`      | `ROOTTRACE_APM_NAMESPACE`                                    | auto-detected in Kubernetes    |

There is no environment setting: the collector token (`rtc_...`) is scoped to
one RootTrace environment and carries it.

> **Self-hosted:** that default is RootTrace Cloud. Point it at your own
> deployment's `/api` base (or set `ROOTTRACE_API_URL` in the service's
> environment) so telemetry never leaves your network.

`Init` fails fast on misconfiguration: a missing service or token, or a
non-http(s) API URL. It returns an error for nothing else. After it returns,
instrumentation never panics into your application; failures are logged to
stderr and the work continues uninstrumented. `apm.APIURL()` and
`apm.IngestURL()` report the resolved values for diagnostics.

`Close` stops the flush loop and sends a final flush. It is idempotent.

## HTTP middleware

```go
http.ListenAndServe(":8080", apm.Middleware(mux))
```

Each request becomes a transaction named `<METHOD> <path>`, with numeric,
uuid, and long-hex path segments collapsed to `:id`. `GET /orders/42` reports
as `GET /orders/:id`, so the name stays low cardinality. The middleware:

- adopts an incoming W3C `traceparent`, so one distributed request shares a
  trace id across services;
- attaches the request context (method, full path with query, status,
  client/remote IP, user agent) for trace samples;
- records `http.request.duration` (timer) and `http.requests` (counter),
  tagged `{method, status}`;
- marks the transaction failed on a 5xx response;
- captures a panic as an error, marks the transaction failed, and re-panics
  unchanged so your own recovery still runs.

The handler's `r.Context()` carries the transaction. Pass it down: spans and
outbound calls attach to whatever transaction their context holds.

## Outbound calls

```go
client := &http.Client{Transport: apm.NewRoundTripper(nil)}

req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://payments.internal:8443/charge", nil)
resp, err := client.Do(req)
```

`nil` means `http.DefaultTransport`; pass your own to wrap it. Every call
reports `http.client.duration` (timer, ms) and `http.client.requests`
(counter), both tagged `{destination: "host:port", status: "2xx"}`. The status
is `error` when the call fails without a response. The `destination` tag is
host:port only, never the path.

Inside a transaction the call also becomes a span of type `http` with the
destination as subtype, and carries a `traceparent` header to the next
service. Both need the transaction's context on the request, which is what
`http.NewRequestWithContext` is for.

The duration is the round trip up to the response headers, not the read of the
response body: that is where Go hands control back to the caller. Reading a
large body is your handler's time, not the dependency's.

## Transactions and spans

Work outside an HTTP request (a job, a consumer, a scheduled task) gets its
own transaction:

```go
ctx, tx := apm.StartTransaction(ctx, "process orders", "task")
var err error
defer func() { tx.End(err) }()

span := apm.StartSpan(ctx, "SELECT orders", "db", "postgresql")
rows, err := db.QueryContext(ctx, "SELECT ...")
span.End()
```

`End(nil)` records a success; `End(err)` with a non-nil error marks the
transaction failed *and* captures the error. `tx.Fail()` marks it failed
without an error. Spans need the context `StartTransaction` returned. Without
an active transaction, `StartSpan` returns a no-op span.

Completed transactions fold into per-`(name, type)` groups with their
success/failed counts, a duration histogram, and a span-type breakdown of
where the time went. The two slowest per flush also ship as trace samples
with their full span trees, which is what the dashboard's waterfall renders.

`tx.SetHTTP(roottrace.HTTPInfo{...})` sets the request context by hand for
custom instrumentation; `tx.TraceID()` is the trace id, handy in log lines.

## Errors

```go
apm.CaptureError(ctx, err)
```

Errors are grouped by fingerprint (the first 16 hex of SHA-256 over the error
type, culprit, and top 5 stack frames), so the same failure aggregates across
restarts. `CaptureError` records a handled error without marking the
transaction failed; a non-nil error passed to `End`, or a panic through
`Middleware`, does both.

Go errors carry no stack of their own, so the reported stack is the one at the
capture site. Capture close to where the error arose.

## Custom metrics

```go
orders := apm.Counter("orders.processed", map[string]string{"region": "eu"})
orders.Inc()

queue := apm.Gauge("queue.depth", nil)
queue.Set(float64(len(jobs)))

timer := apm.Timer("orders.process", nil)
defer timer.Start()()   // records the elapsed time on return
timer.Record(elapsed)   // or record a duration you measured yourself
```

Metric names are dynamic: any dotted name works, and the dashboard discovers
it from the data. Tags must be low cardinality (endpoint names or queue names,
never user ids); at most 8 keys, and at most 200 distinct `(name, tags)`
series per flush. Timers report count/sum/min/max plus a duration histogram.
Gauges and counters take an optional display unit via
`.WithUnit("bytes")`.

`errors.count` is reserved for server-side error rollups and is dropped with a
warning if you record it.

## Runtime metrics

Reported automatically on every flush, alongside your own:

| Metric                    | Kind             |
| ------------------------- | ---------------- |
| `go.goroutines`           | gauge            |
| `go.heap.alloc_bytes`     | gauge (bytes)    |
| `go.heap.sys_bytes`       | gauge (bytes)    |
| `go.gc.collections`       | counter (delta)  |
| `go.gc.pause_ms`          | counter (delta)  |
| `process.uptime_seconds`  | gauge (s)        |

## Kubernetes

In-cluster, the wrapper reports its workload identity so the dashboard can
filter and sort by deployment. Detection, in order of precedence:

1. `Config.Deployment` / `Config.Namespace`, or the `ROOTTRACE_APM_DEPLOYMENT`
   / `ROOTTRACE_APM_NAMESPACE` env vars. Set them from the Downward API for
   exact values.
2. Auto-detection, only when `KUBERNETES_SERVICE_HOST` is set: the pod is the
   hostname, the namespace comes from the service account's `namespace` file,
   and the deployment is derived from the pod name
   (`checkout-api-7d9f8b6c5d-x2k4p` → `checkout-api`; a StatefulSet's
   `checkout-0` → `checkout`). Names matching neither pattern are sent as-is.

Outside Kubernetes nothing is sent. `apm.Deployment()` and `apm.Namespace()`
report what was resolved.

## Continuous profiling

Nothing to configure here, deliberately. Profiling is turned on per service in
the RootTrace UI (**Profiling → Settings**); this SDK polls
`GET /api/apm/config` on its background loop and starts nothing on its own.
That means turning profiling *off* during the incident it is causing is a
toggle rather than a redeploy.

When enabled the SDK runs `runtime/pprof` and uploads the bytes unchanged. Go
is the reason RootTrace accepts pprof at all, so there is no conversion step
here to get wrong. A sampled **heap** profile ships alongside the CPU one when
the UI asks for it; the runtime keeps that profile continuously whether anyone
reads it or not, so it is close to free, and it answers what a CPU profile
cannot: what is still *holding* memory.

Four properties worth knowing:

- **The sample rate is fixed at 100Hz.** `pprof.StartCPUProfile` calls
  `runtime.SetCPUProfileRate(100)` itself, and the runtime refuses to change
  the rate while a profile is running. A rate set in the UI does not apply to
  Go, and the SDK logs that once rather than pretending otherwise.
- **Fails closed.** If the config cannot be fetched, profiling does not start.
- **Bounds are clamped here as well as on the server**, so a compromised or
  spoofed control plane cannot drive this SDK outside its own limits.
- **There is one CPU profiler per process and it is not ours to take.** If
  `net/http/pprof`, a test harness, or another agent already holds it, the SDK
  says so and carries on without profiling.

`Apm.Profiling()` reports whether it is currently running.

## Reliability

One goroutine flushes on the interval. When a send fails, unsent aggregates
merge back into the live buffer so counter deltas and timer stats survive,
dropping the oldest data if the merged buffer would exceed a cap. A 4xx means
the payload will never be accepted, so it is dropped; a 429 pauses flushes for
its `Retry-After`. The wrapper's own flush traffic is never instrumented.

## Releasing

Go modules have no registry to upload to: the module proxy
(`proxy.golang.org`) serves whatever a semver git tag points at, so
**publishing is tagging**. `scripts/release_sdks.sh go` syncs this directory
to the standalone `roottrace-apm-go` repo and pushes a `v<version>` tag; the
version is read from the top entry of [CHANGELOG.md](CHANGELOG.md). There is no
publish workflow to run: once the tag is on the default branch, the module is
released.

To make the proxy and `pkg.go.dev` cache the new version immediately, prime it
once after tagging (any machine with Go):

```sh
GOPROXY=proxy.golang.org go list -m \
  github.com/byteaffinity/roottrace-apm-go@vREPLACE_WITH_VERSION
```

Notes:

- The module path (`module github.com/byteaffinity/roottrace-apm-go` in
  [go.mod](go.mod)) is fixed; the tag must live in a repo served at that path.
- Tags are immutable on the proxy: a released version can never be re-cut.
  Bump the CHANGELOG to a new version and tag again.
- `v2` and beyond need a `/v2` module-path suffix; stay on `v0`/`v1` until then.

## License

Apache 2.0. See [LICENSE](LICENSE).
