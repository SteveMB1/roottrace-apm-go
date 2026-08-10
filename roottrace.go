// Package roottrace is the RootTrace APM wrapper for Go.
//
// It aggregates counters, gauges, timers, transactions, errors, and trace
// samples in memory and posts one ingest payload per flush interval to the
// RootTrace API. Standard library only.
//
// Instrumentation never panics into the host application. The one deliberate
// exception is misconfiguration, which Init reports as an error.
package roottrace

import (
	"bytes"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Version is the wrapper version reported in the ingest payload and the
// User-Agent header.
const Version = "0.3.0"

// DefaultAPIURL is the RootTrace API base URL used when neither Config.APIURL
// nor ROOTTRACE_API_URL is set.
const DefaultAPIURL = "https://api.roottrace.io/api"

// Wire and buffer limits, all from apm/PROTOCOL.md.
const (
	maxUserEntries          = 200 // distinct (name, tags) series per flush
	maxTagKeys              = 8
	maxNameLength           = 200
	maxServiceLength        = 160
	maxServiceVersionLength = 64
	maxTxGroups             = 250 // transaction groups per flush
	maxTxBreakdownRows      = 40  // span-breakdown rows per transaction group
	maxTxTypeLength         = 40
	maxSubtypeLength        = 200
	maxErrors               = 50 // distinct error fingerprints per flush
	maxMessageLength        = 1000
	maxCulpritLength        = 300
	maxStackFrames          = 50
	maxErrorTypeLength      = 200
	maxFrameFuncLength      = 300
	maxFrameFileLength      = 1024
	maxTraceSamples         = 2   // slowest transactions kept per flush
	maxSampleSpans          = 100 // spans kept on one trace sample
	maxHTTPPathLength       = 1024
	maxHTTPUserAgentLength  = 300
	maxHTTPIPLength         = 64 // fits IPv6 with a zone id
	maxBucketIndex          = 127
	maxK8sNameLength        = 253 // DNS-1123 cap on Kubernetes names

	// reservedMetricName is folded server-side from error rollups; user
	// metrics with this name are skipped at ingest.
	reservedMetricName = "errors.count"

	k8sNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	minInterval     = 5 * time.Second
	maxInterval     = 3600 * time.Second
	defaultInterval = 30 * time.Second
	sendTimeout     = 10 * time.Second
)

// pkgPrefix identifies this wrapper's own stack frames so they can be
// stripped from captured stacks.
const pkgPrefix = "github.com/byteaffinity/roottrace-apm-go."

var logger = log.New(os.Stderr, "roottrace-apm: ", log.LstdFlags)

func logf(format string, args ...interface{}) {
	logger.Printf(format, args...)
}

// recoverAndLog keeps instrumentation failures inside the wrapper: a panic in
// our own code must never reach the host application. Use it as
// `defer recoverAndLog("what failed")`.
func recoverAndLog(what string) {
	if r := recover(); r != nil {
		logf("%s failed: %v", what, r)
	}
}

// Config configures Init. Every field has an environment-variable fallback;
// explicit values win.
//
// There is no environment setting: the collector token is scoped to one
// RootTrace environment and carries it.
type Config struct {
	// Service names the application, 1-160 chars. Required.
	// Falls back to ROOTTRACE_APM_SERVICE.
	Service string

	// Token is the environment-scoped collector token (rtc_...). Required.
	// Falls back to ROOTTRACE_APM_TOKEN, then ROOTTRACE_COLLECTOR_TOKEN.
	Token string

	// APIURL is the RootTrace API base URL; the flush target is
	// <APIURL>/apm/ingest. Must be http or https.
	// Falls back to ROOTTRACE_API_URL, then DefaultAPIURL.
	APIURL string

	// Interval between flushes. Falls back to ROOTTRACE_APM_INTERVAL_SECONDS,
	// then 30s. Rounded to whole seconds and clamped to the server's 5s-3600s
	// range.
	Interval time.Duration

	// ServiceVersion is the deployed version of the app, <=64 chars. Setting
	// it turns on the dashboard's deploy markers and regression checks.
	ServiceVersion string

	// Deployment and Namespace override Kubernetes detection. They fall back
	// to ROOTTRACE_APM_DEPLOYMENT and ROOTTRACE_APM_NAMESPACE, then to
	// in-cluster auto-detection.
	Deployment string
	Namespace  string
}

// Apm is one configured wrapper: the aggregation buffers plus the background
// flush loop. Init returns one; all its methods are safe for concurrent use.
type Apm struct {
	service        string
	token          string
	apiURL         string
	interval       time.Duration
	serviceVersion string
	hostname       string
	kubernetes     *k8sContext

	// mu guards the aggregation buffers and the seq counter.
	mu           sync.Mutex
	buffer       map[string]*metricEntry
	txBuffer     map[string]*txGroup
	errorBuffer  map[string]*errorEntry
	traceSamples []*traceSample
	seq          uint64

	// warnMu guards warned on its own, so a throttled warning can be logged
	// from code already holding mu.
	warnMu sync.Mutex
	warned map[string]bool

	// flushMu serializes flushes: two at once would race the GC baselines.
	flushMu sync.Mutex
	retryAt time.Time

	client *http.Client
	stop   chan struct{}
	done   chan struct{}
	once   sync.Once

	started     time.Time
	lastNumGC   uint32
	lastPauseNs uint64

	// profileMu guards the profiler state on its own: the CPU profiler is a
	// single process-wide toggle and its lifecycle is independent of the
	// metric buffers.
	profileMu           sync.Mutex
	profiling           bool
	profileBuf          *bytes.Buffer
	profileConfig       profileSettings
	profileConfigAt     time.Time
	lastProfileUploadAt time.Time
}

// Init validates the configuration, starts the background flush loop, and
// returns the wrapper. It fails fast on misconfiguration — a missing service
// or token, or a non-http(s) API URL — and never fails for any other reason.
//
// Call Close on the returned *Apm at shutdown for a final flush.
func Init(cfg Config) (*Apm, error) {
	service := firstNonEmpty(strings.TrimSpace(cfg.Service), env("ROOTTRACE_APM_SERVICE"))
	token := firstNonEmpty(strings.TrimSpace(cfg.Token), env("ROOTTRACE_APM_TOKEN"), env("ROOTTRACE_COLLECTOR_TOKEN"))
	apiURL := firstNonEmpty(strings.TrimSpace(cfg.APIURL), env("ROOTTRACE_API_URL"), DefaultAPIURL)

	if service == "" {
		return nil, errors.New("roottrace: needs a service name: set Config.Service or ROOTTRACE_APM_SERVICE")
	}
	if token == "" {
		return nil, errors.New("roottrace: needs a collector token: set Config.Token or ROOTTRACE_APM_TOKEN (or ROOTTRACE_COLLECTOR_TOKEN)")
	}
	parsed, err := url.Parse(apiURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("roottrace: needs an http(s) api url, got %q: set Config.APIURL or ROOTTRACE_API_URL", apiURL)
	}
	if len(service) > maxServiceLength {
		logf("service name longer than %d chars; truncating", maxServiceLength)
		service = clip(service, maxServiceLength)
	}
	serviceVersion := firstNonEmpty(strings.TrimSpace(cfg.ServiceVersion), env("ROOTTRACE_APM_SERVICE_VERSION"))
	if len(serviceVersion) > maxServiceVersionLength {
		logf("service version longer than %d chars; truncating", maxServiceVersionLength)
		serviceVersion = clip(serviceVersion, maxServiceVersionLength)
	}

	interval := resolveInterval(cfg.Interval)

	hostname, hostErr := os.Hostname()
	if hostErr != nil || strings.TrimSpace(hostname) == "" {
		logf("could not read the hostname (%v); reporting as \"unknown\"", hostErr)
		hostname = "unknown"
	}

	a := &Apm{
		service:        service,
		token:          token,
		apiURL:         strings.TrimRight(apiURL, "/"),
		interval:       interval,
		serviceVersion: serviceVersion,
		hostname:       hostname,
		buffer:         make(map[string]*metricEntry),
		txBuffer:       make(map[string]*txGroup),
		errorBuffer:    make(map[string]*errorEntry),
		warned:         make(map[string]bool),
		client:         &http.Client{Timeout: sendTimeout},
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
		started:        time.Now(),
	}
	a.kubernetes = detectKubernetes(hostname, cfg.Deployment, cfg.Namespace)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	a.lastNumGC = ms.NumGC
	a.lastPauseNs = ms.PauseTotalNs

	go a.loop()
	return a, nil
}

// resolveInterval applies the env fallback, rounds to whole seconds (the wire
// field is an integer), and clamps to the range the server accepts.
func resolveInterval(configured time.Duration) time.Duration {
	interval := configured
	if interval <= 0 {
		interval = defaultInterval
		if raw := env("ROOTTRACE_APM_INTERVAL_SECONDS"); raw != "" {
			seconds, err := strconv.ParseFloat(raw, 64)
			if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
				logf("invalid ROOTTRACE_APM_INTERVAL_SECONDS %q; using %s", raw, defaultInterval)
			} else {
				interval = time.Duration(seconds * float64(time.Second))
			}
		}
	}
	rounded := time.Duration(math.Round(interval.Seconds())) * time.Second
	clamped := rounded
	if clamped < minInterval {
		clamped = minInterval
	}
	if clamped > maxInterval {
		clamped = maxInterval
	}
	if clamped != rounded {
		logf("interval %s outside the server's %s-%s range; using %s", rounded, minInterval, maxInterval, clamped)
	}
	return clamped
}

// APIURL is the resolved RootTrace API base URL. Read-only, for diagnostics.
func (a *Apm) APIURL() string { return a.apiURL }

// IngestURL is the full flush target, <APIURL>/apm/ingest. Read-only.
func (a *Apm) IngestURL() string { return a.apiURL + "/apm/ingest" }

// Deployment is the resolved Kubernetes deployment name, or "" outside a
// cluster. Read-only.
func (a *Apm) Deployment() string {
	if a == nil || a.kubernetes == nil {
		return ""
	}
	return a.kubernetes.Deployment
}

// Namespace is the resolved Kubernetes namespace, or "" outside a cluster.
// Read-only.
func (a *Apm) Namespace() string {
	if a == nil || a.kubernetes == nil {
		return ""
	}
	return a.kubernetes.Namespace
}

// Interval is the resolved flush interval. Read-only.
func (a *Apm) Interval() time.Duration { return a.interval }

func (a *Apm) loop() {
	defer close(a.done)
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-ticker.C:
			// Config first, so a profile just switched on in the UI starts
			// before this tick's upload rather than after it. Deliberately
			// not inside Flush: a caller asking to flush wants its buffered
			// metrics sent, not the process-wide CPU profiler restarted.
			a.refreshProfileConfig()
			a.Flush()
			a.flushProfile()
		}
	}
}

// warnThrottled logs at most one warning per key per flush interval; Flush
// clears the set.
func (a *Apm) warnThrottled(key, format string, args ...interface{}) {
	if a == nil {
		return
	}
	a.warnMu.Lock()
	if a.warned[key] {
		a.warnMu.Unlock()
		return
	}
	a.warned[key] = true
	a.warnMu.Unlock()
	logf(format, args...)
}

// Flush sends everything aggregated so far, synchronously. The background
// loop calls it once per interval; call it directly to force a send. Never
// panics.
func (a *Apm) Flush() {
	if a == nil {
		return
	}
	defer recoverAndLog("flush")
	a.flushMu.Lock()
	defer a.flushMu.Unlock()

	if time.Now().Before(a.retryAt) {
		return // paused behind a 429 Retry-After
	}

	a.mu.Lock()
	snapshot := a.buffer
	a.buffer = make(map[string]*metricEntry)
	txSnapshot := a.txBuffer
	a.txBuffer = make(map[string]*txGroup)
	errSnapshot := a.errorBuffer
	a.errorBuffer = make(map[string]*errorEntry)
	traceSnapshot := a.traceSamples
	a.traceSamples = nil
	a.mu.Unlock()

	a.warnMu.Lock()
	a.warned = make(map[string]bool)
	a.warnMu.Unlock()

	// Runtime metrics go straight into the drained snapshot: a full live
	// buffer can never starve them, and they don't count against the cap.
	a.recordRuntime(snapshot)

	// Sink reports ship on their own endpoint, before the early return below:
	// a flush with nothing but security events still has to deliver them.
	a.flushSecurityEvents()

	if len(snapshot) == 0 && len(txSnapshot) == 0 && len(errSnapshot) == 0 && len(traceSnapshot) == 0 {
		return
	}

	p := a.buildPayload(snapshot, txSnapshot, errSnapshot, traceSnapshot)
	err := a.send(p)
	if err == nil {
		return
	}

	var status *statusError
	switch {
	case errors.Is(err, errUnserializable):
		logf("dropping %d unserializable metric entries: %v", len(p.Metrics), err)
	case errors.As(err, &status) && status.code == 429:
		delay := a.interval
		if status.retryAfter != "" {
			if seconds, parseErr := strconv.Atoi(strings.TrimSpace(status.retryAfter)); parseErr == nil {
				if seconds < 1 {
					seconds = 1
				}
				delay = time.Duration(seconds) * time.Second
			} else {
				logf("unparseable Retry-After %q; retrying in %s", status.retryAfter, delay)
			}
		}
		a.retryAt = time.Now().Add(delay)
		logf("rate limited (HTTP 429); pausing flushes for %s", delay)
		a.mergeBack(snapshot, txSnapshot, errSnapshot, traceSnapshot)
	case errors.As(err, &status) && status.code >= 400 && status.code < 500:
		// The API rejected the payload; resending it would fail forever.
		logf("dropping %d metric entries rejected by the API: %v", len(p.Metrics), err)
	default:
		logf("flush of %d metric entries failed: %v", len(p.Metrics), err)
		a.mergeBack(snapshot, txSnapshot, errSnapshot, traceSnapshot)
	}
}

// Close stops the flush loop and sends one final flush. It is idempotent and
// safe to call from a defer in main.
func (a *Apm) Close() error {
	if a == nil {
		return nil
	}
	a.once.Do(func() {
		close(a.stop)
		<-a.done
		a.stopCPUProfile(true)
		a.Flush()

		a.flushMu.Lock()
		rateLimited := time.Now().Before(a.retryAt)
		a.flushMu.Unlock()
		if rateLimited {
			// The final flush was a no-op behind the 429 deadline.
			a.mu.Lock()
			abandoned := len(a.buffer)
			a.mu.Unlock()
			if abandoned > 0 {
				logf("shutting down while rate limited; abandoning %d unsent metric entries", abandoned)
			}
		}
	})
	return nil
}

// -- payload ---------------------------------------------------------------

type runtimeInfo struct {
	LanguageVersion string `json:"language_version"`
	PID             int    `json:"pid"`
	WrapperVersion  string `json:"wrapper_version"`
}

type k8sContext struct {
	Deployment string `json:"deployment,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Pod        string `json:"pod,omitempty"`
}

type payload struct {
	Service         string         `json:"service"`
	ServiceVersion  string         `json:"service_version,omitempty"`
	Language        string         `json:"language"`
	Hostname        string         `json:"hostname"`
	Runtime         runtimeInfo    `json:"runtime"`
	Kubernetes      *k8sContext    `json:"kubernetes,omitempty"`
	IntervalSeconds int            `json:"interval_seconds"`
	Metrics         []metricWire   `json:"metrics"`
	Transactions    []txWire       `json:"transactions,omitempty"`
	Errors          []*errorEntry  `json:"errors,omitempty"`
	TraceSamples    []*traceSample `json:"trace_samples,omitempty"`
}

func (a *Apm) buildPayload(snapshot map[string]*metricEntry, txSnapshot map[string]*txGroup,
	errSnapshot map[string]*errorEntry, traceSnapshot []*traceSample) *payload {

	metrics := make([]metricWire, 0, len(snapshot))
	for _, e := range snapshot {
		entry := e // the wire struct points into this entry
		m := metricWire{Name: entry.name, Kind: entry.kind, Unit: entry.unit, Tags: entry.tags}
		switch entry.kind {
		case kindCounter:
			m.Count = &entry.count
			m.Sum = &entry.sum
		case kindTimer:
			m.Count = &entry.count
			m.Sum = &entry.sum
			m.Min = &entry.min
			m.Max = &entry.max
			m.Buckets = wireBuckets(entry.buckets)
		default:
			m.Value = &entry.value
		}
		metrics = append(metrics, m)
	}

	p := &payload{
		Service:        a.service,
		ServiceVersion: a.serviceVersion,
		Language:       "go",
		Hostname:       a.hostname,
		Runtime: runtimeInfo{
			LanguageVersion: strings.TrimPrefix(runtime.Version(), "go"),
			PID:             os.Getpid(),
			WrapperVersion:  Version,
		},
		Kubernetes:      a.kubernetes,
		IntervalSeconds: int(a.interval / time.Second),
		Metrics:         metrics,
	}

	for _, group := range txSnapshot {
		entry := txWire{
			Name:    group.name,
			Type:    group.txType,
			Count:   group.count,
			Sum:     group.sum,
			Min:     group.min,
			Max:     group.max,
			Success: group.success,
			Failed:  group.failed,
			Buckets: wireBuckets(group.buckets),
		}
		if len(group.spans) > 0 {
			rows := make([]spanRowWire, 0, len(group.spans))
			for _, row := range group.spans {
				rows = append(rows, spanRowWire{
					Type:    row.spanType,
					Subtype: row.subtype,
					Count:   row.count,
					Sum:     row.sum,
				})
			}
			entry.Spans = rows
		}
		p.Transactions = append(p.Transactions, entry)
	}

	for _, e := range errSnapshot {
		p.Errors = append(p.Errors, e)
	}

	if len(traceSnapshot) > 0 {
		samples := make([]*traceSample, len(traceSnapshot))
		copy(samples, traceSnapshot)
		sort.Slice(samples, func(i, j int) bool { return samples[i].DurationMs > samples[j].DurationMs })
		p.TraceSamples = samples
	}
	return p
}

// -- sending ---------------------------------------------------------------

var errUnserializable = errors.New("payload could not be serialized")

// statusError is a non-2xx response from the ingest endpoint.
type statusError struct {
	code       int
	detail     string
	retryAfter string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("RootTrace API returned HTTP %d: %s", e.code, e.detail)
}

func (a *Apm) send(p *payload) error {
	body, err := json.Marshal(p)
	if err != nil {
		// Retrying an unserializable payload can never succeed.
		return fmt.Errorf("%w: %v", errUnserializable, err)
	}
	req, err := http.NewRequest(http.MethodPost, a.IngestURL(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Collector "+a.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "roottrace_apm-go/"+Version)

	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	io.Copy(io.Discard, resp.Body) // drain so the connection can be reused
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &statusError{
			code:       resp.StatusCode,
			detail:     string(detail),
			retryAfter: resp.Header.Get("Retry-After"),
		}
	}
	return nil
}

// -- merge-back ------------------------------------------------------------

// seqed is anything carrying the creation order used to drop the oldest data
// first when a buffer is at its cap.
type seqed interface {
	seqNo() uint64
}

// keysNewestFirst orders a buffer's keys newest first, so callers that fill a
// capped buffer drop the oldest entries.
func keysNewestFirst[T seqed](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return m[keys[i]].seqNo() > m[keys[j]].seqNo() })
	return keys
}

// mergeBack folds unsent aggregates into whatever accumulated meanwhile, so
// counter deltas and timer stats survive a failed flush. The live buffer is
// newer: gauges keep the live value, and the snapshot loses ties for space at
// the caps. Guarded — the failure path must not panic.
func (a *Apm) mergeBack(snapshot map[string]*metricEntry, txSnapshot map[string]*txGroup,
	errSnapshot map[string]*errorEntry, traceSnapshot []*traceSample) {

	defer recoverAndLog("merge-back of unsent entries")
	dropped := 0

	a.mu.Lock()
	defer a.mu.Unlock()

	for _, key := range keysNewestFirst(snapshot) {
		old := snapshot[key]
		entry := a.buffer[key]
		if entry == nil {
			if len(a.buffer) >= maxUserEntries {
				dropped++
				continue
			}
			a.buffer[key] = old
			continue
		}
		if entry.kind != old.kind {
			a.warnThrottled("merge-kind:"+key,
				"metric %q changed kind from %s to %s mid-flush; dropping unsent %s data",
				old.name, old.kind, entry.kind, old.kind)
			continue
		}
		switch old.kind {
		case kindCounter:
			entry.count += old.count
			entry.sum += old.sum
		case kindTimer:
			entry.count += old.count
			entry.sum += old.sum
			entry.min = math.Min(entry.min, old.min)
			entry.max = math.Max(entry.max, old.max)
			entry.buckets = addBuckets(entry.buckets, old.buckets)
		}
		// gauge: the live value is newer; there is nothing to merge.
	}

	for _, key := range keysNewestFirst(txSnapshot) {
		old := txSnapshot[key]
		group := a.txBuffer[key]
		if group == nil {
			if len(a.txBuffer) >= maxTxGroups {
				dropped++
				continue
			}
			a.txBuffer[key] = old
			continue
		}
		group.count += old.count
		group.sum += old.sum
		group.min = math.Min(group.min, old.min)
		group.max = math.Max(group.max, old.max)
		group.success += old.success
		group.failed += old.failed
		group.buckets = addBuckets(group.buckets, old.buckets)
		for spanKey, row := range old.spans {
			existing := group.spans[spanKey]
			if existing == nil {
				if len(group.spans) >= maxTxBreakdownRows {
					continue
				}
				group.spans[spanKey] = row
				continue
			}
			existing.count += row.count
			existing.sum += row.sum
		}
	}

	for _, key := range keysNewestFirst(errSnapshot) {
		old := errSnapshot[key]
		entry := a.errorBuffer[key]
		if entry == nil {
			if len(a.errorBuffer) >= maxErrors {
				dropped++
				continue
			}
			a.errorBuffer[key] = old
			continue
		}
		entry.Count += old.Count // the live entry is newer; keep its message and stack
	}

	if len(traceSnapshot) > 0 {
		combined := append(a.traceSamples, traceSnapshot...)
		sort.Slice(combined, func(i, j int) bool { return combined[i].DurationMs > combined[j].DurationMs })
		if len(combined) > maxTraceSamples {
			combined = combined[:maxTraceSamples]
		}
		a.traceSamples = combined
	}

	if dropped > 0 {
		logf("dropped %d unsent entries: buffers at their caps", dropped)
	}
}

// -- Kubernetes ------------------------------------------------------------

// Deployment pods look like <name>-<replicaset-hash>-<suffix>; StatefulSet
// pods look like <name>-<ordinal>. Names matching neither are sent as-is.
var (
	k8sDeploymentPodRE  = regexp.MustCompile(`^(.+)-[a-z0-9]{5,10}-[a-z0-9]{5}$`)
	k8sStatefulSetPodRE = regexp.MustCompile(`^(.+)-\d+$`)
)

func sanitizeK8sName(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if len(value) > maxK8sNameLength {
		logf("kubernetes name %q longer than %d chars; truncating", value, maxK8sNameLength)
		value = clip(value, maxK8sNameLength)
	}
	return value
}

func deploymentFromPod(pod string) string {
	if m := k8sDeploymentPodRE.FindStringSubmatch(pod); m != nil {
		return m[1]
	}
	if m := k8sStatefulSetPodRE.FindStringSubmatch(pod); m != nil {
		return m[1]
	}
	return pod
}

// detectKubernetes resolves the Kubernetes context once at init; nil outside a
// cluster. Explicit values (Config, then the ROOTTRACE_APM_DEPLOYMENT /
// ROOTTRACE_APM_NAMESPACE env vars) win; in-cluster auto-detection only fills
// the gaps, and only when KUBERNETES_SERVICE_HOST says we run inside a
// cluster. Never panics.
func detectKubernetes(hostname, deployment, namespace string) *k8sContext {
	deployment = firstNonEmpty(sanitizeK8sName(deployment), sanitizeK8sName(env("ROOTTRACE_APM_DEPLOYMENT")))
	namespace = firstNonEmpty(sanitizeK8sName(namespace), sanitizeK8sName(env("ROOTTRACE_APM_NAMESPACE")))
	inCluster := env("KUBERNETES_SERVICE_HOST") != ""
	pod := sanitizeK8sName(hostname)

	if inCluster {
		if deployment == "" && pod != "" {
			deployment = deploymentFromPod(pod)
		}
		if namespace == "" {
			if data, err := os.ReadFile(k8sNamespaceFile); err == nil {
				namespace = sanitizeK8sName(string(data))
			} // not readable: the namespace stays unknown
		}
	}
	if !inCluster && deployment == "" && namespace == "" {
		return nil // the payload omits the kubernetes object entirely
	}
	// Pod rides along whenever the object is sent: it's the hostname.
	k8s := &k8sContext{Deployment: deployment, Namespace: namespace, Pod: pod}
	if k8s.Deployment == "" && k8s.Namespace == "" && k8s.Pod == "" {
		return nil
	}
	return k8s
}

// -- trace context ---------------------------------------------------------

// W3C traceparent: 2-hex version, 32-hex trace id, 16-hex parent id, 2-hex
// flags. Future versions (anything but ff) may append "-suffix" fields.
var traceparentRE = regexp.MustCompile(`^([0-9a-fA-F]{2})-([0-9a-fA-F]{32})-([0-9a-fA-F]{16})-[0-9a-fA-F]{2}(-.*)?$`)

// parseTraceparent returns the trace id from a valid traceparent header,
// else "".
func parseTraceparent(value string) string {
	m := traceparentRE.FindStringSubmatch(strings.TrimSpace(value))
	if m == nil {
		return ""
	}
	version := strings.ToLower(m[1])
	if version == "ff" { // forbidden per W3C
		return ""
	}
	if version == "00" && m[4] != "" { // version 00 has exactly four fields
		return ""
	}
	traceID := strings.ToLower(m[2])
	if traceID == strings.Repeat("0", 32) || strings.ToLower(m[3]) == strings.Repeat("0", 16) {
		return "" // all-zero ids are invalid
	}
	return traceID
}

var idFallback uint64

// randHex returns n random bytes as lowercase hex.
func randHex(n int) string {
	b := make([]byte, n)
	if _, err := crand.Read(b); err != nil {
		// crypto/rand is effectively infallible on supported platforms. If it
		// ever isn't, ids stay unique-ish instead of collapsing to zeros.
		v := uint64(time.Now().UnixNano()) ^ (atomic.AddUint64(&idFallback, 1) << 32)
		for i := range b {
			v = v*6364136223846793005 + 1442695040888963407
			b[i] = byte(v >> 33)
		}
	}
	return hex.EncodeToString(b)
}

// -- small helpers ---------------------------------------------------------

func env(name string) string { return strings.TrimSpace(os.Getenv(name)) }

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// clip truncates s to at most max bytes, on a rune boundary so the JSON stays
// valid UTF-8.
func clip(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

func millis(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
