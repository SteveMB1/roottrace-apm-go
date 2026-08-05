package roottrace

import (
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ctxKey keys the active transaction in a context.Context. Unexported, so
// nothing outside this package can collide with it.
type ctxKey struct{}

var txKey = ctxKey{}

// httpContext is the per-request detail on a trace sample. Samples are
// individual requests, never aggregated, so this is where high-cardinality
// debugging detail lives.
type httpContext struct {
	Method     string `json:"method,omitempty"`
	Path       string `json:"path,omitempty"`
	StatusCode *int   `json:"status_code,omitempty"`
	ClientIP   string `json:"client_ip,omitempty"`
	RemoteIP   string `json:"remote_ip,omitempty"`
	UserAgent  string `json:"user_agent,omitempty"`
}

// sampleSpan is one span in a trace sample's span tree.
type sampleSpan struct {
	Name          string  `json:"name"`
	Type          string  `json:"type"`
	Subtype       string  `json:"subtype,omitempty"`
	StartOffsetMs float64 `json:"start_offset_ms"`
	DurationMs    float64 `json:"duration_ms"`
}

// traceSample is one sampled transaction with its full span tree.
type traceSample struct {
	TraceID         string       `json:"trace_id"`
	TransactionName string       `json:"transaction_name"`
	TransactionType string       `json:"transaction_type"`
	DurationMs      float64      `json:"duration_ms"`
	StartedAt       string       `json:"started_at"`
	Outcome         string       `json:"outcome"`
	SpansDropped    int          `json:"spans_dropped"`
	Spans           []sampleSpan `json:"spans"`
	HTTP            *httpContext `json:"http,omitempty"`
}

// breakdownRow aggregates the spans of one (type, subtype).
type breakdownRow struct {
	spanType string
	subtype  string
	count    int64
	sum      float64
}

// txGroup aggregates the completed transactions of one (name, type) between
// flushes.
type txGroup struct {
	name    string
	txType  string
	count   int64
	sum     float64
	min     float64
	max     float64
	success int64
	failed  int64
	spans   map[string]*breakdownRow
	buckets map[int]int64
	seq     uint64
}

func (g *txGroup) seqNo() uint64 { return g.seq }

// spanRowWire is one row of a transaction group's span breakdown.
type spanRowWire struct {
	Type    string  `json:"type"`
	Subtype string  `json:"subtype,omitempty"`
	Count   int64   `json:"count"`
	Sum     float64 `json:"sum"`
}

// txWire is one entry of the payload's transactions array.
type txWire struct {
	Name    string           `json:"name"`
	Type    string           `json:"type"`
	Count   int64            `json:"count"`
	Sum     float64          `json:"sum"`
	Min     float64          `json:"min"`
	Max     float64          `json:"max"`
	Success int64            `json:"success"`
	Failed  int64            `json:"failed"`
	Spans   []spanRowWire    `json:"spans,omitempty"`
	Buckets map[string]int64 `json:"buckets,omitempty"`
}

// HTTPInfo is the request context for a transaction, set by Transaction.SetHTTP.
// Empty fields leave whatever was already set alone; StatusCode 0 means unset.
type HTTPInfo struct {
	Method string
	// Path is the real path with its query string, unnormalized. The server
	// masks sensitive-looking query parameter values before storing it.
	Path string
	// StatusCode must be 1-999; anything else is ignored with a warning,
	// because the server rejects the whole flush over one bad code.
	StatusCode int
	// ClientIP is the claimed origin: the first X-Forwarded-For hop when
	// present, else the socket peer. Treat it as client-controlled unless a
	// trusted edge proxy overwrites the header.
	ClientIP string
	// RemoteIP is always the direct socket peer, the one address the
	// transport vouches for.
	RemoteIP  string
	UserAgent string
}

// Transaction is one in-flight unit of work: an HTTP request being served, a
// job run, a scheduled task. Create one with Apm.StartTransaction and finish
// it with End. All methods are safe for concurrent use and never panic.
type Transaction struct {
	apm       *Apm
	name      string
	txType    string
	traceID   string
	startedAt time.Time // carries a monotonic reading; also the wall clock start

	mu           sync.Mutex
	spans        []sampleSpan
	spansDropped int
	breakdown    map[string]*breakdownRow
	http         *httpContext
	failed       bool
	closed       bool
}

// StartTransaction starts a transaction and returns a context carrying it.
// Spans and outbound HTTP calls made with that context attach to it.
//
// txType is "request", "task", or any label of at most 40 chars; empty means
// "request". Finish the transaction with End:
//
//	ctx, tx := apm.StartTransaction(ctx, "process orders", "task")
//	defer tx.End(nil)
func (a *Apm) StartTransaction(ctx context.Context, name, txType string) (context.Context, *Transaction) {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := a.newTransaction(name, txType, "")
	return context.WithValue(ctx, txKey, tx), tx
}

// newTransaction builds a transaction, adopting the trace id of a valid
// incoming traceparent when one is given.
func (a *Apm) newTransaction(name, txType, traceparent string) *Transaction {
	name = clip(strings.TrimSpace(name), maxNameLength)
	if name == "" {
		name = "unnamed"
	}
	txType = clip(strings.TrimSpace(txType), maxTxTypeLength)
	if txType == "" {
		txType = "request"
	}
	traceID := parseTraceparent(traceparent)
	if traceID == "" {
		traceID = randHex(16)
	}
	return &Transaction{
		apm:       a,
		name:      name,
		txType:    txType,
		traceID:   traceID,
		startedAt: time.Now(),
		breakdown: make(map[string]*breakdownRow),
	}
}

// TransactionFromContext returns the transaction ctx carries, or nil. A
// finished transaction reads as absent.
func TransactionFromContext(ctx context.Context) *Transaction {
	if ctx == nil {
		return nil
	}
	tx, _ := ctx.Value(txKey).(*Transaction)
	if tx == nil || tx.isClosed() {
		return nil
	}
	return tx
}

// Name is the transaction's name, as reported.
func (t *Transaction) Name() string {
	if t == nil {
		return ""
	}
	return t.name
}

// TraceID is the 32-hex W3C trace id of this transaction, shared with every
// service downstream of it.
func (t *Transaction) TraceID() string {
	if t == nil {
		return ""
	}
	return t.traceID
}

func (t *Transaction) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// httpMethodAndPath is the request line a security sink report is filed
// against. Empty for a transaction that is not an HTTP request.
func (t *Transaction) httpMethodAndPath() (string, string) {
	if t == nil {
		return "", ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.http == nil {
		return "", ""
	}
	return t.http.Method, t.http.Path
}

// Fail marks the transaction failed whatever End is later passed.
func (t *Transaction) Fail() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.failed = true
	t.mu.Unlock()
}

// SetHTTP attaches request details to the transaction. When it wins a
// trace-sample slot they ship as the sample's http object, so the dashboard
// can show where a slow or failing request came from. Never panics.
func (t *Transaction) SetHTTP(info HTTPInfo) {
	if t == nil {
		return
	}
	defer recoverAndLog("setting the http context")

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.http == nil {
		t.http = &httpContext{}
	}
	if info.Method != "" {
		t.http.Method = clip(info.Method, maxTxTypeLength)
	}
	if info.Path != "" {
		t.http.Path = clip(info.Path, maxHTTPPathLength)
	}
	if info.ClientIP != "" {
		t.http.ClientIP = clip(info.ClientIP, maxHTTPIPLength)
	}
	if info.RemoteIP != "" {
		t.http.RemoteIP = clip(info.RemoteIP, maxHTTPIPLength)
	}
	if info.UserAgent != "" {
		t.http.UserAgent = clip(info.UserAgent, maxHTTPUserAgentLength)
	}
	if info.StatusCode != 0 {
		if info.StatusCode > 0 && info.StatusCode <= 999 {
			code := info.StatusCode
			t.http.StatusCode = &code
		} else {
			t.apm.warnThrottled("http-status-code:"+t.name,
				"ignoring invalid status code %d on transaction %q", info.StatusCode, t.name)
		}
	}
}

// CaptureError records err against this transaction without marking it
// failed. Use it for handled errors.
func (t *Transaction) CaptureError(err error) {
	if t == nil {
		return
	}
	t.apm.captureError(err, t.name)
}

// End finishes the transaction and folds it into the flush buffers. A non-nil
// err marks the transaction failed and captures it as an error; pass nil for
// success. Calling End twice is a no-op. Never panics.
func (t *Transaction) End(err error) {
	if t == nil {
		return
	}
	defer recoverAndLog("finishing a transaction")

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true // late spans must not attach anymore
	if err != nil {
		t.failed = true
	}
	failed := t.failed
	t.mu.Unlock()

	duration := millis(time.Since(t.startedAt))
	if err != nil {
		t.apm.captureError(err, t.name)
	}
	outcome := "success"
	if failed {
		outcome = "failed"
	}
	t.apm.recordTransaction(t, duration, outcome)
}

// addSpan folds one finished span into the transaction. A closed transaction
// ignores it.
func (t *Transaction) addSpan(name, spanType, subtype string, startOffsetMs, durationMs float64) {
	name = clip(name, maxNameLength)
	if name == "" {
		name = "unnamed"
	}
	spanType = clip(spanType, maxTxTypeLength)
	if spanType == "" {
		spanType = "custom"
	}
	subtype = clip(subtype, maxSubtypeLength)

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	key := spanType + "\x00" + subtype
	row := t.breakdown[key]
	if row == nil {
		row = &breakdownRow{spanType: spanType, subtype: subtype}
		t.breakdown[key] = row
	}
	row.count++
	row.sum += durationMs

	if len(t.spans) >= maxSampleSpans {
		t.spansDropped++
		return
	}
	t.spans = append(t.spans, sampleSpan{
		Name:          name,
		Type:          spanType,
		Subtype:       subtype,
		StartOffsetMs: startOffsetMs,
		DurationMs:    durationMs,
	})
}

// Span times one operation inside a transaction — a DB query, an outbound
// call. Without an active transaction it is a no-op.
type Span struct {
	tx       *Transaction
	name     string
	spanType string
	subtype  string
	start    time.Time
	done     atomic.Bool
}

// StartSpan starts a span inside the transaction ctx carries; without one the
// span is a no-op. spanType categorizes it ("db", "http", "cache",
// "custom", ...) and subtype narrows it (driver name, destination host:port).
//
//	span := apm.StartSpan(ctx, "SELECT orders", "db", "postgresql")
//	defer span.End()
func (a *Apm) StartSpan(ctx context.Context, name, spanType, subtype string) *Span {
	return &Span{
		tx:       TransactionFromContext(ctx),
		name:     name,
		spanType: spanType,
		subtype:  subtype,
		start:    time.Now(),
	}
}

// End finishes the span. Calling it twice is a no-op. Never panics.
func (s *Span) End() {
	if s == nil || s.done.Swap(true) {
		return
	}
	defer recoverAndLog("finishing a span")
	if s.tx == nil {
		return
	}
	s.tx.addSpan(s.name, s.spanType, s.subtype,
		millis(s.start.Sub(s.tx.startedAt)), millis(time.Since(s.start)))
}

// recordTransaction folds a finished transaction into the flush buffers and
// enters it in the trace-sample competition. Guarded end to end.
func (a *Apm) recordTransaction(tx *Transaction, durationMs float64, outcome string) {
	if a == nil {
		return
	}
	defer recoverAndLog("recording a transaction")

	// Copy the transaction's state out from under its own lock: nothing that
	// lands in a buffer may still be mutated by a late span.
	tx.mu.Lock()
	spans := make([]sampleSpan, len(tx.spans))
	copy(spans, tx.spans)
	spansDropped := tx.spansDropped
	var httpCtx *httpContext
	if tx.http != nil {
		clone := *tx.http
		httpCtx = &clone
	}
	breakdown := make(map[string]*breakdownRow, len(tx.breakdown))
	for k, row := range tx.breakdown {
		clone := *row
		breakdown[k] = &clone
	}
	tx.mu.Unlock()

	a.mu.Lock()
	defer a.mu.Unlock()

	// Trace-sample competition first: the slowest transactions win a slot
	// even when their group is dropped at the cap below.
	a.addTraceSampleLocked(&traceSample{
		TraceID:         tx.traceID,
		TransactionName: tx.name,
		TransactionType: tx.txType,
		DurationMs:      durationMs,
		StartedAt:       tx.startedAt.UTC().Format(time.RFC3339Nano),
		Outcome:         outcome,
		SpansDropped:    spansDropped,
		Spans:           spans,
		HTTP:            httpCtx,
	})

	key := tx.name + "\x00" + tx.txType
	group := a.txBuffer[key]
	if group == nil {
		if len(a.txBuffer) >= maxTxGroups {
			a.warnThrottled("tx-cap",
				"transaction buffer full at %d groups; dropping new ones until the next flush", maxTxGroups)
			return
		}
		a.seq++
		group = &txGroup{
			name:   tx.name,
			txType: tx.txType,
			min:    durationMs,
			max:    durationMs,
			spans:  make(map[string]*breakdownRow),
			seq:    a.seq,
		}
		a.txBuffer[key] = group
	}
	group.count++
	group.sum += durationMs
	group.min = math.Min(group.min, durationMs)
	group.max = math.Max(group.max, durationMs)
	if outcome == "failed" {
		group.failed++
	} else {
		group.success++
	}
	if group.buckets == nil {
		group.buckets = make(map[int]int64, 8)
	}
	group.buckets[bucketIndex(durationMs)]++

	for spanKey, row := range breakdown {
		existing := group.spans[spanKey]
		if existing == nil {
			if len(group.spans) >= maxTxBreakdownRows {
				a.warnThrottled("tx-breakdown:"+tx.name,
					"transaction %q has more than %d span breakdown rows; dropping the rest",
					tx.name, maxTxBreakdownRows)
				continue
			}
			existing = &breakdownRow{spanType: row.spanType, subtype: row.subtype}
			group.spans[spanKey] = existing
		}
		existing.count += row.count
		existing.sum += row.sum
	}
}

// addTraceSampleLocked keeps the slowest maxTraceSamples samples. Callers
// hold a.mu.
func (a *Apm) addTraceSampleLocked(sample *traceSample) {
	if len(a.traceSamples) < maxTraceSamples {
		a.traceSamples = append(a.traceSamples, sample)
		return
	}
	fastest := 0
	for i, s := range a.traceSamples {
		if s.DurationMs < a.traceSamples[fastest].DurationMs {
			fastest = i
		}
	}
	if sample.DurationMs > a.traceSamples[fastest].DurationMs {
		a.traceSamples[fastest] = sample
	}
}
