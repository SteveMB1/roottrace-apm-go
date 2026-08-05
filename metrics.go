package roottrace

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	kindCounter = "counter"
	kindGauge   = "gauge"
	kindTimer   = "timer"
)

// metricEntry is one live (name, tags) series between flushes.
type metricEntry struct {
	name    string
	kind    string
	unit    string
	tags    map[string]string
	count   int64
	sum     float64
	min     float64
	max     float64
	value   float64
	buckets map[int]int64 // timers only: bucket index -> count
	seq     uint64
}

func (e *metricEntry) seqNo() uint64 { return e.seq }

// metricWire is one entry of the payload's metrics array. The optional
// aggregate fields are pointers so a zero count or sum still serializes.
type metricWire struct {
	Name    string            `json:"name"`
	Kind    string            `json:"kind"`
	Unit    string            `json:"unit,omitempty"`
	Tags    map[string]string `json:"tags,omitempty"`
	Count   *int64            `json:"count,omitempty"`
	Sum     *float64          `json:"sum,omitempty"`
	Min     *float64          `json:"min,omitempty"`
	Max     *float64          `json:"max,omitempty"`
	Value   *float64          `json:"value,omitempty"`
	Buckets map[string]int64  `json:"buckets,omitempty"`
}

// tagsKey builds the canonical k=v,k=v form (PROTOCOL.md), sorted by key.
func tagsKey(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(escapeTag(k))
		b.WriteByte('=')
		b.WriteString(escapeTag(tags[k]))
	}
	return b.String()
}

// escapeTag percent-encodes %, =, and , so distinct tag maps can never
// collide. '%' goes first, or the other two would be double-encoded.
func escapeTag(s string) string {
	s = strings.ReplaceAll(s, "%", "%25")
	s = strings.ReplaceAll(s, "=", "%3D")
	return strings.ReplaceAll(s, ",", "%2C")
}

func bufferKey(name string, tags map[string]string) string {
	return name + "\x00" + tagsKey(tags)
}

// bucketIndex maps a duration in ms to its histogram bucket: four buckets per
// power of two, with 1ms at index 40, clamped to 0-127. Shared across the
// wrappers, so a bucket index means the same thing in every language.
func bucketIndex(ms float64) int {
	i := int(math.Floor(math.Log2(math.Max(ms, 0.001))*4)) + 40
	if i < 0 {
		return 0
	}
	if i > maxBucketIndex {
		return maxBucketIndex
	}
	return i
}

// wireBuckets stringifies the bucket indexes for the wire.
func wireBuckets(buckets map[int]int64) map[string]int64 {
	if len(buckets) == 0 {
		return nil
	}
	out := make(map[string]int64, len(buckets))
	for i, count := range buckets {
		out[strconv.Itoa(i)] = count
	}
	return out
}

// addBuckets folds src into dst, allocating dst when it is nil.
func addBuckets(dst, src map[int]int64) map[int]int64 {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[int]int64, len(src))
	}
	for i, count := range src {
		dst[i] += count
	}
	return dst
}

// normalizeTags copies the caller's tags (so later mutation can't reach the
// buffer) and trims them to the wire's 8-key limit.
func (a *Apm) normalizeTags(name string, tags map[string]string) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	if len(tags) <= maxTagKeys {
		out := make(map[string]string, len(tags))
		for k, v := range tags {
			out[k] = v
		}
		return out
	}
	a.warnThrottled("tag-keys:"+name,
		"metric %q has %d tag keys; keeping the first %d in sorted order", name, len(tags), maxTagKeys)
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(map[string]string, maxTagKeys)
	for _, k := range keys[:maxTagKeys] {
		out[k] = tags[k]
	}
	return out
}

// record folds one observation into the live buffer. Guarded end to end:
// instrumentation must never panic into the application.
func (a *Apm) record(name, kind string, tags map[string]string, unit string, value float64) {
	if a == nil {
		return
	}
	defer recoverAndLog("recording a metric")

	if name == "" {
		a.warnThrottled("name-empty", "ignoring %s recording with an empty metric name", kind)
		return
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		// encoding/json refuses non-finite floats, which would take the whole
		// flush down with it.
		a.warnThrottled("non-finite:"+name, "ignoring non-finite value for %s %q", kind, name)
		return
	}
	if name == reservedMetricName {
		a.warnThrottled("name-reserved",
			"metric name %q is reserved for server-side error rollups; dropping", name)
		return
	}
	if len(name) > maxNameLength {
		a.warnThrottled("name-length:"+clip(name, maxNameLength),
			"metric name %q longer than %d chars; truncating", name, maxNameLength)
		name = clip(name, maxNameLength)
	}
	merged := a.normalizeTags(name, tags)
	key := bufferKey(name, merged)

	a.mu.Lock()
	defer a.mu.Unlock()

	entry := a.buffer[key]
	if entry == nil {
		if len(a.buffer) >= maxUserEntries {
			a.warnThrottled("entry-cap",
				"metric buffer full at %d entries; dropping new series until the next flush", maxUserEntries)
			return
		}
		a.seq++
		entry = &metricEntry{name: name, kind: kind, unit: unit, tags: merged, seq: a.seq}
		if kind == kindTimer {
			entry.min = value
			entry.max = value
		}
		a.buffer[key] = entry
	}
	if entry.kind != kind {
		a.warnThrottled("kind:"+key, "metric %q is a %s; ignoring %s recording", name, entry.kind, kind)
		return
	}
	switch kind {
	case kindCounter:
		entry.count++
		entry.sum += value
	case kindTimer:
		entry.count++
		entry.sum += value
		entry.min = math.Min(entry.min, value)
		entry.max = math.Max(entry.max, value)
		if entry.buckets == nil {
			entry.buckets = make(map[int]int64, 8)
		}
		entry.buckets[bucketIndex(value)]++
	default:
		entry.value = value
	}
}

// -- instruments -----------------------------------------------------------

// Counter reports how often something happened and how much was added. The
// zero value is a no-op.
type Counter struct {
	apm  *Apm
	name string
	tags map[string]string
	unit string
}

// Counter returns a counter instrument. tags may be nil; keep them low
// cardinality (endpoint names, queue names — never user ids).
func (a *Apm) Counter(name string, tags map[string]string) Counter {
	return Counter{apm: a, name: name, tags: tags}
}

// WithUnit returns a copy of the counter reporting the given display unit.
func (c Counter) WithUnit(unit string) Counter {
	c.unit = unit
	return c
}

// Add records one increment of amount. Never panics.
func (c Counter) Add(amount float64) {
	c.apm.record(c.name, kindCounter, c.tags, c.unit, amount)
}

// Inc records one increment of 1.
func (c Counter) Inc() { c.Add(1) }

// Gauge reports the latest observed value. The zero value is a no-op.
type Gauge struct {
	apm  *Apm
	name string
	tags map[string]string
	unit string
}

// Gauge returns a gauge instrument. tags may be nil.
func (a *Apm) Gauge(name string, tags map[string]string) Gauge {
	return Gauge{apm: a, name: name, tags: tags}
}

// WithUnit returns a copy of the gauge reporting the given display unit
// ("bytes", "%", ...).
func (g Gauge) WithUnit(unit string) Gauge {
	g.unit = unit
	return g
}

// Set records the latest value. Never panics.
func (g Gauge) Set(value float64) {
	g.apm.record(g.name, kindGauge, g.tags, g.unit, value)
}

// Timer reports duration count/sum/min/max plus a histogram of the durations
// observed since the last flush. The zero value is a no-op.
type Timer struct {
	apm  *Apm
	name string
	tags map[string]string
	unit string
}

// Timer returns a timer instrument reporting milliseconds. tags may be nil.
func (a *Apm) Timer(name string, tags map[string]string) Timer {
	return Timer{apm: a, name: name, tags: tags, unit: "ms"}
}

// Record records one duration. Never panics.
func (t Timer) Record(d time.Duration) {
	t.apm.record(t.name, kindTimer, t.tags, t.unit, millis(d))
}

// RecordMillis records one duration already measured in milliseconds.
func (t Timer) RecordMillis(ms float64) {
	t.apm.record(t.name, kindTimer, t.tags, t.unit, ms)
}

// Start begins timing and returns the function that records the elapsed time:
//
//	defer apm.Timer("orders.process", nil).Start()()
func (t Timer) Start() func() {
	start := time.Now()
	return func() { t.Record(time.Since(start)) }
}
