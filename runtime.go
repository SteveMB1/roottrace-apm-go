package roottrace

import (
	"runtime"
	"time"
)

// snapshotRecord writes straight into the just-drained snapshot, bypassing the
// series cap: a full live buffer can never starve the runtime metrics.
func (a *Apm) snapshotRecord(snapshot map[string]*metricEntry, name, kind, unit string, value float64) {
	key := bufferKey(name, nil)
	entry := &metricEntry{name: name, kind: kind, unit: unit}
	if kind == kindCounter {
		entry.count = 1
		entry.sum = value
		// A merged-back delta from a failed flush is still in the snapshot.
		if old := snapshot[key]; old != nil && old.kind == kindCounter {
			entry.count += old.count
			entry.sum += old.sum
		}
	} else {
		entry.value = value
	}
	snapshot[key] = entry
}

// recordRuntime adds the automatic Go runtime metrics to a flush. Callers hold
// flushMu, so the GC baselines below are never raced. Never panics.
func (a *Apm) recordRuntime(snapshot map[string]*metricEntry) {
	defer recoverAndLog("runtime metrics collection")

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	a.snapshotRecord(snapshot, "go.goroutines", kindGauge, "", float64(runtime.NumGoroutine()))
	a.snapshotRecord(snapshot, "go.heap.alloc_bytes", kindGauge, "bytes", float64(ms.HeapAlloc))
	a.snapshotRecord(snapshot, "go.heap.sys_bytes", kindGauge, "bytes", float64(ms.HeapSys))

	// NumGC and PauseTotalNs are lifetime totals; the wire carries the delta
	// since the last flush. The >= guards keep a counter wrap from reporting a
	// nonsense spike.
	if ms.NumGC >= a.lastNumGC {
		a.snapshotRecord(snapshot, "go.gc.collections", kindCounter, "", float64(ms.NumGC-a.lastNumGC))
	}
	a.lastNumGC = ms.NumGC

	if ms.PauseTotalNs >= a.lastPauseNs {
		pauseMs := float64(ms.PauseTotalNs-a.lastPauseNs) / float64(time.Millisecond)
		a.snapshotRecord(snapshot, "go.gc.pause_ms", kindCounter, "ms", pauseMs)
	}
	a.lastPauseNs = ms.PauseTotalNs

	a.snapshotRecord(snapshot, "process.uptime_seconds", kindGauge, "s", time.Since(a.started).Seconds())
}
