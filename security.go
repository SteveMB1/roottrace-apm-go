package roottrace

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Reports that instrumented code reached a call site an attacker needs.
//
// # Why this is explicit when Python's and Node's are not
//
// Those runtimes let a library replace subprocess.Popen or child_process.spawn
// on the module object, so their SDKs notice a spawned process with no
// application change. Go has no equivalent a plain package can reach: os/exec
// resolves at compile time, there is no import hook, and the alternatives are
// build-time rewriting or //go:linkname against the standard library. Neither
// is a trade a dependency should make on your behalf.
//
// So the call is yours, at the call sites you already know are risky.
// WrapCmd covers the common case in one line.
//
// # The fact, never the payload
//
// Record the executable or the format. Never the arguments, the bytes, or the
// request body: an attacker's argv is the exfiltration, and a monitoring tool
// that captured it would have moved your breach rather than reported it.

// Sink kinds the server accepts from an SDK. Anything else is rejected there.
const (
	SinkProcessSpawn    = "process_spawn"
	SinkDeserialization = "deserialization"
	SinkDynamicEval     = "dynamic_eval"
	SinkFileAccess      = "file_access"
	SinkOutboundNewHost = "outbound_new_host"
)

// Buffered between flushes, then dropped. A process being driven by an
// attacker produces these faster than any flush interval, and an unbounded
// queue inside the victim is its own denial of service.
const maxSecurityEvents = 100

const maxSinkTargetLength = 512

// securityEvent is one firing, shaped as the ingest endpoint expects it.
type securityEvent struct {
	Kind        string `json:"kind"`
	Target      string `json:"target"`
	ObservedAt  string `json:"observed_at"`
	TraceID     string `json:"trace_id,omitempty"`
	Transaction string `json:"transaction,omitempty"`
	Method      string `json:"method,omitempty"`
	Path        string `json:"path,omitempty"`
}

type securityBatch struct {
	Service        string          `json:"service"`
	ServiceVersion string          `json:"service_version,omitempty"`
	Deployment     string          `json:"deployment,omitempty"`
	Events         []securityEvent `json:"events"`
}

var (
	securityMu     sync.Mutex
	securityBuffer []securityEvent
)

// SecurityEventsURL is where sink reports go. Read-only.
func (a *Apm) SecurityEventsURL() string { return a.apiURL + "/apm/security-events" }

// ReportSink records that a dangerous call site was reached.
//
// Silent and total: this runs inside somebody's request handler, so it never
// panics, never blocks and never touches the network — the flush does that.
//
// The transaction is what makes the report worth anything. Pass the request's
// context and the finding arrives naming the request, the endpoint and the
// address that reached it; without one there is a fact with no actor.
func ReportSink(tx *Transaction, kind, target string) {
	defer recoverAndLog("report sink")

	if !knownSinkKind(kind) {
		// Rejected here rather than at the server, where it would fail the
		// whole batch and take honest events down with it.
		logf("ignoring unknown security sink kind %q", kind)
		return
	}

	event := securityEvent{
		Kind:       kind,
		Target:     truncateTarget(target),
		ObservedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if tx != nil {
		event.TraceID = tx.TraceID()
		event.Transaction = tx.Name()
		if method, path := tx.httpMethodAndPath(); method != "" || path != "" {
			event.Method = method
			event.Path = path
		}
	}

	securityMu.Lock()
	defer securityMu.Unlock()
	// Drop rather than grow, and drop the newest: the first reports of a
	// campaign are the ones an analyst wants, not the thousandth.
	if len(securityBuffer) >= maxSecurityEvents {
		return
	}
	securityBuffer = append(securityBuffer, event)
}

// WrapCmd reports the spawn and returns the command unchanged, so an existing
// call site becomes instrumented by wrapping it rather than restructuring it:
//
//	cmd := roottrace.WrapCmd(tx, exec.Command("/usr/bin/convert", input))
//	out, err := cmd.Output()
//
// Only the executable is recorded. cmd.Args is never read past the first
// element.
func WrapCmd(tx *Transaction, cmd *exec.Cmd) *exec.Cmd {
	defer recoverAndLog("wrap cmd")
	if cmd == nil {
		return cmd
	}
	target := cmd.Path
	if target == "" && len(cmd.Args) > 0 {
		target = cmd.Args[0]
	}
	ReportSink(tx, SinkProcessSpawn, target)
	return cmd
}

func knownSinkKind(kind string) bool {
	switch kind {
	case SinkProcessSpawn, SinkDeserialization, SinkDynamicEval,
		SinkFileAccess, SinkOutboundNewHost:
		return true
	}
	return false
}

func truncateTarget(target string) string {
	target = strings.TrimSpace(target)
	if len(target) > maxSinkTargetLength {
		return target[:maxSinkTargetLength]
	}
	return target
}

// resetSecurityEvents empties the buffer. Test seam: the buffer is process-wide,
// so one test's reports would otherwise be counted by the next.
func resetSecurityEvents() {
	securityMu.Lock()
	defer securityMu.Unlock()
	securityBuffer = nil
}

// drainSecurityEvents takes the buffered reports, leaving it empty.
func drainSecurityEvents() []securityEvent {
	securityMu.Lock()
	defer securityMu.Unlock()
	if len(securityBuffer) == 0 {
		return nil
	}
	drained := securityBuffer
	securityBuffer = nil
	return drained
}

// restoreSecurityEvents puts events back after a failed send, without letting
// a retry loop push the buffer past its cap.
func restoreSecurityEvents(events []securityEvent) {
	securityMu.Lock()
	defer securityMu.Unlock()
	room := maxSecurityEvents - len(securityBuffer)
	if room <= 0 {
		return
	}
	if len(events) > room {
		events = events[:room]
	}
	securityBuffer = append(events, securityBuffer...)
}

// flushSecurityEvents ships buffered sink reports. Posted separately from
// metrics because the endpoint and the retention are separate: a finding
// outlives the telemetry that produced it.
func (a *Apm) flushSecurityEvents() {
	if a == nil {
		return
	}
	defer recoverAndLog("flush security events")

	events := drainSecurityEvents()
	if len(events) == 0 {
		return
	}

	batch := securityBatch{
		Service:        a.service,
		ServiceVersion: a.serviceVersion,
		Deployment:     a.Deployment(),
		Events:         events,
	}
	if err := a.sendSecurityEvents(&batch); err != nil {
		var status *statusError
		if errors.As(err, &status) && status.code >= 400 && status.code < 500 && status.code != 429 {
			// The API rejected these; resending would fail forever.
			logf("dropping %d security events rejected by the API: %v", len(events), err)
			return
		}
		logf("could not ship %d security events: %v", len(events), err)
		restoreSecurityEvents(events)
	}
}

func (a *Apm) sendSecurityEvents(batch *securityBatch) error {
	body, err := json.Marshal(batch)
	if err != nil {
		return fmt.Errorf("%w: %v", errUnserializable, err)
	}
	req, err := http.NewRequest(http.MethodPost, a.SecurityEventsURL(), bytes.NewReader(body))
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
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &statusError{
			code:       resp.StatusCode,
			detail:     string(detail),
			retryAfter: resp.Header.Get("Retry-After"),
		}
	}
	return nil
}
