package roottrace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"runtime"
	"strings"
)

// stackFrame is one frame of a captured stack.
type stackFrame struct {
	Function string `json:"function"`
	File     string `json:"file"`
	Line     int    `json:"line"`
}

// errorEntry is one fingerprint's aggregate between flushes, and one entry of
// the payload's errors array. The unexported seq is ignored by encoding/json.
type errorEntry struct {
	Fingerprint     string       `json:"fingerprint"`
	Type            string       `json:"type"`
	Message         string       `json:"message"`
	Culprit         string       `json:"culprit"`
	Count           int64        `json:"count"`
	TransactionName string       `json:"transaction_name,omitempty"`
	Stack           []stackFrame `json:"stack,omitempty"`
	seq             uint64
}

func (e *errorEntry) seqNo() uint64 { return e.seq }

// CaptureError records a handled error, attributed to the transaction ctx
// carries when there is one. It does not mark that transaction failed — pass
// the error to Transaction.End, or call Transaction.Fail, for that.
//
// Go errors carry no stack of their own, so the reported stack is the one at
// the capture site: call this where the error is handled, close to where it
// arose. Never panics.
func (a *Apm) CaptureError(ctx context.Context, err error) {
	if a == nil || err == nil {
		return
	}
	name := ""
	if tx := TransactionFromContext(ctx); tx != nil {
		name = tx.name
	}
	a.captureError(err, name)
}

// captureError builds the error and folds it into the error buffer. Guarded
// end to end: error capture must never panic into the application.
func (a *Apm) captureError(err error, transactionName string) {
	if a == nil || err == nil {
		return
	}
	defer recoverAndLog("capturing an error")

	entry := buildError(err)
	entry.TransactionName = transactionName

	a.mu.Lock()
	defer a.mu.Unlock()

	if existing := a.errorBuffer[entry.Fingerprint]; existing != nil {
		existing.Count += entry.Count
		return
	}
	if len(a.errorBuffer) >= maxErrors {
		a.warnThrottled("error-cap",
			"error buffer full at %d distinct errors; dropping new ones until the next flush", maxErrors)
		return
	}
	a.seq++
	entry.seq = a.seq
	a.errorBuffer[entry.Fingerprint] = entry
}

// buildError describes an error the way PROTOCOL.md wants it: a Go type name,
// a culprit, a stack, and a fingerprint that is stable across restarts.
func buildError(err error) *errorEntry {
	frames := captureStack() // outermost first
	typeName := clip(fmt.Sprintf("%T", err), maxErrorTypeLength)

	// The culprit is the innermost application frame: where the error was
	// captured.
	culprit := "<unknown>"
	if len(frames) > 0 {
		culprit = clip(shortFunc(frames[len(frames)-1].Function), maxCulpritLength)
	}

	// fingerprint = first 16 hex of SHA-256 over type + culprit + the top
	// (innermost) <=5 frames, each "file:function".
	digest := sha256.New()
	io.WriteString(digest, typeName)
	io.WriteString(digest, culprit)
	top := frames
	if len(top) > 5 {
		top = top[len(top)-5:]
	}
	for _, f := range top {
		io.WriteString(digest, f.File+":"+f.Function)
	}

	return &errorEntry{
		Fingerprint: hex.EncodeToString(digest.Sum(nil))[:16],
		Type:        typeName,
		Message:     clip(err.Error(), maxMessageLength),
		Culprit:     culprit,
		Count:       1,
		Stack:       frames,
	}
}

// captureStack returns the caller's stack, outermost frame first, at most
// maxStackFrames frames (the innermost ones when it is deeper). The wrapper's
// own frames are stripped, so the innermost frame is the application's.
func captureStack() []stackFrame {
	pcs := make([]uintptr, maxStackFrames+16)
	// skip runtime.Callers and captureStack itself; whatever wrapper frames
	// remain are stripped below.
	n := runtime.Callers(2, pcs)
	if n == 0 {
		return nil
	}
	iter := runtime.CallersFrames(pcs[:n])
	inner := make([]stackFrame, 0, n) // innermost first
	for {
		f, more := iter.Next()
		if f.Function != "" || f.File != "" {
			inner = append(inner, stackFrame{
				Function: clip(f.Function, maxFrameFuncLength),
				File:     clip(f.File, maxFrameFileLength),
				Line:     f.Line,
			})
		}
		if !more {
			break
		}
	}
	// Strip our own frames, and the runtime's panic machinery below them when
	// this is a recovered panic (deferred functions run on top of the
	// panicking frame, so gopanic/sigpanic sit between us and the real
	// culprit). What is left starts at the application.
	for len(inner) > 0 &&
		(strings.HasPrefix(inner[0].Function, pkgPrefix) || strings.HasPrefix(inner[0].Function, "runtime.")) {
		inner = inner[1:]
	}
	if len(inner) > maxStackFrames {
		inner = inner[:maxStackFrames]
	}
	out := make([]stackFrame, len(inner))
	for i, f := range inner {
		out[len(inner)-1-i] = f // reverse into outermost-first order
	}
	return out
}

// shortFunc turns runtime's fully qualified name into module.function:
// "example.com/app/orders.(*Service).Validate" -> "orders.(*Service).Validate".
func shortFunc(fn string) string {
	if i := strings.LastIndexByte(fn, '/'); i >= 0 {
		return fn[i+1:]
	}
	return fn
}

// panicError turns a recovered value into an error.
func panicError(recovered interface{}) error {
	if err, ok := recovered.(error); ok {
		return err
	}
	return fmt.Errorf("panic: %v", recovered)
}
