package roottrace

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// -- outbound --------------------------------------------------------------

// NewRoundTripper wraps base so every outbound call reports
// http.client.duration (timer, ms) and http.client.requests (counter), both
// tagged {destination: "host:port", status: "2xx"} — "error" when the call
// fails without a response. Inside a transaction the call also becomes a span
// of type "http" and propagates the trace via a W3C traceparent header.
//
// base may be nil, meaning http.DefaultTransport:
//
//	client := &http.Client{Transport: apm.NewRoundTripper(nil)}
//
// The request must carry the transaction's context (http.NewRequestWithContext)
// for the span and the header to happen. Instrumentation never fails the call.
func (a *Apm) NewRoundTripper(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &roundTripper{apm: a, base: base}
}

type roundTripper struct {
	apm  *Apm
	base http.RoundTripper
}

func (rt *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.apm == nil {
		return rt.base.RoundTrip(req)
	}

	destination := "unknown"
	var tx *Transaction
	outbound := req

	func() {
		defer recoverAndLog("outbound HTTP instrumentation")
		destination = destinationOf(req.URL)
		tx = TransactionFromContext(req.Context())
		if tx != nil && req.Header.Get("traceparent") == "" {
			// RoundTrip must not modify the request it is handed.
			outbound = req.Clone(req.Context())
			if outbound.Header == nil {
				outbound.Header = make(http.Header) // Clone keeps a nil header nil
			}
			outbound.Header.Set("traceparent", "00-"+tx.traceID+"-"+randHex(8)+"-01")
		}
	}()

	start := time.Now()
	resp, err := rt.base.RoundTrip(outbound)
	duration := time.Since(start)

	func() {
		defer recoverAndLog("outbound HTTP instrumentation")
		status := "error" // a call that never got a response
		if err == nil && resp != nil {
			status = statusBucket(resp.StatusCode)
		}
		tags := map[string]string{"destination": destination, "status": status}
		rt.apm.record("http.client.duration", kindTimer, tags, "ms", millis(duration))
		rt.apm.record("http.client.requests", kindCounter, tags, "", 1)
		if tx != nil {
			tx.addSpan(methodOf(req)+" "+destination, "http", destination,
				millis(start.Sub(tx.startedAt)), millis(duration))
		}
	}()

	return resp, err
}

// destinationOf renders a URL as host:port — never the path, to keep the tag's
// cardinality bounded.
func destinationOf(u *url.URL) string {
	if u == nil {
		return "unknown"
	}
	host := u.Hostname()
	if host == "" {
		host = "unknown"
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return host + ":" + port
}

// statusBucket folds a status code into its family tag.
func statusBucket(code int) string {
	if code >= 100 && code <= 599 {
		return strconv.Itoa(code/100) + "xx"
	}
	return "unknown"
}

func methodOf(req *http.Request) string {
	if req == nil || req.Method == "" {
		return http.MethodGet // net/http treats an empty method as GET
	}
	return strings.ToUpper(req.Method)
}

// -- inbound ---------------------------------------------------------------

// Numeric, UUID-shaped, or long-hex (>=16 chars: object ids, hashes) path
// segments become ":id", so transaction names stay low cardinality.
var idSegmentRE = regexp.MustCompile(`^(?:[0-9]+|[0-9a-fA-F]{16,}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$`)

func normalizePath(p string) string {
	if p == "" {
		return "/"
	}
	segments := strings.Split(p, "/")
	for i, segment := range segments {
		if idSegmentRE.MatchString(segment) {
			segments[i] = ":id"
		}
	}
	joined := strings.Join(segments, "/")
	if joined == "" {
		return "/"
	}
	return joined
}

// firstForwardedFor returns the first hop of an X-Forwarded-For header.
func firstForwardedFor(value string) string {
	if i := strings.IndexByte(value, ','); i >= 0 {
		value = value[:i]
	}
	return strings.TrimSpace(value)
}

// hostOnly strips the port from a "host:port" address.
func hostOnly(addr string) string {
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

// Middleware wraps an http.Handler so every request becomes a transaction
// named "<METHOD> <path>", with numeric and uuid path segments collapsed to
// ":id". It adopts an incoming W3C traceparent, records
// http.request.duration and http.requests tagged {method, status}, and marks
// the transaction failed on a 5xx response or a panic.
//
// A panic is captured as an error and then re-panics unchanged, so whatever
// recovery the server already has still runs.
//
//	http.ListenAndServe(":8080", apm.Middleware(mux))
func (a *Apm) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a == nil {
			next.ServeHTTP(w, r)
			return
		}

		var tx *Transaction
		req := r
		method := methodOf(r)

		func() {
			defer recoverAndLog("starting a request transaction")
			tx = a.newTransaction(method+" "+normalizePath(r.URL.Path), "request", r.Header.Get("traceparent"))
			remoteIP := hostOnly(r.RemoteAddr)
			clientIP := firstForwardedFor(r.Header.Get("X-Forwarded-For"))
			if clientIP == "" {
				clientIP = remoteIP
			}
			tx.SetHTTP(HTTPInfo{
				Method:    method,
				Path:      r.URL.RequestURI(), // the real path and query, unnormalized
				ClientIP:  clientIP,
				RemoteIP:  remoteIP,
				UserAgent: r.UserAgent(),
			})
			req = r.WithContext(context.WithValue(r.Context(), txKey, tx))
		}()

		if tx == nil { // instrumentation broke; the request still runs
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			recovered := recover()
			if recovered != nil {
				func() {
					defer recoverAndLog("recording a panicking request")
					tx.Fail()
					// ErrAbortHandler is net/http's "drop this connection
					// quietly" signal, not a failure to report.
					if recovered != http.ErrAbortHandler {
						a.captureError(panicError(recovered), tx.name)
					}
					if !rec.wrote {
						// net/http will send a 500 for us once we re-panic.
						rec.status = http.StatusInternalServerError
					}
				}()
			}
			func() {
				defer recoverAndLog("finishing a request transaction")
				bucket := statusBucket(rec.status)
				tags := map[string]string{"method": method, "status": bucket}
				a.record("http.request.duration", kindTimer, tags, "ms", millis(time.Since(start)))
				a.record("http.requests", kindCounter, tags, "", 1)
				tx.SetHTTP(HTTPInfo{StatusCode: rec.status})
				if rec.status >= 500 {
					tx.Fail()
				}
				tx.End(nil)
			}()
			if recovered != nil {
				panic(recovered) // re-panic unchanged
			}
		}()

		next.ServeHTTP(rec, req)
	})
}

// statusRecorder remembers the status code the handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (w *statusRecorder) WriteHeader(code int) {
	if !w.wrote {
		w.status = code
		w.wrote = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	w.wrote = true // an implicit 200
	return w.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach the underlying writer, so
// deadlines and flushing keep working through the middleware.
func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusRecorder) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("roottrace: the underlying ResponseWriter is not an http.Hijacker")
}
