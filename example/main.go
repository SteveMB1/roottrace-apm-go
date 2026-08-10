// Command example is a small HTTP service instrumented with the RootTrace APM
// wrapper: middleware for inbound requests, a wrapped client for outbound
// calls, a custom span, custom metrics, and an error capture.
//
// Run it with:
//
//	ROOTTRACE_APM_SERVICE=example-api \
//	ROOTTRACE_APM_TOKEN=rtc_... \
//	go run ./example
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	roottrace "github.com/byteaffinity/roottrace-apm-go"
)

func main() {
	// Service, token, and API URL fall back to ROOTTRACE_APM_SERVICE,
	// ROOTTRACE_APM_TOKEN, and ROOTTRACE_API_URL. Init fails fast on
	// misconfiguration and never for any other reason.
	apm, err := roottrace.Init(roottrace.Config{
		ServiceVersion: os.Getenv("APP_VERSION"), // powers the deploy markers
		Interval:       30 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer apm.Close() // graceful stop plus a final flush

	log.Printf("reporting to %s every %s", apm.IngestURL(), apm.Interval())

	// One client for outbound calls: it times them, tags them by destination,
	// and propagates the trace to whatever it calls.
	client := &http.Client{
		Transport: apm.NewRoundTripper(nil),
		Timeout:   5 * time.Second,
	}

	orders := apm.Counter("orders.processed", nil)

	mux := http.NewServeMux()

	// GET /orders/42 reports as the transaction "GET /orders/:id".
	mux.HandleFunc("/orders/", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context() // carries the transaction the middleware started

		// A custom span: it shows up in the waterfall and in the
		// transaction's span breakdown.
		span := apm.StartSpan(ctx, "SELECT orders", "db", "postgresql")
		time.Sleep(15 * time.Millisecond) // stand-in for a query
		span.End()

		// An outbound call, timed and traced. The context matters: without it
		// the call is not attributed to this transaction.
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com/health", nil)
		if err == nil {
			resp, err := client.Do(req)
			if err != nil {
				apm.CaptureError(ctx, err)
			} else {
				resp.Body.Close()
			}
		}

		orders.Inc()
		fmt.Fprintln(w, "ok")
	})

	// A handled error: captured against this transaction, which still counts
	// as a success. Pass an error to Transaction.End to mark one failed
	// instead; a 5xx response or a panic marks it failed automatically.
	mux.HandleFunc("/flaky", func(w http.ResponseWriter, r *http.Request) {
		apm.CaptureError(r.Context(), errors.New("upstream returned no inventory"))
		http.Error(w, "no inventory", http.StatusServiceUnavailable)
	})

	// Work outside a request gets its own transaction.
	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			reconcile(apm)
		}
	}()

	server := &http.Server{Addr: ":8080", Handler: apm.Middleware(mux)}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Print(err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	server.Close()
}

// reconcile shows a background job as a transaction: a non-nil error to End
// marks it failed and captures the error.
func reconcile(apm *roottrace.Apm) {
	defer apm.Timer("reconcile.duration", nil).Start()()

	ctx, tx := apm.StartTransaction(context.Background(), "reconcile orders", "task")
	var err error
	defer func() { tx.End(err) }()

	span := apm.StartSpan(ctx, "scan pending", "db", "postgresql")
	time.Sleep(40 * time.Millisecond)
	span.End()

	err = doReconcile(ctx)
}

func doReconcile(ctx context.Context) error { return nil }
