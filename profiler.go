package roottrace

// Continuous profiling, from the standard library.
//
// Go is the easy case and the reason RootTrace accepts pprof at all:
// runtime/pprof already emits exactly the format the server ingests, so this
// file starts a profile, stops it on the upload interval, and posts the bytes
// unchanged. There is no conversion step to get wrong.
//
// Profiling is off until somebody turns it on in the RootTrace UI. The SDK
// polls GET /api/apm/config on the background loop and starts nothing on its
// own, so turning it off during the incident it is causing is a toggle rather
// than a redeploy.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime/pprof"
	"time"
)

// How often to re-ask the server what to do.
const profileConfigInterval = 60 * time.Second

// runtime/pprof samples at a fixed 100Hz. StartCPUProfile calls
// runtime.SetCPUProfileRate(100) itself and the runtime refuses to change the
// rate while a profile is running, so a configured sample rate cannot be
// honoured here. Reported rather than silently ignored: see refreshProfileConfig.
const goCPUProfileHz = 100

// Bounds enforced here as well as on the server. Trusting the server to bound
// what it sends would make a compromised or spoofed control plane into an
// application-level problem inside every process running this SDK. Only the
// upload interval is actually actionable in Go, but the pattern is the same
// across every RootTrace SDK and the cost is a few lines.
var profileBounds = map[string][2]int{
	"sample_rate_hz":          {10, 200},
	"upload_interval_seconds": {15, 900},
}

// profileSettings is the server's answer, clamped.
type profileSettings struct {
	Enabled        bool
	SampleRateHz   int
	UploadInterval time.Duration
	Types          []string
}

func (s profileSettings) wants(kind string) bool {
	for _, t := range s.Types {
		if t == kind {
			return true
		}
	}
	return false
}

func clampInt(value, low, high int) int {
	if value < low {
		return low
	}
	if value > high {
		return high
	}
	return value
}

func intFrom(raw map[string]interface{}, key string, fallback int) int {
	// JSON numbers decode as float64; anything else is a malformed response
	// and the default is safer than a zero.
	if value, ok := raw[key].(float64); ok {
		return int(value)
	}
	return fallback
}

func clampProfileSettings(raw map[string]interface{}) profileSettings {
	enabled, _ := raw["profiling_enabled"].(bool)
	rate := clampInt(intFrom(raw, "sample_rate_hz", 100),
		profileBounds["sample_rate_hz"][0], profileBounds["sample_rate_hz"][1])
	interval := clampInt(intFrom(raw, "upload_interval_seconds", 60),
		profileBounds["upload_interval_seconds"][0], profileBounds["upload_interval_seconds"][1])

	types := []string{}
	if requested, ok := raw["profile_types"].([]interface{}); ok {
		for _, item := range requested {
			if text, ok := item.(string); ok && (text == "cpu" || text == "heap") {
				types = append(types, text)
			}
		}
	}
	if len(types) == 0 {
		types = []string{"cpu"}
	}
	return profileSettings{
		Enabled:        enabled,
		SampleRateHz:   rate,
		UploadInterval: time.Duration(interval) * time.Second,
		Types:          types,
	}
}

// ConfigURL is where the SDK asks what it should be doing. Read-only.
//
// The organization and environment come from the collector token server-side,
// never from this request, so the SDK cannot ask for another environment's
// settings even if it wanted to.
func (a *Apm) ConfigURL() string {
	return a.apiURL + "/apm/config?service=" + url.QueryEscape(a.service)
}

// ProfilesURL is the profile upload target. Read-only.
func (a *Apm) ProfilesURL() string { return a.apiURL + "/apm/profiles" }

// Profiling reports whether the CPU profiler is currently running. Read-only:
// profiling is turned on per service in the RootTrace UI and this SDK polls
// the API for it.
func (a *Apm) Profiling() bool {
	if a == nil {
		return false
	}
	a.profileMu.Lock()
	defer a.profileMu.Unlock()
	return a.profiling
}

// refreshProfileConfig asks the server whether to profile, and starts or stops
// accordingly.
//
// FAILS CLOSED. If the config cannot be fetched -- network, auth, a malformed
// response -- profiling does not start, and a running profiler keeps the
// settings it already has rather than being torn down for a transient blip. An
// SDK that defaults to on when the control plane is unreachable is the wrong
// failure direction for code running inside somebody else's process.
func (a *Apm) refreshProfileConfig() {
	defer recoverAndLog("profiling config refresh")
	a.profileMu.Lock()
	due := time.Since(a.profileConfigAt) >= profileConfigInterval
	running := a.profiling
	a.profileMu.Unlock()
	if !due {
		return
	}

	raw, err := a.fetchProfileConfig()
	a.profileMu.Lock()
	a.profileConfigAt = time.Now()
	a.profileMu.Unlock()
	if err != nil {
		if !running {
			a.warnThrottled("profile_config",
				"profiling stays off: config could not be fetched from %s: %v", a.ConfigURL(), err)
		}
		return
	}

	settings := clampProfileSettings(raw)
	a.profileMu.Lock()
	previous := a.profileConfig
	a.profileConfig = settings
	a.profileMu.Unlock()

	if !settings.Enabled {
		if running {
			a.stopCPUProfile(true)
			logf("profiling turned off from the RootTrace UI")
		}
		return
	}
	if previous.Enabled {
		return // already on, and Go has nothing retunable to restart for
	}

	if settings.SampleRateHz != goCPUProfileHz {
		// Said once rather than silently ignored: a rate configured in the UI
		// that the runtime cannot honour is exactly the kind of thing that
		// gets quoted back later as a measurement.
		logf("profiling on: Go's runtime/pprof samples at a fixed %dHz; "+
			"the configured %dHz does not apply to this SDK",
			goCPUProfileHz, settings.SampleRateHz)
	} else {
		logf("profiling on: CPU at %dHz", goCPUProfileHz)
	}
	// Start the upload clock here, so the first profile covers a full interval
	// instead of whatever sliver preceded the first tick.
	a.profileMu.Lock()
	a.lastProfileUploadAt = time.Now()
	a.profileMu.Unlock()
	if settings.wants("cpu") {
		a.startCPUProfile()
	}
}

func (a *Apm) startCPUProfile() {
	a.profileMu.Lock()
	defer a.profileMu.Unlock()
	if a.profiling {
		return
	}
	a.profileBuf = &bytes.Buffer{}
	if err := pprof.StartCPUProfile(a.profileBuf); err != nil {
		// Another part of the process already holds the CPU profiler --
		// net/http/pprof, a test harness, a competing agent. There is exactly
		// one per process and it is not ours to take.
		a.profileBuf = nil
		a.warnThrottled("profile_start", "profiling unavailable: %v", err)
		return
	}
	a.profiling = true
}

// stopCPUProfile ends the running profile and returns its bytes, or nil when
// discard is set or nothing was running.
func (a *Apm) stopCPUProfile(discard bool) []byte {
	a.profileMu.Lock()
	defer a.profileMu.Unlock()
	if !a.profiling {
		return nil
	}
	pprof.StopCPUProfile()
	a.profiling = false
	buf := a.profileBuf
	a.profileBuf = nil
	if discard || buf == nil {
		return nil
	}
	return buf.Bytes()
}

// flushProfile uploads the window that just ended and starts the next one.
//
// Called from the background loop rather than from Flush: StartCPUProfile and
// StopCPUProfile toggle a single process-wide profiler, so letting a caller's
// manual Flush restart it would chop the profile into unusable slivers.
func (a *Apm) flushProfile() {
	defer recoverAndLog("profile flush")
	a.profileMu.Lock()
	settings := a.profileConfig
	since := time.Since(a.lastProfileUploadAt)
	a.profileMu.Unlock()
	if !settings.Enabled {
		return
	}
	// One upload per configured interval, not per metric flush: a 30s metric
	// cadence would otherwise cut every profile in half. Tracked separately
	// from the CPU profiler's own start time so a heap-only configuration --
	// where no CPU profile is ever running -- still uploads on schedule.
	if since < settings.UploadInterval {
		return
	}
	a.profileMu.Lock()
	a.lastProfileUploadAt = time.Now()
	a.profileMu.Unlock()

	if body := a.stopCPUProfile(false); len(body) > 0 {
		a.uploadProfile(body, "cpu")
	}
	if settings.wants("heap") {
		a.uploadHeapProfile()
	}
	if settings.wants("cpu") {
		a.startCPUProfile()
	}
}

// uploadHeapProfile posts the sampled live heap.
//
// Free in Go -- the runtime keeps this profile continuously whether anyone
// reads it or not -- and it answers the question a CPU profile cannot: what is
// still holding memory. The server stores it under its own profile_type, so it
// is never merged into a CPU flamegraph.
func (a *Apm) uploadHeapProfile() {
	profile := pprof.Lookup("heap")
	if profile == nil {
		return
	}
	var buf bytes.Buffer
	if err := profile.WriteTo(&buf, 0); err != nil { // 0 == pprof binary format
		a.warnThrottled("heap_profile", "heap profile could not be written: %v", err)
		return
	}
	a.uploadProfile(buf.Bytes(), "heap")
}

func (a *Apm) fetchProfileConfig() (map[string]interface{}, error) {
	req, err := http.NewRequest(http.MethodGet, a.ConfigURL(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Collector "+a.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "roottrace_apm-go/"+Version)

	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// Bounded: this is parsed into a config that controls a profiler, and an
	// unbounded read from the network is not something to do on the strength
	// of the URL being ours.
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &statusError{
			code:       resp.StatusCode,
			detail:     string(body),
			retryAfter: resp.Header.Get("Retry-After"),
		}
	}
	var decoded map[string]interface{}
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("config response was not JSON: %w", err)
	}
	return decoded, nil
}

// uploadProfile posts pprof bytes exactly as runtime/pprof produced them.
//
// Profiles are dropped rather than retried on failure. They are large, they
// are statistical, and a lost window leaves a slightly thinner flamegraph --
// a far better outcome than a retry queue growing inside the application.
func (a *Apm) uploadProfile(body []byte, profileType string) {
	target := a.ProfilesURL() + "?service=" + url.QueryEscape(a.service) +
		"&profile_type=" + url.QueryEscape(profileType)
	if deployment := a.Deployment(); deployment != "" {
		target += "&deployment=" + url.QueryEscape(deployment)
	}
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		a.warnThrottled("profile_upload", "dropping a profile: %v", err)
		return
	}
	req.Header.Set("Authorization", "Collector "+a.token)
	// runtime/pprof already emits gzipped protobuf; the server sniffs the
	// magic bytes, so nothing here has to claim an encoding it cannot verify.
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("User-Agent", "roottrace_apm-go/"+Version)

	resp, err := a.client.Do(req)
	if err != nil {
		a.warnThrottled("profile_upload",
			"dropping a %s profile: upload to %s failed: %v", profileType, a.ProfilesURL(), err)
		return
	}
	defer resp.Body.Close()
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		a.warnThrottled("profile_upload",
			"dropping a %s profile: RootTrace returned HTTP %d: %s",
			profileType, resp.StatusCode, string(detail))
	}
}
