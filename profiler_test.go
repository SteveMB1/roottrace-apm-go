package roottrace

import (
	"encoding/json"
	"testing"
	"time"
)

// The clamp is the security boundary worth testing: these values arrive from
// the network and become a profiler inside a customer's process, so the SDK
// bounds them itself rather than trusting the control plane to have done so.

func decodeConfig(t *testing.T, body string) map[string]interface{} {
	t.Helper()
	var raw map[string]interface{}
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatalf("fixture is not valid JSON: %v", err)
	}
	return raw
}

func TestProfilingStaysOffUntilTheServerTurnsItOn(t *testing.T) {
	if clampProfileSettings(nil).Enabled {
		t.Error("a nil config enabled profiling")
	}
	if clampProfileSettings(map[string]interface{}{}).Enabled {
		t.Error("an empty config enabled profiling")
	}
}

func TestATenKilohertzSampleRateComesBackBounded(t *testing.T) {
	got := clampProfileSettings(decodeConfig(t, `{"sample_rate_hz":10000}`))
	if got.SampleRateHz != 200 {
		t.Errorf("sample_rate_hz = %d, want 200", got.SampleRateHz)
	}
	got = clampProfileSettings(decodeConfig(t, `{"sample_rate_hz":0}`))
	if got.SampleRateHz != 10 {
		t.Errorf("sample_rate_hz = %d, want 10", got.SampleRateHz)
	}
}

func TestANonNumericSettingFallsBackToTheDefault(t *testing.T) {
	// JSON numbers decode as float64; a string is a malformed response, and
	// the default is safer than the zero value.
	got := clampProfileSettings(decodeConfig(t, `{"sample_rate_hz":"fast"}`))
	if got.SampleRateHz != 100 {
		t.Errorf("sample_rate_hz = %d, want the 100 default", got.SampleRateHz)
	}
}

func TestUploadIntervalIsBounded(t *testing.T) {
	got := clampProfileSettings(decodeConfig(t, `{"upload_interval_seconds":100000}`))
	if got.UploadInterval != 900*time.Second {
		t.Errorf("upload interval = %v, want 900s", got.UploadInterval)
	}
	got = clampProfileSettings(decodeConfig(t, `{"upload_interval_seconds":1}`))
	if got.UploadInterval != 15*time.Second {
		t.Errorf("upload interval = %v, want 15s", got.UploadInterval)
	}
}

func TestUnknownProfileTypesAreDropped(t *testing.T) {
	got := clampProfileSettings(decodeConfig(t, `{"profile_types":["cpu","heap","cursed"]}`))
	if !got.wants("cpu") || !got.wants("heap") {
		t.Errorf("types = %v, want cpu and heap", got.Types)
	}
	if got.wants("cursed") {
		t.Error("an unknown profile type survived the clamp")
	}
	// Dropping every type still has to leave something usable.
	got = clampProfileSettings(decodeConfig(t, `{"profile_types":["cursed"]}`))
	if len(got.Types) != 1 || !got.wants("cpu") {
		t.Errorf("types = %v, want the cpu fallback", got.Types)
	}
	// Go does not do wall-clock profiles, so the server offering one is not a
	// reason to start something this SDK cannot produce.
	got = clampProfileSettings(decodeConfig(t, `{"profile_types":["wall"]}`))
	if got.wants("wall") {
		t.Error("wall survived the clamp in a SDK that cannot measure it")
	}
}

func TestARealConfigResponseParsesToItsTopLevelValues(t *testing.T) {
	// The shape GET /api/apm/config actually returns. `bounds` carries a
	// nested "sample_rate_hz" object, so anything scanning for the key rather
	// than reading the structure would pick up the wrong one.
	raw := decodeConfig(t, `{
		"service":"checkout-api","source":"environment",
		"bounds":{"sample_rate_hz":{"min":10,"max":200}},
		"profiling_enabled":true,"sample_rate_hz":50,
		"upload_interval_seconds":60,"profile_types":["cpu","heap"]
	}`)
	got := clampProfileSettings(raw)
	if !got.Enabled {
		t.Error("profiling_enabled was not read")
	}
	if got.SampleRateHz != 50 {
		t.Errorf("sample_rate_hz = %d, want the top-level 50", got.SampleRateHz)
	}
	if got.UploadInterval != 60*time.Second {
		t.Errorf("upload interval = %v, want 60s", got.UploadInterval)
	}
}

func TestConfigURLNamesTheServiceAndNothingElse(t *testing.T) {
	// Scope comes from the collector token server-side; the SDK cannot ask for
	// another environment's settings even if it wanted to.
	a := &Apm{apiURL: "https://api.example/api", service: "my svc"}
	if got := a.ConfigURL(); got != "https://api.example/api/apm/config?service=my+svc" {
		t.Errorf("ConfigURL() = %q", got)
	}
	if got := a.ProfilesURL(); got != "https://api.example/api/apm/profiles" {
		t.Errorf("ProfilesURL() = %q", got)
	}
}

func TestProfilingIsFalseOnANilWrapper(t *testing.T) {
	var a *Apm
	if a.Profiling() {
		t.Error("a nil wrapper reported that it was profiling")
	}
}
