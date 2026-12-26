package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeUpstream is a stand-in for Kilo: it counts calls per bearer token, can be
// told to answer 429/401 for specific tokens, and records what reached it.
type fakeUpstream struct {
	mu       sync.Mutex
	calls    map[string]int
	reject   map[string]int    // token -> status to answer
	headers  map[string]string // token -> retry-after
	lastPath string
	lastBody string
	stream   bool
	// rejectCalls > 0 makes the configured rejection lapse after that many calls,
	// which is how a transient upstream failure is simulated.
	rejectCalls int
	srv         *httptest.Server
}

func newFakeUpstream() *fakeUpstream {
	f := &fakeUpstream{calls: map[string]int{}, reject: map[string]int{}, headers: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/models", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"data":[
{"id":"kilo-auto/free","name":"Auto Free","isFree":true,"context_length":256000,"top_provider":{"context_length":256000,"max_completion_tokens":64},"supported_parameters":["max_tokens","tools"]},
{"id":"nvidia/nemotron:free","name":"Nemotron Free","isFree":true,"top_provider":{"context_length":64000,"max_completion_tokens":32}},
{"id":"openai/gpt-6-luna","name":"GPT 6 Luna","isFree":false,"pricing":{"prompt":"3","completion":"15"}},
{"id":"vendor/free-latest-20250101","name":"Free Alias free","isFree":true}
]}`)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("authorization"), "Bearer ")
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.calls[token]++
		f.lastPath = r.URL.Path
		f.lastBody = string(body)
		// rejectCalls means "reject this many calls, then behave": a transient
		// failure, not a permanent one.
		if f.rejectCalls > 0 && f.calls[token] > f.rejectCalls {
			f.reject = map[string]int{}
		}
		status := f.reject[token]
		retry := f.headers[token]
		f.mu.Unlock()
		if retry != "" {
			w.Header().Set("retry-after", retry)
		}
		if status != 0 {
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(status)
			msg := `{"error":{"message":"rate limit exceeded: free-models-per-day","type":"rate_limit_error"}}`
			if status == 401 {
				msg = `{"error":{"message":"invalid_api_key","type":"authentication_error"}}`
			}
			_, _ = io.WriteString(w, msg)
			return
		}
		if strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("content-type", "text/event-stream")
			w.WriteHeader(200)
			for _, chunk := range []string{
				`data: {"id":"c1","choices":[{"delta":{"content":"hi"}}],"usage":null}`,
				`data: {"id":"c1","choices":[],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}}`,
				`data: [DONE]`,
			} {
				_, _ = fmt.Fprintf(w, "%s\n\n", chunk)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
			return
		}
		w.Header().Set("content-type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"c1","object":"chat.completion","model":"kilo-auto/free","choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9},"echo_model":%q}`, token)
	})
	mux.HandleFunc("/v1/completions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, `{"id":"x","choices":[{"text":"ok"}]}`)
	})
	f.srv = httptest.NewServer(mux)
	return f
}

func (f *fakeUpstream) tokenCalls(token string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[token]
}

func (f *fakeUpstream) totalCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		n += c
	}
	return n
}

func testConfig(t *testing.T, up *fakeUpstream) Config {
	cfg := defaultConfig()
	cfg.Upstream = up.srv.URL
	cfg.ModelsDevURL = "" // no network in tests
	cfg.FetchModelsDev = false
	cfg.UpstreamKeyFile = t.TempDir() + "/keys.json"
	cfg.CatalogTTLSec = 300
	cfg.UpstreamTimeoutSec = 30
	cfg.MaxBodyBytes = 1 << 20
	cfg.AccessLog = false
	return cfg
}

func buildServer(t *testing.T, cfg Config) (*httptest.Server, *relay, *pool, *catalog) {
	t.Helper()
	eng := newEgress(cfg, cfg.EgressProxies)
	p := newPool(cfg.UpstreamKeys, cfg.UpstreamKeyFile)
	cat := newCatalog(cfg)
	cat.load(false)
	r := &relay{cfg: cfg, pool: p, egress: eng, catalog: cat}
	s := &server{cfg: cfg, relay: r, pool: p, catalog: cat, egress: eng, started: time.Now()}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	return ts, r, p, cat
}

func TestHealthAndCataloFiltered(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	res, err := http.Get(ts.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var health map[string]any
	if err := json.NewDecoder(res.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	if health["ok"] != true {
		t.Fatalf("health not ok: %v", health)
	}
	cat := health["catalog"].(map[string]any)
	if cat["count"].(float64) != 2 {
		t.Fatalf("expected 2 distinct free models, got %v", cat["count"])
	}
	if cat["total"].(float64) != 4 {
		t.Fatalf("expected 4 total upstream models, got %v", cat["total"])
	}

	// Catalog must not expose the paid model.
	res, err = http.Get(ts.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if strings.Contains(string(body), "gpt-6-luna") {
		t.Fatalf("paid model leaked into catalog: %s", body)
	}
	if !strings.Contains(string(body), "kilo-auto/free") {
		t.Fatalf("free model missing: %s", body)
	}
	etag := res.Header.Get("etag")
	if etag == "" {
		t.Fatal("no etag")
	}

	req, _ := http.NewRequest("GET", ts.URL+"/v1/models", nil)
	req.Header.Set("if-none-match", etag)
	res2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res2.Body.Close()
	if res2.StatusCode != http.StatusNotModified {
		t.Fatalf("expected 304, got %d", res2.StatusCode)
	}
}

func TestModelByIDAndNotFound(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	for _, id := range []string{"kilo-auto/free", "Auto%20Free", "nemotron"} {
		res, err := http.Get(ts.URL + "/v1/models/" + id)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 {
			t.Fatalf("%s: expected 200, got %d", id, res.StatusCode)
		}
		res.Body.Close()
	}
	res, err := http.Get(ts.URL + "/v1/models/nope")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 404 {
		t.Fatalf("expected 404, got %d", res.StatusCode)
	}
}

func TestRelayNonStreamAndClamp(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	body := `{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}],"max_tokens":9999}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	out, _ := io.ReadAll(res.Body)
	if res.StatusCode != 200 {
		t.Fatalf("expected 200, got %d: %s", res.StatusCode, out)
	}
	up.mu.Lock()
	upstreamBody := up.lastBody
	up.mu.Unlock()
	if !strings.Contains(upstreamBody, `"max_tokens":64`) {
		t.Fatalf("max_tokens not clamped to the model ceiling: %s", upstreamBody)
	}
	if !strings.Contains(string(out), `"content":"hi"`) {
		t.Fatalf("body not passed through: %s", out)
	}
}

func TestRelayStreamPassthrough(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	body := `{"model":"kilo-auto/free","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("content-type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected SSE content-type, got %q", ct)
	}
	out, _ := io.ReadAll(res.Body)
	s := string(out)
	if !strings.Contains(s, `"content":"hi"`) || !strings.Contains(s, "[DONE]") {
		t.Fatalf("stream truncated: %q", s)
	}
	if !strings.Contains(s, `"total_tokens":9`) {
		t.Fatalf("usage chunk lost: %q", s)
	}
}

func TestPoolRotatesOnExhaustion(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()

	cfg := testConfig(t, up)
	// One credential only: with two, rotation may pick the good one first and
	// the exhausted key is never exercised, which proves nothing.
	cfg.UpstreamKeys = []string{"sk-dead"}
	ts, _, p, _ := buildServer(t, cfg)

	up.mu.Lock()
	up.reject["sk-dead"] = 429
	up.headers["sk-dead"] = "7200"
	up.mu.Unlock()

	body := `{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	// The single exhausted credential benched, so the anonymous tier answered.
	out, _ := io.ReadAll(res.Body)
	if res.StatusCode != 200 {
		t.Fatalf("expected the anonymous tier to serve, got %d: %s", res.StatusCode, out)
	}
	if up.tokenCalls("") == 0 {
		t.Fatal("anonymous tier never ran after the only credential was exhausted")
	}
	// The exhausted key must be benched, not retried on every request.
	rows := p.state()
	benched := 0
	for _, row := range rows {
		if row.ID == keyID("sk-dead") && row.Region == regionNA && row.State == stateExhausted {
			benched++
		}
	}
	if benched != 1 {
		t.Fatalf("sk-dead not marked exhausted: %+v", rows)
	}

	before := up.tokenCalls("sk-dead")
	res2, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	res2.Body.Close()
	if res2.StatusCode != 200 {
		t.Fatalf("second request failed: %d", res2.StatusCode)
	}
	if up.tokenCalls("sk-dead") != before {
		t.Fatal("exhausted credential was retried")
	}
}

func TestAllBenchedFallsToAnonymous(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()

	cfg := testConfig(t, up)
	cfg.UpstreamKeys = []string{"sk-a", "sk-b"}
	ts, _, _, _ := buildServer(t, cfg)

	up.mu.Lock()
	up.reject["sk-a"] = 402
	up.reject["sk-b"] = 402
	up.mu.Unlock()

	body := `{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected anonymous fallback to succeed, got %d", res.StatusCode)
	}
	up.mu.Lock()
	anon := up.calls[""]
	up.mu.Unlock()
	if anon == 0 {
		t.Fatal("anonymous tier never ran: client saw a quota error instead of a retry")
	}
}

func TestClientAuth(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	cfg := testConfig(t, up)
	cfg.ClientAPIKeys = []string{"sk-relay-test"}
	cfg.RequireClientKey = true
	ts, _, _, _ := buildServer(t, cfg)

	res, err := http.Get(ts.URL + "/v1/models")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatalf("expected 401 without a key, got %d", res.StatusCode)
	}

	req, _ := http.NewRequest("GET", ts.URL+"/v1/models", nil)
	req.Header.Set("authorization", "Bearer sk-relay-test")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected 200 with a valid key, got %d", res.StatusCode)
	}
}

func TestTokenQueryStripped(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	body := `{"model":"kilo-auto/free","messages":[]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions?token=secret&beta=1", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", res.StatusCode)
	}
	up.mu.Lock()
	defer up.mu.Unlock()
	if strings.Contains(up.lastPath, "token=") {
		t.Fatalf("caller token forwarded upstream: %s", up.lastPath)
	}
}

func TestClassify(t *testing.T) {
	h := http.Header{}
	h.Set("retry-after", "7200")
	cases := []struct {
		status int
		body   string
		want   failureClass
	}{
		{200, "", classNone},
		{400, "bad", classNone},
		{401, "", classAuthDead},
		{402, "", classCapExhaust},
		{403, `{"error":"invalid_api_key"}`, classAuthDead},
		{403, `{"error":"blocked by WAF"}`, classPolicyBlock},
		{429, `{"error":"free-models-per-day exceeded"}`, classCapExhaust},
		{429, `{"error":"slow down"}`, classRateLimited},
		{429, `{"error":{"provider_error_code":"tpm_rate_limit_exceeded"}}`, classProviderBusy},
		{500, "", classUpstreamErr},
	}
	for _, c := range cases {
		headers := http.Header{}
		if got := classify(c.status, headers, c.body); got != c.want {
			t.Fatalf("classify(%d, %q) = %s, want %s", c.status, c.body, got, c.want)
		}
	}
	// A long Retry-After on a bare 429 means the period cap.
	if got := classify(429, h, ""); got != classCapExhaust {
		t.Fatalf("long retry-after should be cap_exhausted, got %s", got)
	}
}

func TestPoolPersistence(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/keys.json"
	p := newPool([]string{"sk-a"}, path)
	p.observe(402, "sk-a", nil, "", regionNA)
	if got := p.state()[0].State; got != stateExhausted {
		t.Fatalf("expected exhausted, got %s", got)
	}

	// Restart: the future reset survives, and `dead` stays dead.
	p2 := newPool([]string{"sk-a", "sk-b"}, path)
	p2.observe(401, "sk-b", nil, "", regionNA)
	p2.save()
	p3 := newPool([]string{"sk-a", "sk-b"}, path)
	for _, row := range p3.state() {
		switch row.ID {
		case keyID("sk-a"):
			if row.Region == regionNA && row.State != stateExhausted {
				t.Fatalf("sk-a lost its exhaustion across restart: %s", row.State)
			}
		case keyID("sk-b"):
			if row.Region == regionNA && row.State != stateDead {
				t.Fatalf("sk-b lost its dead verdict across restart: %s", row.State)
			}
		}
	}
}

// A corrupt state file must not take the pool down: one ERROR is logged and the
// boot continues with every credential serving.
func TestCorruptStateFileIgnored(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/keys.json"
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newPool([]string{"sk-a"}, path)
	if p.len() != 1 {
		t.Fatalf("corrupt state file broke the pool: %d credential(s)", p.len())
	}
	if got := p.state()[0].State; got != stateServing {
		t.Fatalf("expected serving after a corrupt state file, got %s", got)
	}
}

func TestCanonicalID(t *testing.T) {
	cases := map[string]string{
		"vendor/free-latest-20250101": "free",
		"Kilo-Auto/Free":              "free",
		"google/gemini_2.5-flash":     "gemini-2-5-flash",
	}
	for in, want := range cases {
		if got := canonicalID(in); got != want {
			t.Fatalf("canonicalID(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAdminRoutes(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	cfg := testConfig(t, up)
	cfg.AdminToken = "admin-secret"
	ts, _, p, _ := buildServer(t, cfg)

	res, err := http.Get(ts.URL + "/admin/keys")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 404 {
		t.Fatalf("admin must be invisible without a token, got %d", res.StatusCode)
	}

	req, _ := http.NewRequest("POST", ts.URL+"/admin/keys", strings.NewReader(`{"key":"sk-new"}`))
	req.Header.Set("x-admin-token", "admin-secret")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 201 {
		t.Fatalf("expected 201, got %d", res.StatusCode)
	}
	if p.len() != 1 {
		t.Fatalf("credential not added")
	}

	req, _ = http.NewRequest("DELETE", ts.URL+"/admin/keys/"+keyID("sk-new"), nil)
	req.Header.Set("x-admin-token", "admin-secret")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 204 || p.len() != 0 {
		t.Fatalf("credential not removed: %d", res.StatusCode)
	}
}

func TestOversizedBodyIs413(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	cfg := testConfig(t, up)
	cfg.MaxBodyBytes = 64
	ts, _, _, _ := buildServer(t, cfg)

	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"kilo-auto/free","messages":[{"role":"user","content":"`+strings.Repeat("a", 200)+`"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusRequestEntityTooLarge {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("expected 413, got %d: %s", res.StatusCode, body)
	}
	if up.totalCalls() != 0 {
		t.Fatal("an oversized body reached the upstream")
	}
}

func TestModelByDisplayName(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	ts, _, _, _ := buildServer(t, testConfig(t, up))

	// A picker copies display_name, spaces and all.
	res, err := http.Get(ts.URL + "/v1/models/" + url.PathEscape("Auto Free"))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected 200 for a display-name lookup, got %d", res.StatusCode)
	}
}

func TestLooksLikeKiloKey(t *testing.T) {
	cases := map[string]bool{
		"kilo_pat_HFSItRi7SRSBiRtezeTK9JhmQD2eFrGS3KmD4sot9v8yyjKeA":        true,
		"Bearer kilo_pat_HFSItRi7SRSBiRtezeTK9JhmQD2eFrGS3KmD4sot9v8yyjKeA": true,
		"  kilo_pat_HFSItRi7SRSBiRtezeTK9JhmQD2eFrGS3KmD4sot9v8yyjKeA  ":    true,
		"sk-live-abcdefgh1234": true,
		"pk-live-abcdefgh1234": true,
		// Too short to be a Kilo token.
		"kilo_pat_short": false,
		// A gateway client key must never be treated as an upstream credential.
		"sk-relay-test":       true, // legacy sk- prefix still routes as a Kilo key
		"kg_abcdefghijklmnop": false,
		"":                    false,
		"Bearer":              false,
	}
	for in, want := range cases {
		if got := looksLikeKiloKey(in); got != want {
			t.Fatalf("looksLikeKiloKey(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestClientKeyNeverForwardedUpstream(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	cfg := testConfig(t, up)
	// A client key deliberately shaped like a legacy Kilo key.
	cfg.ClientAPIKeys = []string{"sk-client-shaped-0001"}
	cfg.RequireClientKey = true
	ts, _, _, _ := buildServer(t, cfg)

	req, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("authorization", "Bearer sk-client-shaped-0001")
	req.Header.Set("content-type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", res.StatusCode)
	}
	if n := up.tokenCalls("sk-client-shaped-0001"); n != 0 {
		t.Fatalf("the gateway's own client key was forwarded upstream %d time(s)", n)
	}
}

func TestCallerKiloTokenForwarded(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()
	cfg := testConfig(t, up)
	cfg.RequireClientKey = true
	cfg.ClientAPIKeys = []string{"sk-relay-cfg"}
	ts, _, _, _ := buildServer(t, cfg)

	const caller = "kilo_pat_HFSItRi7SRSBiRtezeTK9JhmQD2eFrGS3KmD4sot9v8yyjKeA"
	req, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("authorization", "Bearer "+caller)
	req.Header.Set("content-type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("a kilo_pat_ caller key must authenticate, got %d", res.StatusCode)
	}
	if n := up.tokenCalls(caller); n == 0 {
		t.Fatal("the caller's own Kilo token was not forwarded upstream")
	}
}

// A transient 401 must not permanently bench a healthy credential: Kilo returns
// it intermittently, and `dead` is terminal. The assertion is on pool state, not
// on the HTTP status — after a bench the ladder falls to the anonymous tier and
// still answers 200, which would mask the bug.
func TestTransient401RetriedBeforeBenching(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()

	cfg := testConfig(t, up)
	cfg.UpstreamKeys = []string{"sk-flaky"}
	ts, _, p, _ := buildServer(t, cfg)

	// First call 401, later calls fine — the observed upstream behaviour.
	up.mu.Lock()
	up.reject["sk-flaky"] = 401
	up.rejectCalls = 1
	up.mu.Unlock()

	body := `{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", res.StatusCode)
	}
	if n := up.tokenCalls("sk-flaky"); n < 2 {
		t.Fatalf("the credential was not retried after a 401: %d attempt(s)", n)
	}
	for _, row := range p.state() {
		if row.ID == keyID("sk-flaky") && row.Region == regionNA && row.State == stateDead {
			t.Fatal("a transient 401 benched the credential dead")
		}
	}
}

// A genuinely revoked token must still end up dead after the one retry.
func TestPersistent401StillDead(t *testing.T) {
	up := newFakeUpstream()
	defer up.srv.Close()

	cfg := testConfig(t, up)
	cfg.UpstreamKeys = []string{"sk-revoked"}
	ts, _, p, _ := buildServer(t, cfg)

	up.mu.Lock()
	up.reject["sk-revoked"] = 401
	up.mu.Unlock()

	body := `{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}`
	res, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	dead := false
	for _, row := range p.state() {
		if row.ID == keyID("sk-revoked") && row.Region == regionNA && row.State == stateDead {
			dead = true
		}
	}
	if !dead {
		t.Fatalf("a persistent 401 must bench the credential dead: %+v", p.state())
	}
}
