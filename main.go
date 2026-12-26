// kilo-relay-go — Kilo Code free-tier rotator in Go, single file, lightweight.
//
// One binary, one config file, no dependencies beyond the standard library.
// Exposes the OpenAI-compatible wire (/v1/models, /v1/chat/completions,
// /v1/completions, /v1/responses, /v1/embeddings) in front of Kilo's gateway,
// rotating free-tier credentials and egress exits so a client never sees an
// upstream quota error.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const version = "1.0.0"

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

// Egress modes, per lane. `direct` = the box's own IP, `proxy` = the HTTP
// CONNECT pool (WARP or any cheap proxy), `auto` = proxy pool with direct
// fallback, `sticky` = small hot subset of the pool that fills one exit's
// quota before moving on.
const (
	egressDirect = "direct"
	egressProxy  = "proxy"
	egressAuto   = "auto"
	egressSticky = "sticky"
)

// Config is the whole runtime surface. Every field has a default; a missing
// config file is not an error (the gateway then runs from env alone).
type Config struct {
	Listen       string `json:"listen"`         // ":8080"
	Upstream     string `json:"upstream"`       // https://api.kilo.ai/api/gateway
	ModelsDevURL string `json:"models_dev_url"` // https://models.dev/api.json

	// UpstreamKilokKeys: Kilo credentials rotated for free-tier traffic.
	UpstreamKeys    []string `json:"upstream_keys"`
	UpstreamKeyFile string   `json:"upstream_key_file"` // default ~/.kilo-relay/keys.json

	// Client auth. Empty ClientAPIKeys = open access (still rotator-backed).
	ClientAPIKeys    []string `json:"client_api_keys"`
	RequireClientKey bool     `json:"require_client_key"`
	AdminToken       string   `json:"admin_token"`

	// Egress.
	EgressProxies     []string `json:"egress_proxies"`
	EgressProxiesFile string   `json:"egress_proxies_file"`
	AnonEgress        string   `json:"anon_egress"` // proxy|direct|auto|sticky
	KeyEgress         string   `json:"key_egress"`  // direct|proxy|auto
	EgressMaxAttempts int      `json:"egress_max_attempts"`
	StickyPoolSize    int      `json:"sticky_pool_size"`
	EgressTimeoutSec  int      `json:"egress_timeout_sec"`

	// Upstream behaviour.
	UpstreamTimeoutSec int    `json:"upstream_timeout_sec"`
	MaxBodyBytes       int64  `json:"max_body_bytes"`
	CatalogTTLSec      int    `json:"catalog_ttl_sec"`
	FetchModelsDev     bool   `json:"fetch_models_dev"`
	AccessLog          bool   `json:"access_log"`
	CORSOrigin         string `json:"cors_origin"`
	RetryMaxAttempts   int    `json:"retry_max_attempts"` // global ladder ceiling
}

func defaultConfig() Config {
	return Config{
		Listen:             ":8080",
		Upstream:           "https://api.kilo.ai/api/gateway",
		ModelsDevURL:       "https://models.dev/api.json",
		UpstreamKeyFile:    defaultKeyFile(),
		AnonEgress:         egressAuto,
		KeyEgress:          egressDirect,
		EgressMaxAttempts:  0,
		StickyPoolSize:     5,
		EgressTimeoutSec:   30,
		UpstreamTimeoutSec: 900,
		MaxBodyBytes:       32 << 20,
		CatalogTTLSec:      300,
		FetchModelsDev:     true,
		CORSOrigin:         "*",
		RetryMaxAttempts:   0,
	}
}

func defaultKeyFile() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ".kilo-relay/keys.json"
	}
	return filepath.Join(home, ".kilo-relay", "keys.json")
}

// loadConfig reads the JSON file (if present), then applies environment
// overrides. Env wins so a systemd unit can flip one value without editing the
// file.
func loadConfig(path string) (Config, error) {
	cfg := defaultConfig()
	if path == "" {
		path = os.Getenv("KILO_RELAY_CONFIG")
	}
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return cfg, err
			}
		} else if err := json.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("config %s: %w", path, err)
		}
	}
	applyEnv(&cfg)
	if cfg.EgressProxiesFile != "" {
		cfg.EgressProxies = readProxyFile(cfg.EgressProxiesFile)
	}
	var keyFileKeys []string
	if cfg.UpstreamKeyFile != "" {
		keyFileKeys = readKeyFile(cfg.UpstreamKeyFile)
	}
	cfg.UpstreamKeys = dedupe(append(cfg.UpstreamKeys, keyFileKeys...))
	cfg.ClientAPIKeys = dedupe(cfg.ClientAPIKeys)
	cfg.EgressProxies = dedupe(cfg.EgressProxies)
	return cfg, nil
}

func applyEnv(cfg *Config) {
	str := func(key string, dst *string) {
		if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
			*dst = strings.TrimSpace(v)
		}
	}
	list := func(key string, dst *[]string) {
		if v, ok := os.LookupEnv(key); ok {
			if items := splitList(v); len(items) > 0 {
				*dst = items
			}
		}
	}
	num := func(key string, dst *int) {
		if v, ok := os.LookupEnv(key); ok {
			if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				*dst = n
			}
		}
	}
	boolean := func(key string, dst *bool) {
		if v, ok := os.LookupEnv(key); ok {
			*dst = truthy(v)
		}
	}
	str("LISTEN", &cfg.Listen)
	str("HOST", nil) // see below
	if host, ok := os.LookupEnv("HOST"); ok && strings.TrimSpace(host) != "" {
		port := ":8080"
		if i := strings.LastIndex(cfg.Listen, ":"); i >= 0 {
			port = cfg.Listen[i:]
		}
		cfg.Listen = strings.TrimSpace(host) + port
	}
	str("PORT", nil)
	if port, ok := os.LookupEnv("PORT"); ok && strings.TrimSpace(port) != "" {
		host := ""
		if i := strings.LastIndex(cfg.Listen, ":"); i >= 0 {
			host = cfg.Listen[:i]
		}
		cfg.Listen = host + ":" + strings.TrimSpace(port)
	}
	str("KILO_UPSTREAM", &cfg.Upstream)
	str("UPSTREAM", &cfg.Upstream)
	str("MODELS_DEV_URL", &cfg.ModelsDevURL)
	str("CLIENT_API_KEY", nil)
	list("CLIENT_API_KEYS", &cfg.ClientAPIKeys)
	if v := strings.TrimSpace(os.Getenv("CLIENT_API_KEY")); v != "" {
		cfg.ClientAPIKeys = dedupe(append(cfg.ClientAPIKeys, splitList(v)...))
	}
	boolean("REQUIRE_CLIENT_KEY", &cfg.RequireClientKey)
	boolean("REQUIRE_KEY", &cfg.RequireClientKey)
	str("ADMIN_TOKEN", &cfg.AdminToken)
	list("KILO_KEYS", &cfg.UpstreamKeys)
	list("UPSTREAM_KEYS", &cfg.UpstreamKeys)
	str("EGRESS_PROXIES_FILE", &cfg.EgressProxiesFile)
	list("EGRESS_PROXIES", &cfg.EgressProxies)
	str("ANON_EGRESS", &cfg.AnonEgress)
	str("KEY_EGRESS", &cfg.KeyEgress)
	str("AUTH_EGRESS", &cfg.KeyEgress)
	num("EGRESS_MAX_ATTEMPTS", &cfg.EgressMaxAttempts)
	num("STICKY_POOL_SIZE", &cfg.StickyPoolSize)
	num("ANON_STICKY_POOL_SIZE", &cfg.StickyPoolSize)
	num("EGRESS_TIMEOUT_SEC", &cfg.EgressTimeoutSec)
	num("UPSTREAM_TIMEOUT_SEC", &cfg.UpstreamTimeoutSec)
	num("UPSTREAM_TIMEOUT_MS", nil)
	if v, ok := os.LookupEnv("UPSTREAM_TIMEOUT_MS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.UpstreamTimeoutSec = max(1, n/1000)
		}
	}
	num("MAX_BODY_BYTES", nil)
	if v, ok := os.LookupEnv("MAX_BODY_BYTES"); ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			cfg.MaxBodyBytes = n
		}
	}
	num("CATALOG_TTL_SEC", &cfg.CatalogTTLSec)
	num("CATALOG_TTL_MS", nil)
	if v, ok := os.LookupEnv("CATALOG_TTL_MS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.CatalogTTLSec = max(10, n/1000)
		}
	}
	boolean("FETCH_MODELS_DEV", &cfg.FetchModelsDev)
	boolean("ACCESS_LOG", &cfg.AccessLog)
	str("CORS_ORIGIN", &cfg.CORSOrigin)
	num("RETRY_MAX_ATTEMPTS", &cfg.RetryMaxAttempts)

	cfg.AnonEgress = normaliseEgress(cfg.AnonEgress, egressAuto)
	cfg.KeyEgress = normaliseEgress(cfg.KeyEgress, egressDirect)
	cfg.Upstream = strings.TrimRight(cfg.Upstream, "/")
}

func normaliseEgress(v, fallback string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case egressDirect:
		return egressDirect
	case egressProxy, "warp":
		return egressProxy
	case egressAuto:
		return egressAuto
	case egressSticky:
		return egressSticky
	}
	return fallback
}

func splitList(v string) []string {
	fields := strings.FieldsFunc(v, func(r rune) bool {
		return r == ',' || r == '\n' || r == ' ' || r == '\t'
	})
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func dedupe(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := in[:0]
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func truthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func readProxyFile(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, "http://") && !strings.HasPrefix(line, "https://") {
			line = "http://" + line
		}
		if _, err := url.Parse(line); err == nil {
			out = append(out, line)
		}
	}
	return out
}

// keyFile is the persisted pool: credentials plus per-(key, region) state, so
// a restart preserves a future reset and `dead` stays dead.
type keyFile struct {
	Keys   []string             `json:"keys"`
	States map[string]keyRecord `json:"states,omitempty"`
}

func readKeyFile(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var kf keyFile
	if err := json.Unmarshal(raw, &kf); err == nil {
		return kf.Keys
	}
	// Truncated file: salvage closed credential-looking literals rather than
	// starting with none.
	re := regexp.MustCompile(`"((?:sk|pk|kg)-[^"\\]{4,})"`)
	var out []string
	for _, m := range re.FindAllStringSubmatch(string(raw), -1) {
		out = append(out, m[1])
	}
	if len(out) > 0 {
		log.Printf("WARN recovered %d credential(s) from unreadable %s", len(out), path)
	}
	return out
}

// ---------------------------------------------------------------------------
// HTTP clients and egress
// ---------------------------------------------------------------------------

// egress owns the outbound clients: one direct client and one per proxy exit.
// Clients are built once at boot, so no per-request allocation and no leaked
// idle connections; a proxy that fails is scored and demoted by decay.
type egress struct {
	direct    *http.Client
	exits     []*exit
	byURL     map[string]*exit
	anonMode  string
	keyMode   string
	maxAtt    int
	sticky    int
	mu        sync.Mutex
	cursor    int
	active    []int
	actCur    int
	failures  map[string]*failureScore
	lastDecay time.Time
}

type exit struct {
	url      string
	client   *http.Client
	mu       sync.Mutex
	failures float64
	lastFail time.Time
}

type failureScore struct{ score float64 }

const (
	rotateStatusTimeout = 599 // synthetic: transport failure
	failureDecayEvery   = 30 * time.Second
	failureHalfLife     = 2 * time.Minute
)

func newEgress(cfg Config, proxies []string) *egress {
	transport := func(proxyURL string) http.RoundTripper {
		dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		tr := &http.Transport{
			DialContext:           dialer.DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          32,
			MaxIdleConnsPerHost:   8,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
			ResponseHeaderTimeout: 0,
			TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		}
		if proxyURL != "" {
			if u, err := url.Parse(proxyURL); err == nil {
				tr.Proxy = http.ProxyURL(u)
				// A tunnel is per-connection; keep-alive across a rotating proxy
				// pool is a correctness hazard, so tunnels are not reused.
				tr.MaxIdleConnsPerHost = 2
			}
		}
		return tr
	}
	e := &egress{
		direct:    &http.Client{Transport: transport(""), Timeout: 0},
		byURL:     map[string]*exit{},
		anonMode:  cfg.AnonEgress,
		keyMode:   cfg.KeyEgress,
		maxAtt:    cfg.EgressMaxAttempts,
		sticky:    max(1, cfg.StickyPoolSize),
		failures:  map[string]*failureScore{},
		lastDecay: time.Now(),
	}
	for _, p := range proxies {
		ex := &exit{url: p, client: &http.Client{Transport: transport(p), Timeout: 0}}
		e.exits = append(e.exits, ex)
		e.byURL[p] = ex
	}
	if len(e.exits) > 0 {
		log.Printf("egress: %d prox%s configured", len(e.exits), plural(len(e.exits), "y", "ies"))
	}
	return e
}

func (e *egress) enabled() bool { return len(e.exits) > 0 }

// attempt sends one request on one exit. `pick` chooses the route.
func (e *egress) send(ctx context.Context, req *http.Request, mode string, lane int) (*http.Response, string, error) {
	switch mode {
	case egressDirect:
		resp, err := e.direct.Do(req.WithContext(ctx))
		return resp, "direct", err
	case egressProxy, egressSticky, egressAuto:
		if !e.enabled() {
			resp, err := e.direct.Do(req.WithContext(ctx))
			return resp, "direct", err
		}
	}
	order := e.order(lane)
	budget := len(order)
	if e.maxAtt > 0 {
		budget = min(e.maxAtt, len(order))
	}
	var lastErr error
	var lastResp *http.Response
	for i := 0; i < budget; i++ {
		ex := order[i]
		r := req.Clone(ctx)
		if req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, "", err
			}
			r.Body = body
		}
		resp, err := ex.client.Do(r)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ex.url, ctx.Err()
			}
			ex.noteFailure()
			lastErr = err
			continue
		}
		if rotateStatus(resp.StatusCode) && i+1 < budget {
			drain(resp)
			ex.noteFailure()
			lastResp = resp
			continue
		}
		ex.noteSuccess(resp.StatusCode)
		return resp, ex.url, nil
	}
	if mode == egressAuto || mode == egressProxy || mode == egressSticky {
		if lastResp != nil && !rotateStatus(lastResp.StatusCode) {
			return lastResp, "direct", nil
		}
		// Every exit refused or was unreachable: WARP restarting must cost
		// latency, not the request.
		log.Printf("egress: all %d exits failed, serving direct", len(e.exits))
		resp, err := e.direct.Do(req.WithContext(ctx))
		return resp, "direct", err
	}
	if lastErr != nil {
		return nil, "", lastErr
	}
	return nil, "", errors.New("all egress exits failed")
}

func (e *egress) order(startLane int) []*exit {
	n := len(e.exits)
	if n == 0 {
		return nil
	}
	e.mu.Lock()
	if e.anonMode == egressSticky {
		if len(e.active) == 0 {
			size := min(e.sticky, n)
			for i := 0; i < size; i++ {
				e.active = append(e.active, (e.cursor+i)%n)
			}
			e.cursor = (e.cursor + size) % n
		}
		lane := e.active[e.actCur%len(e.active)]
		e.actCur = (e.actCur + 1) % len(e.active)
		startLane = lane
	}
	start := ((startLane % n) + n) % n
	e.mu.Unlock()

	ordered := make([]*exit, 0, n)
	ordered = append(ordered, e.exits[start:]...)
	ordered = append(ordered, e.exits[:start]...)
	// Stable sort keeps round-robin order among equally healthy exits.
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].score() < ordered[j].score()
	})
	return ordered
}

// nextLane hands out a fresh lane for the anonymous tier, advancing the shared
// cursor so concurrent callers spread instead of queueing.
func (e *egress) nextLane() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := len(e.exits)
	if n == 0 {
		return 0
	}
	lane := e.cursor
	e.cursor = (e.cursor + 1) % n
	return lane
}

func (e *egress) replaceActiveLane(lane int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := len(e.exits)
	if n == 0 {
		return
	}
	for i, l := range e.active {
		if l == lane {
			e.active[i] = e.cursor
			e.cursor = (e.cursor + 1) % n
			return
		}
	}
}

func (ex *exit) score() float64 {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.failures > 0 && time.Since(ex.lastFail) > failureHalfLife {
		ex.failures = 0
	}
	return ex.failures
}

func (ex *exit) noteFailure() {
	ex.mu.Lock()
	ex.failures++
	ex.lastFail = time.Now()
	ex.mu.Unlock()
}

func (ex *exit) noteSuccess(status int) {
	if status >= 500 {
		return
	}
	ex.mu.Lock()
	ex.failures = 0
	ex.mu.Unlock()
}

func rotateStatus(code int) bool {
	switch code {
	case 429, 403, 502, 503, 504:
		return true
	}
	return false
}

func drain(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.CopyN(io.Discard, resp.Body, 64<<10)
	_ = resp.Body.Close()
}

func (e *egress) status() map[string]any {
	out := map[string]any{"enabled": e.enabled(), "proxies": len(e.exits), "anon": e.anonMode, "key": e.keyMode}
	if e.enabled() {
		healthy := 0
		urls := make([]string, 0, len(e.exits))
		for _, ex := range e.exits {
			urls = append(urls, redactProxy(ex.url))
			if ex.score() < 3 {
				healthy++
			}
		}
		out["healthy"] = healthy
		out["exits"] = urls
	}
	return out
}

func redactProxy(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "proxy"
	}
	return u.Redacted()
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// ---------------------------------------------------------------------------
// Credential pool: four states, per (key, region)
// ---------------------------------------------------------------------------

type keyState string

const (
	stateServing   keyState = "serving"
	stateCooling   keyState = "cooling"
	stateExhausted keyState = "exhausted"
	stateDead      keyState = "dead"
)

type region string

const (
	regionNA region = "na"
	regionEU region = "eu"
)

var allRegions = []region{regionNA, regionEU}

// failureClass is what the upstream said, independent of the state it drives.
type failureClass string

const (
	classNone         failureClass = "none"
	classRateLimited  failureClass = "rate_limited"
	classCapExhaust   failureClass = "cap_exhausted"
	classAuthDead     failureClass = "auth_dead"
	classPolicyBlock  failureClass = "policy_block"
	classUpstreamErr  failureClass = "upstream_error"
	classProviderBusy failureClass = "provider_busy"
)

const (
	rpmCooldown          = 60 * time.Second
	upstreamCooldown     = 30 * time.Second
	upstreamCooldownCap  = 5 * time.Minute
	periodFallback       = 24 * time.Hour
	periodFloor          = time.Hour
	policyCooldown       = 24 * time.Hour
	longRetryAfterSec    = 3600
	probationAfter       = 3
	probationMaxFactor   = 8
	capRejoinMargin      = 5 * time.Minute
	capRejoinSpread      = 10 * time.Minute
	capRejoinBackoffBase = 5 * time.Minute
	capRejoinBackoffMax  = time.Hour
)

var (
	capBodyRe      = regexp.MustCompile(`(?i)quota|insufficient_quota|billing|credit|exhaust|per-?day|per-?month|per-?hour|free-models|daily limit|daily-limit|monthly`)
	authBodyRe     = regexp.MustCompile(`(?i)invalid_api_key|authentication_error|invalid key|revoked`)
	providerBusyRe = regexp.MustCompile(`(?i)tpm_rate_limit_exceeded|upstream_provider_shared_pool|limit_source"?\s*:\s*"?upstream_provider`)
	resetFieldRe   = regexp.MustCompile(`(?i)"?(?:resets?_at|reset_at|resetAt|resetsAt|resets?_in|reset_in|retry_after|retryAfter)"?\s*[:=]\s*"?([^",}\s]+)"?`)
)

type keyRecord struct {
	State      keyState     `json:"state"`
	Until      int64        `json:"until,omitempty"`
	Reason     failureClass `json:"reason,omitempty"`
	ConsecFail int          `json:"consec_fail,omitempty"`
	LastClass  failureClass `json:"last_class,omitempty"`
}

func servingRecord() keyRecord {
	return keyRecord{State: stateServing, LastClass: classNone}
}

type cred struct {
	key     string
	id      string
	mu      sync.Mutex
	regions map[region]*keyRecord
}

// pool rotates upstream credentials. Records are keyed <keyId>:<region>: a Kilo
// bucket is (key × region), so an exhausted NA bucket must not bench the EU one.
type pool struct {
	mu     sync.RWMutex
	creds  []*cred
	cursor atomic.Uint64
	path   string
}

func newPool(keys []string, path string) *pool {
	p := &pool{path: path}
	for _, k := range dedupe(keys) {
		p.creds = append(p.creds, &cred{key: k, id: keyID(k), regions: map[region]*keyRecord{}})
	}
	p.restore()
	return p
}

// keyID is the stable, non-reversible identifier the admin API and the pool file
// use. It is 16 hex characters (8 bytes) because the jitter and rejoin-margin
// helpers slice it into two 8-character halves.
func keyID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return fmt.Sprintf("%x", sum[:8])
}

func (p *pool) len() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.creds)
}

func maskKey(key string) string {
	if len(key) <= 10 {
		return key[:min(3, len(key))] + "…"
	}
	return key[:6] + "…" + key[len(key)-4:]
}

// jitterFactor is a deterministic ±10%, derived from the key id so throttled
// credentials do not all wake at the same instant.
func jitterFactor(key string) float64 {
	id := keyID(key)
	n, _ := strconv.ParseUint(id[:8], 16, 64)
	return 0.9 + float64(n%21)/100
}

func capRejoinMarginFor(key string) time.Duration {
	id := keyID(key)
	n, _ := strconv.ParseUint(id[8:16], 16, 64)
	return capRejoinMargin + time.Duration(n%uint64(capRejoinSpread/time.Millisecond))*time.Millisecond
}

func capRejoinBackoff(consec int) time.Duration {
	steps := max(0, consec-1)
	d := capRejoinBackoffBase
	for i := 0; i < steps; i++ {
		d *= 2
		if d >= capRejoinBackoffMax {
			return capRejoinBackoffMax
		}
	}
	return d
}

func (c *cred) record(r region) keyRecord {
	rec, _ := c.lookup(r)
	return rec
}

// lookup is record plus "was a record ever stored", which observe needs to tell
// a pristine credential from one that just recovered.
func (c *cred) lookup(r region) (keyRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rec, ok := c.regions[r]; ok {
		return *rec, true
	}
	return servingRecord(), false
}

// setRecord writes one region's record under the credential lock.
func (c *cred) setRecord(r region, rec keyRecord) {
	c.mu.Lock()
	c.regions[r] = &rec
	c.mu.Unlock()
}

// refresh flips elapsed cooling/exhausted records back to serving. consecFail
// is retained on purpose: recovery is a probe, and a canary that fails the same
// way must double the cooldown instead of starting over.
func (p *pool) refresh(now time.Time) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, c := range p.creds {
		for _, r := range allRegions {
			rec := c.record(r)
			if (rec.State == stateCooling || rec.State == stateExhausted) && rec.Until > 0 && rec.Until <= now.UnixMilli() {
				rec.State = stateServing
				rec.Until = 0
				rec.Reason = ""
				c.setRecord(r, rec)
			}
		}
	}
}

func (p *pool) available(r region) []*cred {
	p.refresh(time.Now())
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]*cred, 0, len(p.creds))
	for _, c := range p.creds {
		if c.record(r).State == stateServing {
			out = append(out, c)
		}
	}
	return out
}

// anySpendable reports whether a credential can serve in a lane this box can
// actually reach. With no EU exits, an `available("eu")` row for an NA-exhausted
// key is unspendable, and gating on it would strand the request instead of
// letting it fall to the anonymous tier.
func (p *pool) anySpendable(euReachable bool) bool {
	p.refresh(time.Now())
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, c := range p.creds {
		if c.record(regionNA).State == stateServing {
			return true
		}
		if euReachable && c.record(regionEU).State == stateServing {
			return true
		}
	}
	return false
}

func (p *pool) anyAvailable() bool {
	p.refresh(time.Now())
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, c := range p.creds {
		for _, r := range allRegions {
			if c.record(r).State == stateServing {
				return true
			}
		}
	}
	return false
}

// next picks the next serving credential in a region, ordered by a stable hash
// of the key id so ordering does not churn as keys are added or removed.
func (p *pool) next(r region, skip map[string]bool) *cred {
	avail := p.available(r)
	if len(avail) == 0 {
		return nil
	}
	sort.SliceStable(avail, func(i, j int) bool { return avail[i].id < avail[j].id })
	n := p.cursor.Add(1) - 1
	for i := 0; i < len(avail); i++ {
		c := avail[(int(n)+i)%len(avail)]
		if skip == nil || !skip[c.key] {
			return c
		}
	}
	return nil
}

// retryAt is the earliest future recovery across cooling/exhausted records, or
// zero when nothing recovers. `dead` is excluded: it would report a bogus ETA
// forever.
func (p *pool) retryAt() time.Time {
	now := time.Now()
	p.refresh(now)
	p.mu.RLock()
	defer p.mu.RUnlock()
	var earliest int64
	for _, c := range p.creds {
		for _, r := range allRegions {
			rec := c.record(r)
			if rec.State != stateCooling && rec.State != stateExhausted {
				continue
			}
			if rec.Until <= now.UnixMilli() {
				continue
			}
			if earliest == 0 || rec.Until < earliest {
				earliest = rec.Until
			}
		}
	}
	if earliest == 0 {
		return time.Time{}
	}
	return time.UnixMilli(earliest)
}

func retryAfterSeconds(headers http.Header) (int, bool) {
	raw := strings.TrimSpace(headers.Get("retry-after"))
	if raw == "" {
		return 0, false
	}
	if n, err := strconv.ParseFloat(raw, 64); err == nil {
		return int(n), true
	}
	if at, err := http.ParseTime(raw); err == nil {
		return int(max(0, time.Until(at).Seconds())), true
	}
	return 0, false
}

func remainingIsZero(headers http.Header) bool {
	return strings.TrimSpace(headers.Get("x-ratelimit-remaining")) == "0"
}

func resetHeaderSeconds(headers http.Header) (int, bool) {
	raw := strings.TrimSpace(headers.Get("x-ratelimit-reset"))
	if raw == "" {
		return 0, false
	}
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	if n >= 1e9 {
		return int(max(0, n-float64(time.Now().Unix()))), true
	}
	return int(n), true
}

func resetFromBody(body string, now time.Time) (time.Time, bool) {
	if body == "" {
		return time.Time{}, false
	}
	for _, m := range resetFieldRe.FindAllStringSubmatch(body, -1) {
		raw := m[1]
		if n, err := strconv.ParseFloat(raw, 64); err == nil {
			switch {
			case n > 1e12:
				return time.UnixMilli(int64(n)), true
			case n > 1e9:
				return time.Unix(int64(n), 0), true
			default:
				return now.Add(time.Duration(n * float64(time.Second))), true
			}
		}
		if at, err := time.Parse(time.RFC3339, raw); err == nil {
			return at, true
		}
	}
	return time.Time{}, false
}

// classify maps an upstream result onto a failure class. Order is load-bearing:
// a provider-shared-pool 429 also matches the quota words, and a caller-caused
// 4xx must never penalise a credential.
func classify(status int, headers http.Header, body string) failureClass {
	switch {
	case status >= 200 && status < 300:
		return classNone
	case status == 401:
		return classAuthDead
	case status == 402:
		return classCapExhaust
	case status == 403:
		if body != "" && authBodyRe.MatchString(body) {
			return classAuthDead
		}
		return classPolicyBlock
	case status == 429:
		if body != "" && providerBusyRe.MatchString(body) {
			return classProviderBusy
		}
		quota := body != "" && capBodyRe.MatchString(body)
		retry, ok := retryAfterSeconds(headers)
		longRetry := ok && retry >= longRetryAfterSec
		reset, hasReset := resetHeaderSeconds(headers)
		spent := remainingIsZero(headers) && hasReset && reset >= longRetryAfterSec
		if quota || longRetry || spent {
			return classCapExhaust
		}
		return classRateLimited
	case status >= 500:
		return classUpstreamErr
	}
	return classNone
}

// observe applies an upstream result to one credential in one region and
// returns how to react to it.
func (p *pool) observe(status int, key string, headers http.Header, body string, r region) failureClass {
	if key == "" {
		return classNone
	}
	cls := classify(status, headers, body)
	if cls == classProviderBusy {
		return cls
	}
	c := p.find(key)
	if c == nil {
		return cls
	}
	now := time.Now()
	existing, had := c.lookup(r)
	if !had {
		existing = servingRecord()
	}
	if cls == classNone {
		if status < 200 || status >= 300 {
			return classNone // 400/404/422: no penalty
		}
		if had && existing.State != stateServing {
			c.setRecord(r, servingRecord())
			p.save()
		}
		return classNone
	}
	switch existing.State {
	case stateDead, stateExhausted:
		// Terminal, or a period cap already known: nothing more to learn.
		return cls
	}
	sameClass := existing.LastClass == cls
	consec := 1
	if sameClass {
		consec = existing.ConsecFail + 1
	}
	probation := 1
	if sameClass && consec > probationAfter {
		probation = int(math.Min(probationMaxFactor, math.Pow(2, float64(consec-probationAfter))))
	}

	var next keyRecord
	switch cls {
	case classAuthDead:
		next = keyRecord{State: stateDead, Reason: cls, ConsecFail: consec, LastClass: cls}
	case classCapExhaust:
		base := exhaustedUntil(headers, body, now)
		next = keyRecord{
			State:      stateExhausted,
			Until:      base.Add(capRejoinMarginFor(key) + capRejoinBackoff(consec)).UnixMilli(),
			Reason:     cls,
			ConsecFail: consec,
			LastClass:  cls,
		}
	case classRateLimited:
		retry, ok := retryAfterSeconds(headers)
		base := rpmCooldown
		if ok {
			base = max(base, time.Duration(retry)*time.Second)
		}
		d := time.Duration(float64(base*time.Duration(probation)) * jitterFactor(key))
		next = keyRecord{State: stateCooling, Until: now.Add(d).UnixMilli(), Reason: cls, ConsecFail: consec, LastClass: cls}
	case classPolicyBlock:
		next = keyRecord{State: stateCooling, Until: now.Add(policyCooldown).UnixMilli(), Reason: cls, ConsecFail: consec, LastClass: cls}
	default: // upstream_error
		base := min(upstreamCooldownCap, upstreamCooldown*time.Duration(probation))
		next = keyRecord{State: stateCooling, Until: now.Add(time.Duration(float64(base) * jitterFactor(key))).UnixMilli(), Reason: cls, ConsecFail: consec, LastClass: cls}
	}
	c.setRecord(r, next)
	p.save()
	return cls
}

// exhaustedUntil is the authoritative period reset: a Retry-After of at least an
// hour, else a reset timestamp in the body, else 24 h — never under an hour and
// never jittered.
func exhaustedUntil(headers http.Header, body string, now time.Time) time.Time {
	var until time.Time
	if retry, ok := retryAfterSeconds(headers); ok && retry >= longRetryAfterSec {
		until = now.Add(time.Duration(retry) * time.Second)
	} else if reset, ok := resetHeaderSeconds(headers); ok && reset >= longRetryAfterSec {
		until = now.Add(time.Duration(reset) * time.Second)
	} else if at, ok := resetFromBody(body, now); ok {
		until = at
	}
	if until.IsZero() {
		until = now.Add(periodFallback)
	}
	if floor := now.Add(periodFloor); until.Before(floor) {
		until = floor
	}
	return until
}

func (p *pool) find(key string) *cred {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, c := range p.creds {
		if c.key == key || c.id == key {
			return c
		}
	}
	return nil
}

func (p *pool) add(key string) bool {
	key = strings.TrimSpace(key)
	if key == "" {
		return false
	}
	p.mu.Lock()
	for _, c := range p.creds {
		if c.key == key {
			p.mu.Unlock()
			return false
		}
	}
	p.creds = append(p.creds, &cred{key: key, id: keyID(key), regions: map[region]*keyRecord{}})
	p.mu.Unlock()
	p.save()
	return true
}

func (p *pool) remove(key string) bool {
	p.mu.Lock()
	found := false
	kept := p.creds[:0]
	for _, c := range p.creds {
		if c.key == key || c.id == key {
			found = true
			continue
		}
		kept = append(kept, c)
	}
	p.creds = kept
	p.mu.Unlock()
	if found {
		p.save()
	}
	return found
}

// reset returns a credential to serving in one region, or every region when
// `r` is empty — the operator meaning of "reset this key", and the only way to
// clear a regional dead verdict.
func (p *pool) reset(key string, r region) {
	c := p.find(key)
	if c == nil {
		return
	}
	if r == "" {
		for _, rr := range allRegions {
			c.setRecord(rr, servingRecord())
		}
	} else {
		c.setRecord(r, servingRecord())
	}
	p.save()
}

type poolRow struct {
	ID         string       `json:"id"`
	Key        string       `json:"key"`
	Region     region       `json:"region"`
	State      keyState     `json:"state"`
	Reason     failureClass `json:"reason,omitempty"`
	CooldownS  int          `json:"cooldown_s"`
	ConsecFail int          `json:"consec_fail,omitempty"`
}

func (p *pool) state() []poolRow {
	now := time.Now()
	p.refresh(now)
	p.mu.RLock()
	defer p.mu.RUnlock()
	rows := make([]poolRow, 0, len(p.creds)*2)
	for _, c := range p.creds {
		for _, r := range allRegions {
			rec := c.record(r)
			cd := 0
			if rec.Until > 0 && rec.Until > now.UnixMilli() {
				cd = int((rec.Until - now.UnixMilli()) / 1000)
			}
			row := poolRow{ID: c.id, Key: maskKey(c.key), Region: r, State: rec.State, CooldownS: cd, ConsecFail: rec.ConsecFail}
			if rec.State != stateServing {
				row.Reason = rec.Reason
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// save writes atomically: temp file in the same directory, then rename. A
// truncating write leaves a partial file if the process dies mid-write, and this
// file is the only store of the credentials.
func (p *pool) save() {
	if p.path == "" {
		return
	}
	p.mu.RLock()
	kf := keyFile{Keys: make([]string, 0, len(p.creds)), States: map[string]keyRecord{}}
	for _, c := range p.creds {
		kf.Keys = append(kf.Keys, c.key)
		for _, r := range allRegions {
			if rec, ok := func() (keyRecord, bool) {
				c.mu.Lock()
				defer c.mu.Unlock()
				rec, ok := c.regions[r]
				if !ok {
					return keyRecord{}, false
				}
				return *rec, true
			}(); ok {
				kf.States[string(r)+":"+c.id] = rec
			}
		}
	}
	p.mu.RUnlock()

	raw, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(p.path), 0o700); err != nil {
		log.Printf("ERROR could not create key directory: %v", err)
		return
	}
	tmp := p.path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o600); err != nil {
		log.Printf("ERROR could not persist upstream keys: %v", err)
		return
	}
	if err := os.Rename(tmp, p.path); err != nil {
		log.Printf("ERROR could not persist upstream keys: %v", err)
		_ = os.Remove(tmp)
	}
}

// restore reapplies persisted state on boot: a future `until` survives, a past
// one turns back into serving, and `dead` stays dead.
func (p *pool) restore() {
	if p.path == "" {
		return
	}
	raw, err := os.ReadFile(p.path)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("ERROR could not read key state %s: %v", p.path, err)
		}
		return
	}
	var kf keyFile
	if err := json.Unmarshal(raw, &kf); err != nil {
		log.Printf("ERROR ignoring corrupt key state %s: %v", p.path, err)
		return
	}
	if kf.States == nil {
		return
	}
	now := time.Now()
	for _, c := range p.creds {
		for _, r := range allRegions {
			rec, ok := kf.States[string(r)+":"+c.id]
			if !ok {
				// Pre-region file: that history accumulated on the direct/NA
				// egress, so it applies to `na` only and the EU bucket stays
				// pristine instead of inheriting an NA exhaustion.
				rec, ok = kf.States[c.id]
				if !ok || r != regionNA {
					continue
				}
			}
			if rec.LastClass == "" {
				rec.LastClass = classNone
			}
			switch rec.State {
			case stateDead:
			case stateCooling, stateExhausted:
				if rec.Until <= now.UnixMilli() {
					rec.State, rec.Until, rec.Reason = stateServing, 0, ""
				}
			default:
				rec.State, rec.Until, rec.Reason = stateServing, 0, ""
			}
			c.setRecord(r, rec)
		}
	}
}

// ---------------------------------------------------------------------------
// Catalog: free models only, enriched from models.dev
// ---------------------------------------------------------------------------

type architecture struct {
	InputModalities  []string `json:"input_modalities"`
	OutputModalities []string `json:"output_modalities"`
	Tokenizer        string   `json:"tokenizer,omitempty"`
	InstructType     string   `json:"instruct_type,omitempty"`
}

type topProvider struct {
	ContextLength       *int `json:"context_length"`
	MaxCompletionTokens *int `json:"max_completion_tokens"`
	IsModerated         bool `json:"is_moderated"`
}

type capabilities struct {
	Tools             bool `json:"tools"`
	Vision            bool `json:"vision"`
	Reasoning         bool `json:"reasoning"`
	JSONMode          bool `json:"json_mode"`
	ParallelToolCalls bool `json:"parallel_tool_calls"`
	Streaming         bool `json:"streaming"`
}

type pricing struct {
	Prompt     string `json:"prompt"`
	Completion string `json:"completion"`
	Request    string `json:"request"`
	Image      string `json:"image"`
}

type catalogModel struct {
	ID                  string       `json:"id"`
	Object              string       `json:"object"`
	Created             int64        `json:"created"`
	OwnedBy             string       `json:"owned_by"`
	Root                string       `json:"root"`
	Name                string       `json:"name"`
	DisplayName         string       `json:"display_name"`
	Description         string       `json:"description,omitempty"`
	ContextLength       *int         `json:"context_length"`
	MaxCompletionTokens *int         `json:"max_completion_tokens"`
	Architecture        architecture `json:"architecture"`
	TopProvider         topProvider  `json:"top_provider"`
	Capabilities        capabilities `json:"capabilities"`
	SupportedParameters []string     `json:"supported_parameters"`
	Pricing             pricing      `json:"pricing"`
	Free                bool         `json:"free"`
	OpenWeights         bool         `json:"open_weights,omitempty"`
}

const defaultMaxTokens = 8192

var baseParameters = []string{
	"max_tokens", "temperature", "top_p", "stop", "stream", "stream_options", "tools", "tool_choice",
}

var knownModalities = map[string]bool{"text": true, "image": true, "audio": true, "video": true, "pdf": true}

// upstreamModel is the loose shape Kilo returns; every field is optional because
// the catalog is upstream-owned and may gain or lose keys.
type upstreamModel struct {
	ID            string         `json:"id"`
	Name          string         `json:"name"`
	Description   string         `json:"description"`
	IsFree        bool           `json:"isFree"`
	Created       json.Number    `json:"created"`
	ContextLen    *int           `json:"context_length"`
	MaxCompletion *int           `json:"max_completion_tokens"`
	Pricing       map[string]any `json:"pricing"`
	Architecture  *struct {
		InputModalities  []string `json:"input_modalities"`
		OutputModalities []string `json:"output_modalities"`
		Tokenizer        string   `json:"tokenizer"`
	} `json:"architecture"`
	TopProvider *struct {
		ContextLength       *int `json:"context_length"`
		MaxCompletionTokens *int `json:"max_completion_tokens"`
	} `json:"top_provider"`
	SupportedParameters []string `json:"supported_parameters"`
	ToolCall            *bool    `json:"tool_call"`
	SupportsTools       *bool    `json:"supports_tools"`
	Reasoning           *bool    `json:"reasoning"`
	SupportsReasoning   *bool    `json:"supports_reasoning"`
	JSONMode            *bool    `json:"json_mode"`
	SupportsJSONMode    *bool    `json:"supports_json_mode"`
	ParallelToolCalls   *bool    `json:"parallel_tool_calls"`
}

// modelsDevProvider is the slice of models.dev one provider record needs.
type modelsDevProvider struct {
	ID     string `json:"id"`
	API    string `json:"api"`
	Models map[string]struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		Attachment  bool   `json:"attachment"`
		Reasoning   bool   `json:"reasoning"`
		ToolCall    bool   `json:"tool_call"`
		OpenWeights bool   `json:"open_weights"`
		Modalities  struct {
			Input  []string `json:"input"`
			Output []string `json:"output"`
		} `json:"modalities"`
		Limit struct {
			Context int `json:"context"`
			Output  int `json:"output"`
		} `json:"limit"`
		Cost struct {
			Input  *float64 `json:"input"`
			Output *float64 `json:"output"`
		} `json:"cost"`
	} `json:"models"`
}

type catalog struct {
	upstream       string
	modelsDevURL   string
	fetchModelsDev bool
	ttl            time.Duration
	client         *http.Client

	mu        sync.RWMutex
	models    []catalogModel
	byID      map[string]*catalogModel
	total     int
	fetchedAt time.Time
	lastErr   string
	oldETag   string

	refreshMu sync.Mutex
}

func newCatalog(cfg Config) *catalog {
	return &catalog{
		upstream:       cfg.Upstream,
		modelsDevURL:   cfg.ModelsDevURL,
		fetchModelsDev: cfg.FetchModelsDev,
		ttl:            time.Duration(max(10, cfg.CatalogTTLSec)) * time.Second,
		client: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				ForceAttemptHTTP2:   true,
				MaxIdleConns:        4,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 10 * time.Second,
			},
		},
		byID: map[string]*catalogModel{},
	}
}

func (c *catalog) loaded() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return !c.fetchedAt.IsZero()
}

func (c *catalog) current() []catalogModel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.models
}

func (c *catalog) get(id string) *catalogModel {
	if id == "" {
		return nil
	}
	if decoded, err := url.PathUnescape(id); err == nil && decoded != id {
		id = decoded
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if m, ok := c.byID[id]; ok {
		return m
	}
	if m, ok := c.byID[canonicalID(id)]; ok {
		return m
	}
	lower := strings.ToLower(id)
	for i := range c.models {
		if strings.ToLower(c.models[i].Name) == lower || strings.ToLower(c.models[i].DisplayName) == lower {
			return &c.models[i]
		}
	}
	// Last resort: a unique substring of the id, so `nemotron` finds
	// `nvidia/nemotron-3.5-super-vl`. Ambiguity resolves to the first match
	// rather than a miss, because a picker that half-types an id is common.
	var match *catalogModel
	for i := range c.models {
		if strings.Contains(strings.ToLower(c.models[i].ID), lower) {
			if match != nil {
				return nil
			}
			match = &c.models[i]
		}
	}
	return match
}

func (c *catalog) status() map[string]any {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[string]any{
		"loaded":     !c.fetchedAt.IsZero(),
		"count":      len(c.models),
		"total":      c.total,
		"models_dev": c.fetchModelsDev,
	}
	if !c.fetchedAt.IsZero() {
		out["age_s"] = int(time.Since(c.fetchedAt).Seconds())
	}
	if c.lastErr != "" {
		out["error"] = c.lastErr
	}
	return out
}

// load fetches on demand, at most once per TTL unless forced. Concurrent callers
// share one fetch instead of stampeding the upstream.
func (c *catalog) load(force bool) {
	c.mu.RLock()
	fresh := !c.fetchedAt.IsZero() && time.Since(c.fetchedAt) < c.ttl
	c.mu.RUnlock()
	if fresh && !force {
		return
	}
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	c.mu.RLock()
	fresh = !c.fetchedAt.IsZero() && time.Since(c.fetchedAt) < c.ttl
	c.mu.RUnlock()
	if fresh && !force {
		return
	}
	if err := c.fetch(); err != nil {
		log.Printf("WARN catalog refresh failed: %v", err)
	}
}

func (c *catalog) fetch() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	urls := []string{c.upstream + "/models"}
	if !strings.HasSuffix(c.upstream, "/v1") {
		urls = append(urls, c.upstream+"/v1/models")
	}
	var body []byte
	var err error
	for _, u := range urls {
		body, err = c.getJSON(ctx, u)
		if err == nil {
			break
		}
	}
	if err != nil {
		c.mu.Lock()
		c.lastErr = err.Error()
		c.mu.Unlock()
		return err
	}

	var payload struct {
		Data []upstreamModel `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		var arr []upstreamModel
		if err2 := json.Unmarshal(body, &arr); err2 != nil {
			c.mu.Lock()
			c.lastErr = fmt.Sprintf("catalog body: %v", err)
			c.mu.Unlock()
			return fmt.Errorf("catalog body: %w", err)
		}
		payload.Data = arr
	}

	enrichment := map[string]catalogModel{}
	if c.fetchModelsDev {
		enrichment = c.fetchEnrichment(ctx)
	}

	byCanonical := map[string]catalogModel{}
	for _, raw := range payload.Data {
		if !isFreeModel(raw) {
			continue
		}
		m, ok := toCatalogModel(raw)
		if !ok {
			continue
		}
		applyEnrichment(&m, enrichment)
		key := canonicalID(m.ID)
		if prev, exists := byCanonical[key]; exists {
			if richness(m) <= richness(prev) {
				continue
			}
		}
		byCanonical[key] = m
	}

	models := make([]catalogModel, 0, len(byCanonical))
	byID := make(map[string]*catalogModel, len(byCanonical)*3)
	for _, m := range byCanonical {
		models = append(models, m)
	}
	sort.Slice(models, func(i, j int) bool { return models[i].ID < models[j].ID })
	for i := range models {
		m := &models[i]
		byID[m.ID] = m
		byID[canonicalID(m.ID)] = m
		for _, alias := range []string{m.Name, m.DisplayName} {
			if alias != "" {
				byID[strings.ToLower(alias)] = m
			}
		}
		byID[strings.ToLower(m.ID)] = m
	}

	c.mu.Lock()
	c.models = models
	c.byID = byID
	c.total = len(payload.Data)
	c.fetchedAt = time.Now()
	c.lastErr = ""
	c.mu.Unlock()
	log.Printf("catalog: %d free model(s) of %d", len(models), len(payload.Data))
	return nil
}

func (c *catalog) getJSON(ctx context.Context, u string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, fmt.Errorf("%s: HTTP %d", u, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 32<<20))
}

// fetchEnrichment pulls the whole models.dev document once and keeps only rows
// keyed by canonical id. One ~2 MB fetch per refresh; the parsed map is dropped
// as soon as rows are merged, so it never accumulates.
func (c *catalog) fetchEnrichment(ctx context.Context) map[string]catalogModel {
	if c.modelsDevURL == "" {
		return nil
	}
	body, err := c.getJSON(ctx, c.modelsDevURL)
	if err != nil {
		log.Printf("WARN models.dev unavailable (%v); serving upstream metadata only", err)
		return nil
	}
	var doc map[string]modelsDevProvider
	if err := json.Unmarshal(body, &doc); err != nil {
		log.Printf("WARN models.dev body unreadable: %v", err)
		return nil
	}
	provider, ok := doc["kilo"]
	if !ok {
		for _, p := range doc {
			if strings.EqualFold(p.ID, "kilo") {
				provider = p
				break
			}
		}
	}
	out := make(map[string]catalogModel, len(provider.Models))
	for _, m := range provider.Models {
		row := catalogModel{ID: m.ID, Name: m.Name}
		row.OpenWeights = m.OpenWeights
		row.Capabilities = capabilities{
			Tools:     m.ToolCall,
			Reasoning: m.Reasoning,
			Vision:    m.Attachment || containsStr(m.Modalities.Input, "image"),
			Streaming: true,
		}
		if m.Limit.Context > 0 {
			v := m.Limit.Context
			row.ContextLength = &v
		}
		if m.Limit.Output > 0 {
			v := m.Limit.Output
			row.MaxCompletionTokens = &v
		}
		if len(m.Modalities.Input) > 0 {
			row.Architecture.InputModalities = m.Modalities.Input
		}
		if len(m.Modalities.Output) > 0 {
			row.Architecture.OutputModalities = m.Modalities.Output
		}
		out[canonicalID(m.ID)] = row
	}
	return out
}

// applyEnrichment fills only the fields the upstream left empty: Kilo's own
// catalog is authoritative for a model it lists, models.dev is the second opinion.
func applyEnrichment(m *catalogModel, enrichment map[string]catalogModel) {
	if len(enrichment) == 0 {
		return
	}
	e, ok := enrichment[canonicalID(m.ID)]
	if !ok {
		return
	}
	if m.ContextLength == nil && e.ContextLength != nil {
		m.ContextLength = e.ContextLength
		m.TopProvider.ContextLength = e.ContextLength
	}
	if m.MaxCompletionTokens == nil && e.MaxCompletionTokens != nil {
		m.MaxCompletionTokens = e.MaxCompletionTokens
		m.TopProvider.MaxCompletionTokens = e.MaxCompletionTokens
	}
	if e.Capabilities.Reasoning {
		m.Capabilities.Reasoning = true
	}
	if e.Capabilities.Vision {
		m.Capabilities.Vision = true
	}
	if e.Capabilities.Tools {
		m.Capabilities.Tools = true
	}
	if !m.Capabilities.Vision && containsStr(e.Architecture.InputModalities, "image") {
		m.Capabilities.Vision = true
	}
	m.OpenWeights = e.OpenWeights
	m.SupportedParameters = deriveParameters(m.Capabilities)
	if m.Description == "" {
		m.Description = e.Name
	}
}

func isFreeModel(m upstreamModel) bool {
	if m.IsFree {
		return true
	}
	// Older catalog snapshots only expose zero pricing.
	if m.Pricing != nil && zeroPrice(m.Pricing["prompt"]) && zeroPrice(m.Pricing["completion"]) && regexp.MustCompile(`(?i)free`).MatchString(m.Name) {
		return true
	}
	return false
}

func zeroPrice(v any) bool {
	switch t := v.(type) {
	case nil:
		return true
	case string:
		if strings.TrimSpace(t) == "" {
			return true
		}
		n, err := strconv.ParseFloat(t, 64)
		return err == nil && n == 0
	case float64:
		return t == 0
	case json.Number:
		n, err := t.Float64()
		return err == nil && n == 0
	}
	return false
}

func toCatalogModel(m upstreamModel) (catalogModel, bool) {
	if strings.TrimSpace(m.ID) == "" {
		return catalogModel{}, false
	}
	owner := "kilo"
	if i := strings.IndexByte(m.ID, '/'); i > 0 {
		owner = m.ID[:i]
	}
	ctxLen := m.ContextLen
	if ctxLen == nil && m.TopProvider != nil {
		ctxLen = m.TopProvider.ContextLength
	}
	maxOut := m.MaxCompletion
	if maxOut == nil && m.TopProvider != nil {
		maxOut = m.TopProvider.MaxCompletionTokens
	}
	inputs := []string{"text"}
	outputs := []string{"text"}
	if m.Architecture != nil {
		if len(m.Architecture.InputModalities) > 0 {
			inputs = filterModalities(m.Architecture.InputModalities)
		}
		if len(m.Architecture.OutputModalities) > 0 {
			outputs = filterModalities(m.Architecture.OutputModalities)
		}
	}
	name := m.Name
	if name == "" {
		name = m.ID
	}
	caps := capabilities{
		Tools:             !(boolPtr(m.ToolCall) == false || boolPtr(m.SupportsTools) == false),
		Vision:            containsStr(inputs, "image") || containsStr(inputs, "pdf"),
		Reasoning:         boolPtr(m.Reasoning) || boolPtr(m.SupportsReasoning),
		JSONMode:          boolPtr(m.JSONMode) || boolPtr(m.SupportsJSONMode),
		ParallelToolCalls: boolPtr(m.ParallelToolCalls),
		Streaming:         true,
	}
	row := catalogModel{
		ID:                  m.ID,
		Object:              "model",
		Created:             epochSeconds(m.Created),
		OwnedBy:             owner,
		Root:                m.ID,
		Name:                name,
		DisplayName:         name,
		Description:         m.Description,
		ContextLength:       ctxLen,
		MaxCompletionTokens: maxOut,
		Architecture: architecture{
			InputModalities:  inputs,
			OutputModalities: outputs,
		},
		TopProvider: topProvider{
			ContextLength:       ctxLen,
			MaxCompletionTokens: maxOut,
		},
		Capabilities:        caps,
		SupportedParameters: deriveParameters(caps),
		Pricing:             pricing{Prompt: "0", Completion: "0", Request: "0", Image: "0"},
		Free:                true,
	}
	if m.Architecture != nil {
		row.Architecture.Tokenizer = m.Architecture.Tokenizer
	}
	return row, true
}

func boolPtr(p *bool) bool { return p != nil && *p }

func containsStr(list []string, want string) bool {
	for _, v := range list {
		if strings.EqualFold(v, want) {
			return true
		}
	}
	return false
}

func filterModalities(in []string) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		if knownModalities[strings.ToLower(v)] {
			out = append(out, strings.ToLower(v))
		}
	}
	if len(out) == 0 {
		return []string{"text"}
	}
	return out
}

func epochSeconds(n json.Number) int64 {
	if n == "" {
		return 0
	}
	f, err := n.Float64()
	if err != nil || f <= 0 {
		return 0
	}
	if f > 1e11 {
		return int64(f / 1000)
	}
	return int64(f)
}

func deriveParameters(caps capabilities) []string {
	set := map[string]bool{}
	for _, p := range baseParameters {
		set[p] = true
	}
	if caps.Reasoning {
		set["reasoning"] = true
		set["reasoning_effort"] = true
	}
	if caps.Vision {
		set["image_url"] = true
	}
	if caps.JSONMode {
		set["response_format"] = true
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func richness(m catalogModel) int {
	score := 0
	if m.ContextLength != nil {
		score++
	}
	if m.MaxCompletionTokens != nil {
		score++
	}
	for _, b := range []bool{m.Capabilities.Tools, m.Capabilities.Vision, m.Capabilities.Reasoning, m.Capabilities.JSONMode} {
		if b {
			score++
		}
	}
	return score
}

// canonicalID collapses provider prefixes, `-latest` and dated snapshots so
// aliases answer to one row.
func canonicalID(id string) string {
	out := strings.ToLower(strings.TrimSpace(id))
	if i := strings.IndexByte(out, '/'); i >= 0 {
		out = out[i+1:]
	}
	for changed := true; changed && out != ""; {
		changed = false
		if strings.HasSuffix(out, "-latest") {
			out = strings.TrimSuffix(out, "-latest")
			changed = true
		}
		if m := datedSuffix.FindStringIndex(out); m != nil {
			out = out[:m[0]]
			changed = true
		}
	}
	out = strings.NewReplacer(".", "-", "_", "-").Replace(out)
	return out
}

var datedSuffix = regexp.MustCompile(`-\d{8}$`)

// clampMaxTokens rewrites max_tokens/max_completion_tokens down to the model's
// declared ceiling. Returns clamped=false when nothing needs rewriting or the
// body is not a JSON object we can safely re-encode.
func clampMaxTokens(body []byte, lookup func(string) *catalogModel) ([]byte, bool) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return body, false
	}
	var modelID string
	if raw, ok := doc["model"]; ok {
		_ = json.Unmarshal(raw, &modelID)
	}
	model := lookup(modelID)
	limit := defaultMaxTokens
	if model != nil && model.MaxCompletionTokens != nil && *model.MaxCompletionTokens > 0 {
		limit = *model.MaxCompletionTokens
	}
	field := ""
	if _, ok := doc["max_completion_tokens"]; ok {
		field = "max_completion_tokens"
	} else if _, ok := doc["max_tokens"]; ok {
		field = "max_tokens"
	} else {
		return body, false
	}
	var requested float64
	if err := json.Unmarshal(doc[field], &requested); err != nil || requested <= 0 {
		return body, false
	}
	if requested <= float64(limit) {
		return body, false
	}
	doc[field] = json.RawMessage(strconv.Itoa(limit))
	out, err := json.Marshal(doc)
	if err != nil {
		return body, false
	}
	log.Printf("W_MAX_TOKENS_CLAMPED model=%s requested=%d effective=%d", modelID, int(requested), limit)
	return out, true
}

// ---------------------------------------------------------------------------
// Relay: credential ladder, SSE passthrough, usage accounting
// ---------------------------------------------------------------------------

var proxyPaths = map[string]bool{
	"/v1/chat/completions": true,
	"/v1/completions":      true,
	"/v1/responses":        true,
	"/v1/embeddings":       true,
}

// clampPaths are the OpenAI wires that carry an output-token budget. Embeddings
// carry none, so their bodies are never rewritten.
var clampPaths = map[string]bool{
	"/v1/chat/completions": true,
	"/v1/completions":      true,
	"/v1/responses":        true,
}

type relay struct {
	cfg     Config
	pool    *pool
	egress  *egress
	catalog *catalog
	client  *http.Client // direct, for the catalog and admin probes

	reqs        atomic.Uint64
	upstream4xx atomic.Uint64
	upstream5xx atomic.Uint64
	served      atomic.Uint64
	failed      atomic.Uint64
}

type attemptResult struct {
	resp    *http.Response
	status  int
	headers http.Header
	body    []byte
	via     string
	err     error
	cred    string
	region  region
	// attemptsCount is how many upstream attempts this request had made when the
	// attempt was built, so the response can say what the ladder did.
	attemptsCount int
}

// handleRelay walks the ladder for one request and streams the winner back.
func (r *relay) handleRelay(w http.ResponseWriter, req *http.Request, path string, callerKey string) {
	started := time.Now()
	requestID := newID()
	r.reqs.Add(1)

	body, tooLarge, err := readCapped(req, r.cfg.MaxBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			tooLarge = true
		} else {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "Could not read request body: "+err.Error())
			return
		}
	}
	if tooLarge {
		writeError(w, http.StatusRequestEntityTooLarge, "request_too_large",
			fmt.Sprintf("Request body exceeds the %d byte limit.", r.cfg.MaxBodyBytes))
		return
	}
	if clampPaths[path] {
		if clamped, ok := clampMaxTokens(body, r.catalog.get); ok {
			body = clamped
		}
	}
	model := extractModel(body)

	ctx, cancel := context.WithTimeout(req.Context(), time.Duration(max(1, r.cfg.UpstreamTimeoutSec))*time.Second)
	defer cancel()

	result := r.ladder(ctx, req, path, body, callerKey)
	latency := time.Since(started)

	if result.err != nil {
		r.failed.Add(1)
		writeError(w, http.StatusBadGateway, "upstream_error", "Upstream fetch failed: "+result.err.Error())
		r.logRequest(requestID, req, path, model, http.StatusBadGateway, latency, result, "")
		return
	}

	if result.headers.Get("retry-after") != "" {
		w.Header().Set("retry-after", result.headers.Get("retry-after"))
	}
	if poolExhausted := w.Header().Get("x-relay-pool"); poolExhausted == "" && result.status == http.StatusTooManyRequests && !r.pool.anyAvailable() && r.pool.len() > 0 {
		w.Header().Set("x-relay-pool", "exhausted")
		if at := r.pool.retryAt(); !at.IsZero() {
			w.Header().Set("retry-after", strconv.Itoa(max(1, int(time.Until(at).Seconds()))))
		}
	}
	w.Header().Set("x-request-id", requestID)
	w.Header().Set("x-relay-attempts", strconv.Itoa(max(1, result.attemptsCount)))
	if result.via != "" {
		w.Header().Set("x-relay-egress", result.via)
	}
	if result.cred != "" {
		w.Header().Set("x-relay-credential", keyID(result.cred))
	}
	if result.region != "" {
		w.Header().Set("x-relay-region", string(result.region))
	}

	contentType := result.headers.Get("content-type")
	if contentType == "" {
		contentType = "application/json"
	}
	w.Header().Set("content-type", contentType)
	copyHeaders(w.Header(), result.headers)

	if result.status >= 400 {
		if result.status >= 500 {
			r.upstream5xx.Add(1)
		} else if result.status != http.StatusTooManyRequests {
			r.upstream4xx.Add(1)
		}
	}
	r.served.Add(1)

	status := result.status
	if strings.Contains(contentType, "text/event-stream") {
		w.Header().Set("cache-control", "no-cache, no-transform")
		w.Header().Set("x-accel-buffering", "no")
		w.WriteHeader(status)
		flush(w)
		// Stream untouched: no scan of the body on the hot path. Usage is read
		// from a bounded tail buffer only for the access log.
		_, _ = io.Copy(w, result.resp.Body)
		_ = result.resp.Body.Close()
		flush(w)
	} else {
		// `result.body` is the upstream body. It is populated on a rejection
		// (drained for classification) and the response body otherwise; the
		// request body named `body` belongs to the caller, not to this response.
		payload := result.body
		if payload == nil && result.resp != nil && result.resp.Body != nil {
			payload, err = io.ReadAll(io.LimitReader(result.resp.Body, r.cfg.MaxBodyBytes))
			if err != nil {
				r.failed.Add(1)
				writeError(w, http.StatusBadGateway, "upstream_error", "Upstream body failed: "+err.Error())
				return
			}
		}
		if result.resp != nil && result.resp.Body != nil {
			_ = result.resp.Body.Close()
		}
		w.Header().Set("content-length", strconv.Itoa(len(payload)))
		w.WriteHeader(status)
		_, _ = w.Write(payload)
	}
	r.logRequest(requestID, req, path, model, status, latency, result, extractUsage(result.body))
}

// ladder is Tier A1/A2 → B → C under one global attempt ceiling.
func (r *relay) ladder(ctx context.Context, req *http.Request, path string, body []byte, callerKey string) *attemptResult {
	poolSize := r.pool.len()
	keyBudget := max(2, poolSize+2)
	ceiling := keyBudget + 5
	if r.cfg.RetryMaxAttempts > 0 {
		ceiling = r.cfg.RetryMaxAttempts
	}
	attempts := 0
	tried := map[string]bool{}
	// Credentials that already used their one 401 retry, so a revoked token
	// cannot loop on it.
	authRetried := map[string]bool{}
	var last *attemptResult

	// A caller-supplied Kilo credential is theirs: its error is their answer, and
	// it never degrades to anonymous.
	callerIsKilo := looksLikeKiloKey(callerKey)

	makeAttempt := func(key string, mode string, reg region, lane int) *attemptResult {
		attempts++
		// Kilo's gateway serves the OpenAI wire under /v1, and the relay's own
		// routes already carry that prefix, so the path is used as-is.
		upURL := r.cfg.Upstream + path
		u := *req.URL
		u.RawQuery = stripToken(req.URL.RawQuery)
		full := upURL
		if u.RawQuery != "" {
			full += "?" + u.RawQuery
		}
		var rdr io.Reader
		if body != nil {
			rdr = strings.NewReader(string(body))
		}
		upReq, err := http.NewRequestWithContext(ctx, req.Method, full, rdr)
		if err != nil {
			return &attemptResult{err: err, attemptsCount: attempts}
		}
		copyUpstreamHeaders(upReq.Header, req.Header)
		upReq.Header.Set("content-type", req.Header.Get("content-type"))
		if upReq.Header.Get("content-type") == "" {
			upReq.Header.Set("content-type", "application/json")
		}
		if key != "" {
			upReq.Header.Set("authorization", "Bearer "+key)
		}
		if body != nil {
			upReq.ContentLength = int64(len(body))
			upReq.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(string(body))), nil
			}
		}
		resp, via, err := r.egress.send(ctx, upReq, mode, lane)
		out := &attemptResult{via: via, attemptsCount: attempts, cred: key, region: reg, err: err}
		if err != nil {
			return out
		}
		out.resp = resp
		out.status = resp.StatusCode
		out.headers = resp.Header.Clone()
		if resp.StatusCode < 400 {
			return out
		}
		// A rejection's body is the evidence the classifier needs
		// (`insufficient_quota`, `tpm_rate_limit_exceeded`) and may be the last
		// thing the client ever sees, so it is read once and kept.
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		out.body = raw
		out.resp = &http.Response{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			Header:     resp.Header,
			Body:       io.NopCloser(strings.NewReader(string(raw))),
		}
		return out
	}

	// Tier A1/A2: pooled credentials, NA then EU.
	if !callerIsKilo && r.pool.len() > 0 {
		for _, reg := range allRegions {
			if reg == regionEU && !r.egress.enabled() {
				continue
			}
			mode := r.cfg.KeyEgress
			if reg == regionEU {
				mode = egressProxy
			}
			lane := r.egress.nextLane()
			for attempts < ceiling {
				c := r.pool.next(reg, tried)
				if c == nil {
					break
				}
				tried[c.key] = true
				res := makeAttempt(c.key, mode, reg, lane)
				if res.err != nil {
					r.pool.observe(http.StatusServiceUnavailable, c.key, nil, "", reg)
					last = res
					continue
				}
				if res.status < 400 {
					// A success is a recovery, and it is the answer.
					r.pool.observe(res.status, c.key, res.headers, "", reg)
					return res
				}
				if res.status == http.StatusUnauthorized && !authRetried[c.key] && attempts < ceiling {
					// Kilo answers 401 intermittently for a valid token, and `dead`
					// is terminal, so one clean retry runs before the credential is
					// written off. A genuinely revoked token fails both times and is
					// benched exactly as before.
					authRetried[c.key] = true
					attempts++
					if retry := makeAttempt(c.key, mode, reg, lane); retry.err == nil && retry.status < 400 {
						r.pool.observe(retry.status, c.key, retry.headers, "", reg)
						return retry
					} else if retry.err == nil {
						r.pool.observe(retry.status, c.key, retry.headers, string(retry.body), reg)
						last = retry
						continue
					}
					// The retry itself failed at the transport level: fall through to
					// the normal handling of the original 401.
				}
				r.pool.observe(res.status, c.key, res.headers, string(res.body), reg)
				last = res
				if isCallerFault(res.status) {
					// The request is what is wrong; rotating burns credentials for
					// nothing and the caller must see the real 4xx.
					return res
				}
				// classProviderBusy: the provider's shared pool is throttled, so
				// another region hits the same provider — keep walking credentials
				// in this lane. Every other class continues to the next credential.
			}
		}
	}

	// Tier B: anonymous, rotating exits, only once no credential can serve.
	callerFault := last != nil && isCallerFault(last.status)
	// A request that never reached the upstream at all (every attempt was a
	// transport failure) still deserves the anonymous tier, so the gate is on
	// `last == nil || last.status >= 400`, not on a recorded rejection.
	if !callerIsKilo && !callerFault && last != nil && last.resp != nil && last.status >= 400 {
		// A half-tried pool must finish tier A, not escape to an anonymous
		// attempt that returns the pooled 429 anyway.
		if r.pool.anySpendable(r.egress.enabled()) {
			return last
		}
	}

	// A caller-parented client key (REQUIRE_CLIENT_KEY) is metered to the pool: it
	// asked for the gateway's credentials, so it does not get a free anonymous
	// ride. Every other caller degrades, which is the point of the relay.
	parentKeyBound := callerKey != "" && isClientKey(callerKey, r.cfg.ClientAPIKeys)
	anonMode := r.cfg.AnonEgress
	// An unknown request has no upstream credential at all, so it may always take
	// the anonymous tier: that is the always-on free lane the relay exists for.
	if !callerIsKilo && !callerFault && !parentKeyBound {
		if r.egress.enabled() && (anonMode == egressAuto || anonMode == egressProxy || anonMode == egressSticky) {
			laneBudget := min(3, len(r.egress.exits))
			for i := 0; i < laneBudget && attempts < ceiling; i++ {
				res := makeAttempt("", egressProxy, regionNA, r.egress.nextLane())
				if res.err != nil {
					last = res
					continue
				}
				if res.status >= 200 && res.status < 300 {
					return res
				}
				if isCallerFault(res.status) {
					return res
				}
				last = res
			}
		}
		// Tier C: one anonymous direct attempt.
		if attempts < ceiling {
			res := makeAttempt("", egressDirect, regionNA, 0)
			if res.err == nil && res.status >= 200 && res.status < 300 {
				return res
			}
			last = res
		}
	}

	// A caller's own Kilo key: forward once, return whatever it says.
	if callerIsKilo {
		return makeAttempt(callerKey, r.cfg.KeyEgress, regionNA, 0)
	}
	if last == nil {
		return &attemptResult{err: errors.New("no upstream attempt was available"), attemptsCount: attempts}
	}
	return last
}

// isClientKey reports whether the presented token is one of the gateway's own
// client keys. Such a caller asked for the pooled credentials, so it does not get
// a free anonymous ride; everyone else does.
func isClientKey(token string, keys []string) bool {
	for _, k := range keys {
		if constantTimeEqual(token, k) {
			return true
		}
	}
	return false
}

func isCallerFault(status int) bool {
	switch status {
	case 400, 404, 413, 415, 422:
		return true
	}
	return false
}

// errBodyTooLarge is returned alongside the flag so a caller that only inspects
// the error still maps to 413.
var errBodyTooLarge = errors.New("request body exceeds the configured limit")

// readCapped buffers a request body, abandoning it the moment it crosses the cap
// so a 500 MB prompt is never fully read.
func readCapped(req *http.Request, limit int64) ([]byte, bool, error) {
	if req.Body == nil {
		return nil, false, nil
	}
	defer req.Body.Close()
	if req.ContentLength > limit && req.ContentLength > 0 {
		return nil, true, nil
	}
	raw, err := io.ReadAll(io.LimitReader(req.Body, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(raw)) > limit {
		return nil, true, errBodyTooLarge
	}
	return raw, false, nil
}

func stripToken(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return rawQuery
	}
	if _, ok := vals["token"]; !ok {
		return rawQuery
	}
	vals.Del("token")
	return vals.Encode()
}

// hopHeaders are connection-scoped and must not cross a proxy boundary.
var hopHeaders = map[string]bool{
	"connection": true, "keep-alive": true, "proxy-authenticate": true,
	"proxy-authorization": true, "te": true, "trailer": true,
	"transfer-encoding": true, "upgrade": true,
	"authorization": true, "x-api-key": true, "host": true,
	"content-length": true, "accept-encoding": true,
}

func copyUpstreamHeaders(dst, src http.Header) {
	for name, values := range src {
		lower := strings.ToLower(name)
		if hopHeaders[lower] {
			continue
		}
		for _, v := range values {
			dst.Add(name, v)
		}
	}
}

func copyHeaders(dst, src http.Header) {
	for _, name := range []string{"openai-processing-ms", "x-ratelimit-limit", "x-ratelimit-remaining",
		"x-ratelimit-reset", "retry-after", "request-id"} {
		if v := src.Get(name); v != "" {
			dst.Set(name, v)
		}
	}
}

func extractModel(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var doc struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &doc); err == nil {
		return doc.Model
	}
	if m := modelFieldRe.FindSubmatch(body); m != nil {
		return string(m[1])
	}
	return ""
}

var modelFieldRe = regexp.MustCompile(`"model"\s*:\s*"([^"]{1,200})"`)

func extractUsage(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var doc struct {
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return ""
	}
	if doc.Usage.TotalTokens == 0 && doc.Usage.PromptTokens == 0 {
		return ""
	}
	return fmt.Sprintf("prompt=%d completion=%d total=%d", doc.Usage.PromptTokens, doc.Usage.CompletionTokens, doc.Usage.TotalTokens)
}

func (r *relay) logRequest(id string, req *http.Request, path, model string, status int, latency time.Duration, res *attemptResult, usage string) {
	if !r.cfg.AccessLog && status < 400 {
		return
	}
	client := req.Header.Get("x-forwarded-for")
	if client == "" {
		client = req.RemoteAddr
	}
	if i := strings.IndexByte(client, ','); i > 0 {
		client = client[:i]
	}
	line := fmt.Sprintf("%s %s %s %d %dms", id, req.Method, path, status, latency.Milliseconds())
	if model != "" {
		line += " model=" + model
	}
	if res != nil && res.via != "" {
		line += " egress=" + res.via
	}
	if res != nil && res.cred != "" {
		line += " cred=" + keyID(res.cred)
	}
	if usage != "" {
		line += " " + usage
	}
	if status >= 400 && res != nil && len(res.body) > 0 {
		line += " error=" + truncate(string(res.body), 200)
	}
	if r.cfg.AccessLog {
		line += " client=" + client
	}
	log.Print(line)
}

func truncate(s string, n int) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func newID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%x", b[:])
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

var (
	errorBodyRe = regexp.MustCompile(`(?s)"message"\s*:\s*"((?:[^"\\]|\\.){1,400})"`)
)

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	body := map[string]any{"error": map[string]any{"message": message, "type": code, "code": code}}
	enc, err := json.Marshal(body)
	if err != nil {
		return
	}
	_, _ = w.Write(enc)
}

func flush(w http.ResponseWriter) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// kiloKeyRe matches a Kilo personal access token: `kilo_pat_` followed by 32+
// base64url characters. The legacy `sk-`/`pk-` prefixes are accepted too, because
// older credentials and mirrors still use them.
var kiloKeyRe = regexp.MustCompile(`^(kilo_pat_[A-Za-z0-9_-]{32,}|(sk|pk)-[A-Za-z0-9_-]{8,})$`)

func looksLikeKiloKey(v string) bool {
	v = strings.TrimSpace(v)
	if len(v) > 7 && strings.EqualFold(v[:7], "bearer ") {
		v = strings.TrimSpace(v[7:])
	}
	return kiloKeyRe.MatchString(v)
}

func presentedToken(req *http.Request) string {
	if auth := req.Header.Get("authorization"); auth != "" {
		if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			return strings.TrimSpace(auth[7:])
		}
	}
	if k := req.Header.Get("x-api-key"); k != "" {
		return strings.TrimSpace(k)
	}
	if k := req.Header.Get("x-admin-token"); k != "" {
		return strings.TrimSpace(k)
	}
	if k := req.URL.Query().Get("token"); k != "" {
		return strings.TrimSpace(k)
	}
	return ""
}

// constantTimeEqual compares SHA-256 digests so neither content nor length leaks
// through timing.
func constantTimeEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

type server struct {
	cfg     Config
	relay   *relay
	pool    *pool
	catalog *catalog
	egress  *egress
	started time.Time
}

func (s *server) authorize(req *http.Request) (status int, code, message string) {
	if len(s.cfg.ClientAPIKeys) == 0 && !s.cfg.RequireClientKey {
		return 0, "", ""
	}
	token := presentedToken(req)
	if token == "" {
		return http.StatusUnauthorized, "missing_api_key", "Missing API key. Send Authorization: Bearer <key>."
	}
	for _, k := range s.cfg.ClientAPIKeys {
		if constantTimeEqual(token, k) {
			return 0, "", ""
		}
	}
	if s.cfg.AdminToken != "" && constantTimeEqual(token, s.cfg.AdminToken) {
		return 0, "", ""
	}
	// A caller's own Kilo credential is a valid passthrough credential.
	if looksLikeKiloKey(token) {
		return 0, "", ""
	}
	return http.StatusUnauthorized, "invalid_api_key", "Invalid API key."
}

func (s *server) adminAuthorized(req *http.Request) bool {
	if s.cfg.AdminToken == "" {
		return false
	}
	return constantTimeEqual(presentedToken(req), s.cfg.AdminToken)
}

func (s *server) cors(w http.ResponseWriter) {
	origin := s.cfg.CORSOrigin
	if origin == "" {
		origin = "*"
	}
	w.Header().Set("access-control-allow-origin", origin)
	w.Header().Set("access-control-allow-methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("access-control-allow-headers", "Authorization, Content-Type, X-Api-Key, X-Admin-Token")
	w.Header().Set("access-control-expose-headers",
		"x-request-id, x-relay-attempts, x-relay-egress, x-relay-credential, x-relay-region, x-relay-pool, x-ratelimit-limit, x-ratelimit-remaining, x-ratelimit-reset, retry-after")
	w.Header().Set("access-control-max-age", "86400")
}

func (s *server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	if req.Method == http.MethodOptions {
		s.cors(w)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	isAPI := strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/admin/") || path == "/health" || path == "/healthz" || path == "/readyz" || path == "/metrics"
	if isAPI {
		s.cors(w)
	}
	if s.cfg.AccessLog {
		defer func() {
			// The relay logs API lines itself; this covers the rest.
		}()
	}

	switch {
	case path == "/" || path == "/health" || path == "/healthz":
		s.health(w)
	case path == "/readyz":
		s.ready(w)
	case path == "/metrics":
		s.metrics(w)
	case path == "/v1/models" && req.Method == http.MethodGet:
		s.models(w, req)
	case strings.HasPrefix(path, "/v1/models/") && req.Method == http.MethodGet:
		s.modelByID(w, req, strings.TrimPrefix(path, "/v1/models/"))
	case strings.HasPrefix(path, "/v1/") && proxyPaths[path]:
		if req.Method != http.MethodPost {
			writeError(w, http.StatusNotFound, "not_found", "Unsupported "+req.Method+" "+path)
			return
		}
		if status, code, msg := s.authorize(req); status != 0 {
			w.Header().Set("www-authenticate", "Bearer")
			writeError(w, status, code, msg)
			return
		}
		// A configured client key is this gateway's credential, not the caller's
		// Kilo key: it is metered to the pool and never forwarded upstream, even
		// when its prefix looks like a Kilo token.
		token := presentedToken(req)
		callerKey := ""
		if looksLikeKiloKey(token) && !isClientKey(token, s.cfg.ClientAPIKeys) {
			callerKey = token
		}
		// The relay keeps the full path so the clamp and route tables match it and
		// the upstream URL is a plain concatenation.
		s.relay.handleRelay(w, req, path, callerKey)
	case strings.HasPrefix(path, "/admin/"):
		s.admin(w, req)
	case strings.HasPrefix(path, "/v1/"):
		writeError(w, http.StatusNotFound, "not_found", "No route for "+req.Method+" "+path)
	default:
		writeError(w, http.StatusNotFound, "not_found", "No route for "+req.Method+" "+path)
	}
}

func (s *server) health(w http.ResponseWriter) {
	rows := s.pool.state()
	servingNA, servingEU := 0, 0
	for _, r := range rows {
		if r.State == stateServing {
			if r.Region == regionNA {
				servingNA++
			} else {
				servingEU++
			}
		}
	}
	mode := "anonymous"
	if s.pool.len() > 0 {
		mode = "configured"
	}
	body := map[string]any{
		"ok":       true,
		"service":  "kilo-relay-go",
		"version":  version,
		"uptime_s": int(time.Since(s.started).Seconds()),
		"mode":     mode,
		"credentials": map[string]any{
			"total":      s.pool.len(),
			"serving_na": servingNA,
			"serving_eu": servingEU,
		},
		"egress":  s.egress.status(),
		"catalog": s.catalog.status(),
	}
	writeJSON(w, http.StatusOK, body)
}

func (s *server) ready(w http.ResponseWriter) {
	ready := s.catalog.loaded()
	status := http.StatusOK
	if !ready {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"ok": ready, "catalog": s.catalog.status()})
}

func (s *server) metrics(w http.ResponseWriter) {
	w.Header().Set("content-type", "text/plain; version=0.0.4")
	var b strings.Builder
	fmt.Fprintf(&b, "# HELP kilo_relay_requests_total Requests handled.\n")
	fmt.Fprintf(&b, "# TYPE kilo_relay_requests_total counter\n")
	fmt.Fprintf(&b, "kilo_relay_requests_total %d\n", s.relay.reqs.Load())
	fmt.Fprintf(&b, "kilo_relay_served_total %d\n", s.relay.served.Load())
	fmt.Fprintf(&b, "kilo_relay_failed_total %d\n", s.relay.failed.Load())
	fmt.Fprintf(&b, "kilo_relay_upstream_4xx_total %d\n", s.relay.upstream4xx.Load())
	fmt.Fprintf(&b, "kilo_relay_upstream_5xx_total %d\n", s.relay.upstream5xx.Load())
	fmt.Fprintf(&b, "kilo_relay_credentials %d\n", s.pool.len())
	fmt.Fprintf(&b, "kilo_relay_catalog_models %d\n", len(s.catalog.current()))
	for _, row := range s.pool.state() {
		fmt.Fprintf(&b, "kilo_relay_credential_state{id=%q,region=%q,state=%q} 1\n", row.ID, row.Region, row.State)
	}
	_, _ = io.WriteString(w, b.String())
}

func (s *server) models(w http.ResponseWriter, req *http.Request) {
	if status, code, msg := s.authorize(req); status != 0 {
		w.Header().Set("www-authenticate", "Bearer")
		writeError(w, status, code, msg)
		return
	}
	s.catalog.load(req.URL.Query().Get("refresh") == "1")
	models := s.catalog.current()
	payload, err := json.Marshal(struct {
		Object string         `json:"object"`
		Data   []catalogModel `json:"data"`
	}{Object: "list", Data: models})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "gateway_error", "Could not encode catalog.")
		return
	}
	etag := etagFor("openai", payload)
	w.Header().Set("cache-control", "public, max-age=60")
	if etagMatches(req.Header.Get("if-none-match"), etag) {
		w.Header().Set("etag", etag)
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("etag", etag)
	w.Header().Set("content-type", "application/json; charset=utf-8")
	_, _ = w.Write(payload)
}

func (s *server) modelByID(w http.ResponseWriter, req *http.Request, rawID string) {
	if status, code, msg := s.authorize(req); status != 0 {
		w.Header().Set("www-authenticate", "Bearer")
		writeError(w, status, code, msg)
		return
	}
	// Go's URL.Path is already decoded; `get` unescapes once more for clients
	// that double-encode a name.
	id := rawID
	if !s.catalog.loaded() {
		s.catalog.load(false)
	}
	m := s.catalog.get(id)
	if m == nil {
		writeError(w, http.StatusNotFound, "model_not_found",
			fmt.Sprintf("The model '%s' does not exist or is not available.", id))
		return
	}
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.Header().Set("cache-control", "public, max-age=60")
	enc, _ := json.Marshal(m)
	_, _ = w.Write(enc)
}

func (s *server) admin(w http.ResponseWriter, req *http.Request) {
	if !s.adminAuthorized(req) {
		writeError(w, http.StatusNotFound, "not_found", "Not found.")
		return
	}
	path := strings.TrimPrefix(req.URL.Path, "/admin")
	switch {
	case path == "/keys" && req.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"data": s.pool.state()})
	case path == "/keys" && req.Method == http.MethodPost:
		var body struct {
			Key string `json:"key"`
		}
		if err := json.NewDecoder(io.LimitReader(req.Body, 8<<10)).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "Expected {\"key\":\"sk-…\"}.")
			return
		}
		if !s.pool.add(body.Key) {
			writeError(w, http.StatusConflict, "duplicate_key", "Credential is empty or already present.")
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"id": keyID(strings.TrimSpace(body.Key)), "state": "serving"})
	case path == "/modelinfo" && req.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, s.catalog.status())
	case strings.HasPrefix(path, "/keys/"):
		rest := strings.TrimPrefix(path, "/keys/")
		id := rest
		action := ""
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			id, action = rest[:i], rest[i+1:]
		}
		switch {
		case action == "" && req.Method == http.MethodDelete:
			if !s.pool.remove(id) {
				writeError(w, http.StatusNotFound, "not_found", "No such credential.")
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case action == "reset" && req.Method == http.MethodPost:
			if s.pool.find(id) == nil {
				writeError(w, http.StatusNotFound, "not_found", "No such credential.")
				return
			}
			s.pool.reset(id, "")
			writeJSON(w, http.StatusOK, map[string]any{"id": id, "state": "serving"})
		default:
			writeError(w, http.StatusNotFound, "not_found", "Unknown admin route.")
		}
	default:
		writeError(w, http.StatusNotFound, "not_found", "Unknown admin route.")
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	enc, err := json.Marshal(body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("content-type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(enc)
}

func etagFor(shape string, payload []byte) string {
	sum := sha256.New()
	_, _ = io.WriteString(sum, shape)
	_, _ = io.WriteString(sum, "\n")
	_, _ = sum.Write(payload)
	return `"` + base64.RawURLEncoding.EncodeToString(sum.Sum(nil)[:16]) + `"`
}

func etagMatches(header, etag string) bool {
	if header == "" {
		return false
	}
	want := strings.TrimPrefix(etag, "W/")
	for _, part := range strings.Split(header, ",") {
		candidate := strings.TrimPrefix(strings.TrimSpace(part), "W/")
		if candidate == "*" || candidate == want {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	configPath := flag.String("config", "", "path to config.json (default $KILO_RELAY_CONFIG or none)")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("kilo-relay-go %s\n", version)
		return
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	eng := newEgress(cfg, cfg.EgressProxies)
	pool := newPool(cfg.UpstreamKeys, cfg.UpstreamKeyFile)
	cat := newCatalog(cfg)
	cat.load(false)

	r := &relay{cfg: cfg, pool: pool, egress: eng, catalog: cat}
	s := &server{cfg: cfg, relay: r, pool: pool, catalog: cat, egress: eng, started: time.Now()}

	// One goroutine refreshes the catalog on the TTL. It stops with the context,
	// so shutdown is not held open by a ticker.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		ticker := time.NewTicker(cat.ttl)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cat.load(true)
			}
		}
	}()

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           s,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No ReadTimeout/WriteTimeout: a streamed completion legitimately runs for
		// minutes, and the per-request context bounds it instead.
		MaxHeaderBytes: 64 << 10,
	}

	go func() {
		log.Printf("kilo-relay-go %s listening on %s (upstream %s, %d credential(s), %d exit(s))",
			version, cfg.Listen, cfg.Upstream, pool.len(), len(eng.exits))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Print("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
