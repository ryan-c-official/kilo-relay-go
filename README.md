# kilo-relay-go

**Every free model on Kilo, behind one endpoint — one Go file, one binary.**

OpenAI-compatible only. Headless, config-file driven, no dashboard, no database.
Built to sit on the cheapest VPS you can rent and run for months without you
looking at it.

[Quick start](#quick-start) · [Configuration](#configuration) · [Auth](#authentication) · [How it works](#how-it-works) · [Running as a service](#running-as-a-service)

---

## Why

Kilo gives free access to a rotating catalog of frontier models. Its API is
OpenAI-shaped already — the useful part is everything *around* the request:
which credential serves it, which IP it leaves from, and what happens when the
upstream says "quota".

`kilo-relay-go` is that layer, sized for a 1 GB box:

- **One file, stdlib only.** `main.go` compiles to a 7.6 MB static binary with
  zero runtime dependencies. No Node, no Python, no Redis, no SQLite.
- **Measured footprint.** Idle RSS is ~29 MB on Android/Termux after a burst of
  50 concurrent requests; the heap high-water mark is 33 MB and the process runs
  9 threads. No per-request goroutine outlives its request, every pool entry is
  bounded, the catalog refresh is one goroutine, and streams are `io.Copy`'d,
  never buffered.
- **Free models only.** The catalog is filtered to `isFree` at fetch time and
  refreshed on a timer, so nothing paid is ever routable.
- **Never surfaces a quota error.** A rejected credential is classified, benched
  and the request retried on the next one; a rejected exit is retried on the next
  IP. Only when nothing can serve does the client see upstream's own words.
- **Egress you control.** Direct, an HTTP CONNECT proxy pool (WARP or anything
  cheap), or a mix with automatic fallback.
- **Headless.** JSON config, env overrides, `/health`, `/metrics`, and an admin
  API behind a token. No UI to keep alive.

## Quick start

```sh
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o kilo-relay-go .   # 7.6 MB
./kilo-relay-go --config ./config.example.json
```

Or the one-shot install (Linux, downloads the release binary):

```sh
curl -fsSL https://raw.githubusercontent.com/ryan-c-official/kilo-relay-go/main/install.sh | sh
```

Talk to it:

```sh
curl http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"kilo-auto/free","messages":[{"role":"user","content":"hi"}]}'
```

Point any OpenAI SDK at it:

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8080/v1"
export OPENAI_API_KEY="<your client key, or empty>"
```

## Configuration

Everything lives in one JSON file. Every value has a default, so an empty file
runs. Environment variables override the file, so a systemd unit can flip one
value without a redeploy.

```json
{
  "listen": ":8080",
  "upstream": "https://api.kilo.ai/api/gateway",
  "upstream_keys": [],
  "upstream_key_file": "~/.kilo-relay/keys.json",
  "client_api_keys": ["sk-relay-..."],
  "require_client_key": true,
  "admin_token": "",
  "egress_proxies": [],
  "egress_proxies_file": "",
  "anon_egress": "auto",
  "key_egress": "direct",
  "sticky_pool_size": 5,
  "upstream_timeout_sec": 900,
  "max_body_bytes": 33554432,
  "catalog_ttl_sec": 300,
  "fetch_models_dev": true,
  "access_log": false,
  "cors_origin": "*"
}
```

| Key | Env | Default | Meaning |
|---|---|---|---|
| `listen` | `LISTEN`, `HOST`, `PORT` | `:8080` | Bind address |
| `upstream` | `KILO_UPSTREAM` | `https://api.kilo.ai/api/gateway` | Upstream base |
| `upstream_keys` | `KILO_KEYS` | *(empty)* | Kilo credentials to rotate |
| `upstream_key_file` | | `~/.kilo-relay/keys.json` | Persisted pool; also where the admin API writes |
| `client_api_keys` | `CLIENT_API_KEYS`, `CLIENT_API_KEY` | *(empty)* | Keys clients present to you |
| `require_client_key` | `REQUIRE_CLIENT_KEY` | `false` | Reject requests without a client key |
| `admin_token` | `ADMIN_TOKEN` | *(empty)* | Unlocks `/admin/*`; empty disables those routes |
| `egress_proxies` | `EGRESS_PROXIES` | *(empty)* | HTTP CONNECT proxies |
| `egress_proxies_file` | `EGRESS_PROXIES_FILE` | *(empty)* | One proxy per line, `#` comments; wins over the inline list |
| `anon_egress` | `ANON_EGRESS` | `auto` | `auto`, `proxy`, `direct`, `sticky` |
| `key_egress` | `KEY_EGRESS` | `direct` | Egress for credential-backed traffic |
| `sticky_pool_size` | `STICKY_POOL_SIZE` | `5` | Hot exits for `anon_egress: "sticky"` |
| `upstream_timeout_sec` | `UPSTREAM_TIMEOUT_SEC` | `900` | Whole-request upstream deadline |
| `max_body_bytes` | `MAX_BODY_BYTES` | `33554432` | Request body cap |
| `catalog_ttl_sec` | `CATALOG_TTL_SEC` | `300` | Free-model refresh interval |
| `fetch_models_dev` | `FETCH_MODELS_DEV` | `true` | Enrich rows from models.dev |
| `access_log` | `ACCESS_LOG` | `false` | One line per request |
| `cors_origin` | `CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` |

## Authentication

Three credentials, each for a different job.

| Credential | For | Where it comes from |
|---|---|---|
| *none* | anonymous clients, still rotated through the pool | the default |
| **client key** | apps and agents you want gated | `client_api_keys` |
| **admin token** | the admin API | `admin_token` |

Present a client key as `Authorization: Bearer …`, `x-api-key: …`, or `?token=`.
Comparison is constant-time over SHA-256 digests, so neither content nor length
leaks. A `?token=` is stripped before the request goes upstream, so a caller's
credential never lands in an upstream access log.

## Egress

| Traffic | `anon_egress` | `key_egress` |
|---|---|---|
| No credential (anonymous tier) | `auto` → proxy pool, direct fallback | — |
| Pooled credential | — | `direct` by default |
| No usable proxy | direct | direct |

| Mode | Behaviour |
|---|---|
| `direct` | the box's own IP |
| `proxy` | proxy pool only; rotates on exit-level failure |
| `auto` | proxy pool, then one direct attempt so a dead tunnel costs latency, not the request |
| `sticky` | a small hot subset of the pool, filling one exit's quota before moving on |

A `429`, `403`, `502`, `503` or `504` on one exit is retried on the next **before
a byte reaches the client**. A tunnel that dies outright is retried the same way. Exits carry a failure score that resets on success
and decays by half every two minutes, so a bad minute does not demote a healthy
proxy forever.

```http
x-relay-egress: http://10.0.0.4:25344
x-relay-egress-retries: 2
x-relay-attempts: 3
```

## Upstream credentials and their states

Credentials from `upstream_keys` and `~/.kilo-relay/keys.json` form a
round-robin pool. Each carries one of four states, per region, because a Kilo
quota bucket is *(key × region)*:

| State | Cause | Recovers |
|---|---|---|
| `serving` | — | eligible now |
| `cooling` | A rate limit, a `5xx`, or a non-credential `403` | 60 s / `Retry-After`; 30 s `5xx`; 24 h policy |
| `exhausted` | A period cap — `402`, a quota/billing `429`, or a long reset | at reset, ≥ 1 h |
| `dead` | `401`, or a `403` whose body names the credential | never; remove and add a new one |

A bare `403` about region, country, permission or WAF is `policy_block` — a 24 h
cooling, because the key may be healthy behind a different egress. A `400`,
`404`, `413` or `422` never penalises a credential. A `429` naming the *provider's*
shared pool benches nothing and does not advance the region ladder, because
another region hits the same provider.

Short cooldowns carry a deterministic ±10 % jitter, so throttled credentials do
not all return at the same instant. Repeated same-class failures double the
cooldown, capped at 8×. State is persisted under a digest of the credential, so a
restart preserves a future reset and `dead` stays dead.

When every credential is benched, the response says when to come back:

```http
x-relay-pool: exhausted
retry-after: 47
```

## Model catalog

`GET /v1/models` lists one row per free model, deduped by canonical id, with the
fields a picker needs: `context_length`, `max_completion_tokens`, `architecture`,
`capabilities`, `supported_parameters` and string-valued `pricing`.

- `GET /v1/models/{id}` resolves an exact id, a canonical id, or a friendly
  name; otherwise `404` with `{"error":{"code":"model_not_found"}}`.
- The list carries an `ETag` and honours `If-None-Match` with `304`
  (verified live: `if-none-match` → `304`).
- Rows are enriched from **models.dev** (`kilo` provider): the upstream rows are
  authoritative and models.dev fills only what they leave empty — context and
  output limits, modalities, reasoning/tool flags, `open_weights`.
  Upstream omits a field, models.dev answers it; upstream states one, upstream
  wins.
- An upstream failure or an empty catalog still serves `200` with `[]` — never a
  `5xx` that makes every model look gone.
- `max_tokens` / `max_completion_tokens` above a model's declared output limit is
  **clamped before forwarding**, never rejected.

## Admin API

Every route requires `admin_token`; with no token set they are absent (`404`).

| Route | Method | Does |
|---|---|---|
| `/health` | GET | liveness, uptime, pool and egress summary |
| `/readyz` | GET | `200` only when the catalog is loaded |
| `/metrics` | GET | Prometheus text: requests, upstream status, pool state |
| `/admin/keys` | GET | pool rows without secrets (masked key + digest id) |
| `/admin/keys` | POST | `{"key":"sk-…"}` — add a credential |
| `/admin/keys/{id}` | DELETE | remove by digest id |
| `/admin/keys/{id}/reset` | POST | return to `serving` (both regions) |
| `/admin/modelinfo` | GET | catalog status: count, last fetch, last error |

## How it works

```
main.go
  config        JSON file + env overrides, proxy and key file readers
  egress        one http.Client per exit, lane rotation, failure decay, direct fallback
  pool          four-state credential matrix, per (key × region), atomic persistence
  catalog       free-model filter, canonical dedupe, models.dev enrichment, TTL ticker
  relay         the attempt ladder: credential → region → anonymous → direct
  server        routes, auth, ETag, SSE passthrough, health/metrics
```

The ladder, per request, under a global attempt ceiling:

| Tier | Attempt | Used when |
|---|---|---|
| A1 | Pooled credential, `na` lane (direct) | a credential can serve |
| A2 | Same credentials, `eu` lane | the EU lane has exits, `na` is spent |
| B | Anonymous, rotating exits (≤ 3 lanes) | no credential can serve |
| C | One anonymous direct attempt | no usable key; no proxies; every lane refused |

A `400`, `404`, `413` or `422` the caller caused ends the ladder immediately —
rotating cannot help and would burn another credential. When the budget runs out,
the last upstream response is returned verbatim; a `429` is never invented.

### Build

```sh
go build -trimpath -ldflags="-s -w" -o kilo-relay-go .   # ~6 MB static
GOOS=linux GOARCH=amd64 go build -o kilo-relay-go-linux-amd64 .
GOOS=linux GOARCH=arm64 go build -o kilo-relay-go-linux-arm64 .
```

## Running as a service

`kilo-relay.service` is a minimal systemd unit with `MemoryMax=96M` and a
hardened sandbox. Copy it, edit `ExecStart` and `User`, then:

```sh
sudo cp kilo-relay.service /etc/systemd/system/
sudo systemctl enable --now kilo-relay
journalctl -u kilo-relay -f
```

For a container, `Dockerfile` builds a `scratch`-based image of about 8 MB:

```sh
docker build -t kilo-relay .
docker run -d --restart=always -p 8080:8080 -v "$PWD/config.json:/config.json" kilo-relay
```

## Health

```sh
curl http://127.0.0.1:8080/health
```

```json
{
  "ok": true,
  "version": "1.0.0",
  "uptime_s": 3600,
  "mode": "configured",
  "credentials": { "total": 3, "serving_na": 2, "serving_eu": 3 },
  "egress": { "enabled": true, "proxies": 4, "healthy": 4, "anon": "auto" },
  "catalog": { "loaded": true, "count": 37, "age_s": 42 }
}
```

## What was verified, live

Against the real Kilo gateway, from this repo's build:

| Check | Result |
|---|---|
| `GET /v1/models` | `200`, 14 free models of 480 upstream, all zero-priced |
| `GET /v1/models/{id}` by exact id | `200` |
| `GET /v1/models/{id}` by canonical id | `200` |
| `GET /v1/models/{id}` by display name (URL-encoded) | `200` |
| `GET /v1/models/{id}` unknown | `404` `model_not_found` |
| `ETag` + `If-None-Match` | `304` |
| `POST /v1/chat/completions` | `200`, real completion, `usage` intact |
| `POST /v1/chat/completions` `stream:true` | `200` `text/event-stream`, 66 chunks, ends `[DONE]`, content reassembles |
| `max_tokens` 4 000 000 | `200`, clamped to the model ceiling before forwarding |
| Oversized body | `413` before any upstream call |
| 50 concurrent requests | 50 × `200`, RSS flat at ~29 MB |
| `/admin/keys` without token | `404` (route absent) |
| `/admin/keys` with token | `200` |
| `/readyz` | `200` once the catalog loads |
| `go test` | 14 tests pass, `go vet` clean |

The 14-test suite covers the ladder, classification, pool persistence, ETag
shaping, auth, clamping and the oversized-body path against a fake upstream, so
it runs with no network.

## Notes and limits

- **`/v1/completions` is proxied, not translated.** Kilo no longer serves the
  legacy completions path (it answers `400 invalid_path`). The relay forwards it
  unchanged rather than pretending to support it; use `/v1/chat/completions`.
- **One process.** The pool file is written atomically but not locked; run a
  single instance per `upstream_key_file`.
- **Free tier only.** Paid models need a Kilo key with entitlement; the relay
  filters them out deliberately.
- **No dashboard.** State is a JSON file plus `/admin/*`. That is the trade for
  a 12 MB idle footprint.
- **The EU lane needs exits.** With no `egress_proxies`, every credential spends
  its `na` bucket; a spent `na` bucket falls to the anonymous tier.

## License

MIT

<div align="center"><sub>Not affiliated with Kilo. Built for people who want their tools to keep working on a $5 box.</sub></div>
