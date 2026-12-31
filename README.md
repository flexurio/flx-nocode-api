<div align="center">

# Flexurio No‑Code API Engine

**Declarative, database‑driven REST endpoints generated from JSON configuration.**

Ship full CRUD plus advanced data operations (GET / POST / PUT / DELETE / PATCH / TRACE, import & export) for any table — without writing boilerplate code. Built with Rust + Actix Web.

`flx-nocode-api` · supports MySQL · PostgreSQL · SQLite · MSSQL

</div>

---

## Table of Contents

1. [What is Flexurio?](#1-what-is-flexurio)
2. [How it works](#2-how-it-works)
3. [Quick start (SQLite)](#3-quick-start-sqlite)
4. [Installation](#4-installation)
5. [Environment variables (`.env`)](#5-environment-variables-env)
6. [Configuration layout (`LOC_CONFIG`)](#6-configuration-layout-loc_config)
    - 6b. [Files of records (`file`)](#6b-files-of-records-file)
7. [Entity schema reference](#7-entity-schema-reference)
8. [Custom ID generation (`function`)](#8-custom-id-generation-function)
9. [Master‑Detail (Header‑Detail) transactional orchestration](#9-master-detail-header-detail-transactional-orchestration)
10. [Declarative Action Triggers & ERP Cascading Workflows (`action_triggers`)](#10-declarative-action-triggers--erp-cascading-workflows-action_triggers)
11. [Document Immutability & State Machine Governance (`locked_when` & `state_machine`)](#11-document-immutability--state-machine-governance-locked_when--state_machine)
    - 11b. [Scheduled jobs & time-based workflows (`schedules`)](#11b-scheduled-jobs--time-based-workflows-schedules)
    - 11c. [Structured Audit Trail (`audit_trail` & `GET /audit_trail`)](#11c-structured-audit-trail-audit_trail--get-audit_trail)
12. [Database seeding (`seed`)](#12-database-seeding-seed)
13. [Hooks & validation](#13-hooks--validation)
14. [Formula placeholders](#14-formula-placeholders)
    - 14b. [Expression language](#14b-expression-language)
    - 14c. [Totals and reports](#14c-totals-and-reports)
15. [Endpoint reference](#15-endpoint-reference)
16. [Authentication & authorization](#16-authentication--authorization)
17. [Import & export](#17-import--export)
18. [MCP server (Model Context Protocol)](#18-mcp-server-model-context-protocol)
19. [Column encryption](#19-column-encryption)
20. [Logging & observability](#20-logging--observability)
21. [Database feature flags (compile‑time)](#21-database-feature-flags-compile-time)
22. [Multi‑target build script (`build.sh`)](#22-multi-target-build-script-buildsh)
23. [Troubleshooting](#23-troubleshooting)
24. [Security checklist](#24-security-checklist)
25. [Contributing & license](#25-contributing--license)

---

## 1. What is Flexurio?

Flexurio No‑Code API lets you stand up secure, multi‑database REST endpoints by **describing each entity (table) in a JSON file**. You write configuration, not code; the engine generates the HTTP surface, validates requests, talks to the database, and enforces authentication.

Typical use cases:

* Rapid prototyping of admin / data panels.
* Internal tooling and back‑office APIs.
* Putting a clean REST API over an existing MySQL / Postgres / SQLite / MSSQL database.
* Computed / formula‑driven flows and change‑capture journaling (PATCH & TRACE).

---

## 2. How it works

At startup the engine:

1. Reads the active config profile path from the `LOC_CONFIG` environment variable.
2. Loads enabled route names from `LOC_CONFIG/routes.json`.
3. Loads one entity schema per route from `LOC_CONFIG/entity/<route>.json`.
4. Ensures the core tables (`flx_users`, `flx_roles`) exist and seeds a default admin if none exists.
5. Registers a uniform REST surface for every route (only the HTTP methods you enable per schema).
6. Applies JWT authentication to all non‑public routes (with public overrides and an optional IP allow‑list).

```
                ┌────────────────────┐
   routes.json  │  enabled routes    │
                └─────────┬──────────┘
                          │  for each route
                          ▼
        LOC_CONFIG/entity/<route>.json  ──►  TableSchema
                          │
                          ▼
   ┌──────────────────────────────────────────────────────────┐
   │  Actix‑web router                                          │
   │   GET /<route>[/{id}]   POST /<route>   PUT /<route>/{id}  │
   │   DELETE /<route>/{id}   PATCH /<route>   TRACE /<route>   │
   │   POST /import/<route>   GET /export/<route>               │
   │   GET /validate/<route>  POST /generate/table/<route>      │
   └──────────────────────────────────────────────────────────┘
                          │
                          ▼
        DB adapter (MySQL · Postgres · SQLite · MSSQL)
```

---

## 3. Quick start (SQLite)

The fastest way to try Flexurio — no external database needed.

```bash
# 1. Get a binary (build from source shown here; see §4 for installers)
cargo build --release

# 2. Create a minimal .env
cat > .env <<'EOF'
DB_TYPE=sqlite
SQLITE_URL=sqlite://data.db
LOC_CONFIG=config
SECRET_KEY=<output of: openssl rand -hex 32>
ENCRYPT_KEY=<output of: openssl rand -hex 32>
PORT=8080
REQUIRE_AUTH=True
DEBUG=True
LOGGING=True
EOF

# 3. Run it
./target/release/flx-nocode-api
```

On first start the engine creates `flx_users` / `flx_roles` if missing and, if there is no admin yet, prints a generated password to the console:

```
Your admin Password: 1234
```

Log in with email `admin` and that password (see [§16](#16-authentication--authorization)).

---

## 4. Installation

### Requirements

* macOS or Linux (Windows works natively or via WSL).
* A database. SQLite needs nothing extra and is ideal for a first run.
* Rust toolchain **only** if you build from source.

### 4.1 Installer script (macOS / Linux)

```bash
curl -fsSL https://raw.githubusercontent.com/flexurio/flx-nocode-api/main/install-flexurio.sh | bash
```

The script detects your OS/architecture, downloads the matching asset from the latest GitHub release, installs the binary plus a convenient `flexurio` wrapper into `~/.local/bin`, and adds it to your `PATH`. The `flexurio` command automatically reads the `.env` in the current working directory.

Reload your shell afterwards (e.g. `source ~/.zshrc`), then run `flexurio` from any folder containing a `.env`.

### 4.2 Windows

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\install-flexurio.ps1
# open a new terminal, then:
flexurio
```

### 4.3 Manual download (latest release)

```bash
# macOS (Apple Silicon)
curl -fsSL -o flx-nocode-aarch64-apple-darwin.pkg \
  https://github.com/flexurio/flx-nocode-api/releases/latest/download/flx-nocode-aarch64-apple-darwin.pkg
sudo installer -pkg flx-nocode-aarch64-apple-darwin.pkg -target /

# Linux (x86_64)
curl -fsSL -o flx-nocode-x86_64-unknown-linux-gnu \
  https://github.com/flexurio/flx-nocode-api/releases/latest/download/flx-nocode-x86_64-unknown-linux-gnu
chmod +x flx-nocode-x86_64-unknown-linux-gnu
install -m 0755 flx-nocode-x86_64-unknown-linux-gnu "$HOME/.local/bin/flx-nocode"
```

### 4.4 Build from source

```bash
git clone https://github.com/flexurio/flx-nocode-api.git
cd flx-nocode-api
cargo build --release
./target/release/flx-nocode-api
```

To build a smaller binary with only the database backend(s) you need, see [§21](#21-database-feature-flags-compile-time).

### 4.5 Docker

`docker-compose.yaml` is included as a reference. Mount your `static/`, `config/`, and `.env`:

```yaml
services:
  rust-app:
    build: .
    container_name: flx-nocode-api
    restart: always
    ports:
      - "2121:8080"        # access at http://localhost:2121
    volumes:
      - "./static:/app/static"
      - "./files:/app/files"
      - "./config:/app/config"
      - "./.env:/app/.env"
```

---

## 5. Environment variables (`.env`)

Copy the bundled example and edit it:

```bash
cp .env.example .env
```

> Pick exactly one `DB_TYPE` and its matching URL. Avoid duplicate keys.

### Core

| Variable | Required | Description |
|----------|----------|-------------|
| `PORT` | Yes | HTTP listen port (e.g. `8080`). |
| `DB_TYPE` | Yes | One of `mysql`, `postgres`, `sqlite`, `mssql`. MongoDB support was removed in 0.7.0. |
| `MYSQL_URL` / `POSTGRES_URL` / `SQLITE_URL` / `MSSQL_URL` | Cond. | Connection string for the selected backend. SQLite quick start: `sqlite://data.db`. |
| `SECRET_KEY` | Yes | HMAC secret used to sign Flexurio‑issued JWTs. The server refuses to start when it is empty, shorter than 16 characters or still an example value; the same goes for `ENCRYPT_KEY`. |
| `ENCRYPT_KEY` | Yes | Symmetric key for encrypted columns (`encrypt: true`). |
| `LOC_CONFIG` | Yes | Path to the active config profile (contains `routes.json` + `entity/`). |
| `REQUIRE_AUTH` | No | `True` (default) to enforce JWT auth; `False` exposes routes without auth. |
| `BASE_URL` | No | External base URL used in logs / links. |

### Locations

| Variable | Default | Description |
|----------|---------|-------------|
| `LOC_STATIC` | `static` | Directory served under `/static`. |
| `LOC_IMAGE` | `DB` | `DB` stores uploads inside the database row as a data URI; any other value is the upload directory inside `LOC_STATIC`. |
| `LOC_FILES` | `files` | Folder of the [files of records](#6b-files-of-records-file). Must not be inside `LOC_STATIC`. |
| `LOC_LOGGING` | `logs` | Directory for log files. |
| `LOC_AUDIT` | — | Path to the audit event log (keep outside `static/` to avoid exposing it). |
| `LOC_SEED` | `seed` | Directory containing seed data files (`.json`, `.csv`, `.sql`). |

### Authorization & external JWT (converter token)

| Variable | Description |
|----------|-------------|
| `CUSTOME_JWT_QUERY` | SQL run at login to enrich the JWT `cs` claim. Use `{:?}` as the user‑id placeholder, e.g. `SELECT email FROM flx_users WHERE id = {:?}`. (`CUSTOM_JWT_QUERY` is also accepted.) The first row is used: its `cs` column if present, otherwise the first column; keep the column textual to preserve leading zeros. The query runs once at boot for the `admin` user and logs a warning if it fails or returns nothing. |
| `IDEMPOTENCY_TTL_HOURS` | How long an `Idempotency-Key` is remembered (default `24`). See [§25.5b](#255b-safe-retries-idempotency-key). |
| `WHITE_LIST_IP` | Comma‑separated IPs / CIDR ranges that bypass JWT validation. They never count as admin (`/admin/*`, `/seed`). For programs, an [API key](#api-keys) is safer. A listed address that forwards for others (`X-Forwarded-For`, `X-Real-IP`) does need a token unless `TRUST_PROXY_HEADERS` is set. |
| `TRUST_PROXY_HEADERS` | `true` to take the client address from `X-Forwarded-For` / `X-Real-IP`. Default `false`: the address of the TCP connection is used. Set it only when every request passes through your proxy. |
| `TRUSTED_PROXIES` | IPs / CIDR ranges of your proxies. The client address is the last `X-Forwarded-For` hop that is not one of them. |
| `ADMIN_ROLES` | Roles that may call `/admin/*` and `/seed`. Default `admin,Super Admin,Administrator`. |
| `USER_ADMIN_ROLES` | Further roles that may write `flx_users` and `flx_roles`. A rule in `rules.json` alone does not open them: whoever writes roles can make anyone an administrator. |
| `ADMIN_PASSWORD` | Password of the `admin` account created on the first start. Without it one is generated and printed. |
| `JWT_ACCESS_TTL_SECS` / `JWT_REFRESH_TTL_SECS` | Lifetime of access tokens (default `900`) and refresh tokens (default 7 days). |
| `JWT_USER_CHECK_SECS` | A disabled or deleted account is locked out within this time (default `30`; `0` = at its next refresh). |
| `ENCRYPT_KEY_PREVIOUS` | Earlier values of `ENCRYPT_KEY`, comma‑separated. They still decrypt; whatever is saved again uses the current key. |
| `OUTBOUND_ALLOWED_HOSTS` | Hosts that `API:` validations and `function_endpoint` may call, e.g. `erp.local,*.example.com`. They receive the caller's token. Default: any. |
| `API_KEY_SYNC_SECS` | How often each process reads the [API keys](#api-keys) again (default `30`). |
| `ALLOW_REGISTER` | `true` to open `POST /register`. Default `false` (`403`). |
| `OUTBOUND_HTTP_TIMEOUT_SECS` | Timeout of calls to `function_endpoint` and external validations. Redirects are not followed. |
| `CONVERTER_JWT_SECRET` | HMAC secret to verify externally‑issued JWTs (converter‑token mode). |
| `CONVERTER_JWT_PUBLIC_KEY` | PEM public key (RS*/ES*/EdDSA) to verify external JWTs. Use literal `\n` for newlines. |
| `CONVERTER_JWT_ALG` | Algorithm for external JWT verification (e.g. `HS256`, `RS256`). |
| `CONVERTER_JWT_ISSUER` / `CONVERTER_JWT_AUDIENCE` | Optional issuer / audience claim checks (comma‑separated). |
| `CONVERTER_SKIP_RULES` | `true` if the external issuer decides what a caller may do, and `rules.json` shall not apply to its tokens. |
| `CONVERTER_JWT_INSECURE_SKIP_VERIFY` | `true` to accept external JWTs **without** signature verification (only if an upstream gateway already validates them). |

> Converter‑token mode is **fail‑closed**: if it is active and none of the verification variables are set, all converter‑token requests are rejected. See [§16](#16-authentication--authorization).

### Files of records

| Variable | Default | Description |
|----------|---------|-------------|
| `FILE_STORE` | `local` | `local` keeps files in `LOC_FILES`, `s3` in a bucket. |
| `S3_BUCKET`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | — | Required with `s3`. `S3_SESSION_TOKEN` is optional. |
| `S3_REGION` | `us-east-1` | Region of the bucket. |
| `S3_ENDPOINT` | AWS | Address of another S3 server, e.g. `http://minio:9000`. |
| `S3_PATH_STYLE` | `true` with `S3_ENDPOINT` | Bucket name in the path rather than in the host name. |
| `S3_PREFIX` | — | Folder inside the bucket. |

### Limits, uploads & rate limiting

| Variable | Default | Description |
|----------|---------|-------------|
| `LIMIT_DEFAULT` | `200` | Default page size for `GET`. |
| `LIMIT_MAX` | `2000` | Maximum page size a client may request. |
| `JSON_LIMIT_KB` | `4096` | Max JSON request body size. |
| `UPLOAD_LIMIT_MB` | `10` | Max upload size per file. |
| `UPLOAD_TEXT_LIMIT_KB` | `1024` | Max size of a text form field. |
| `UPLOAD_MAX_FILES` / `UPLOAD_MAX_FIELDS` | `10` / `200` | Multipart limits. |
| `UPLOAD_EXT_ALLOW` | — | Comma‑separated allow‑list of upload file extensions. |
| `RATE_LIMIT_LOGIN_PER_MIN` | `10` | Login attempts per minute. |
| `RATE_LIMIT_VERIFY_PASSWORD_PER_MIN` | `10` | Per‑user limit for `POST /auth/verify-password` (electronic signature re-auth; isolated from login rate limit). |
| `JWT_SIGNATURE_TTL_SECS` | `120` | Lifetime in seconds of `signature_token` issued by `POST /auth/verify-password` (default 2 minutes). |
| `RATE_LIMIT_MUTATE_PER_SEC` | `10` | Per‑second limit for mutating methods. |
| `RATE_LIMIT_GET_PER_SEC` | `20` | Per‑second limit for `GET`. |
| `RATE_LIMIT_MCP_PER_SEC` | `30` | Per‑second limit for the MCP endpoint (see [§18](#18-mcp-server-model-context-protocol)). |
| `RATE_LIMIT_REDIS` | `false` | `true` counts all these limits in Redis, so that several replicas share them. While Redis does not answer, each replica counts on its own. |
| `RATE_LIMIT_LOGIN_FAIL_USER` / `RATE_LIMIT_LOGIN_FAIL_IP` | `5` / `20` | Failed‑login limits over a 5‑minute window. |

### Performance & server tuning

| Variable | Description |
|----------|-------------|
| `ACTIX_WORKERS` | Number of worker threads (match CPU cores). |
| `HTTP_KEEPALIVE_SECS` / `HTTP_BACKLOG` / `HTTP_MAX_CONN_RATE` / `HTTP_MAX_CONNECTIONS` | HTTP server tuning. |
| `MAX_POOL` / `MIN_POOL` / `CONNECT_TIMEOUT` / `POOL_MAX_LIFETIME_SECS` / `POOL_IDLE_TIMEOUT_SECS` | DB connection‑pool tuning. Defaults: `MAX_POOL = clamp(cpu*2+4, 8..64)`, `MIN_POOL = clamp(cpu, 2..16)`, `CONNECT_TIMEOUT = 5` s (fail fast). |
| `DB_STATEMENT_TIMEOUT_MS` / `DB_QUERY_TIMEOUT_SECS` | Server‑side statement/lock timeout applied per connection (default 30 000 ms) and client‑side safety net (default statement + 5 s). A runaway query returns an error instead of pinning a connection. |
| `ENABLE_COMPRESSION` | Response compression (gzip/br/zstd). **On by default**; set `false` behind a proxy that already compresses. File downloads are never compressed twice. |
| `ROUTE_VERSION_REFRESH_MS` | How often readers re-check the per‑route cache version in Redis (default 1000). Bounds cross‑replica cache staleness after a write. |
| `WRITE_QUEUE_ENABLED` / `WRITE_CONCURRENCY` / `WRITE_QUEUE_MAX_LEN` / `WRITE_EXEC_RETRY_MAX` | Write‑queue / concurrency controls for high write throughput. |
| `DEFAULT_COLLATE` | Default collation for MySQL/MariaDB (e.g. `utf8mb4_bin`). |
| `MSSQL_ENCRYPTION` / `MSSQL_TRUST_CERT` | TLS options for MSSQL. |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` / `REDIS_DB` | Redis connection (caching / extension). |
| `SCHEDULER_ENABLED` / `SCHEDULER_TICK_SECS` / `SCHEDULER_CATCH_UP_SECS` / `SCHEDULER_LOCK_TTL_SECS` / `SCHEDULER_MAX_ROWS` / `SCHEDULER_RUNS_KEEP_DAYS` | Built-in cron scheduler (default on, 15 s tick, 1 h catch-up, 120 s renewed lease, 10 000 rows/run, 90 days of history). See [§11b](#11b-scheduled-jobs--time-based-workflows-schedules). |
| `BUSINESS_TIMEZONE` | Zone of the date in document numbers, trigger dates and `today()`: `Asia/Jakarta` or `+07:00`. Default: the zone of the machine, which is UTC in a container. `now()` stays UTC. |
| `CONFIG_FOLLOW_SECS` | How often a replica looks whether another one reloaded the configuration (default 10). |
| `SCHEMA_DRIFT` | `warn` (default) logs at startup what the tables lack compared with the entity files, `strict` refuses to start, `off` does not look. |
| `MIGRATE_TIMEOUT_SECS` | How long one statement of `migrate` may take (default 3600). |
| `SHUTDOWN_DELAY_SECS` | How long requests are still served after `SIGTERM` while `/readyz` answers `503` (default 5). |

### Logging & observability

| Variable | Description |
|----------|-------------|
| `RUST_LOG` | `tracing` filter (default `info`). One access line per request is emitted under target `flx::access`; `RUST_LOG=info,flx::access=warn` silences it. |
| `LOG_FORMAT` | `json` emits one JSON object per line (for Loki/ELK/CloudWatch); default is compact text. |
| `DEBUG` | `1`/`true`/`yes` enables verbose debug logging. |
| `LOGGING` | `True` enables extended log output to `LOC_LOGGING`. |
| `LOG_MIN_LEVEL` | `error\|warn\|info\|debug\|trace` (default `info`). Drops messages below the level. |
| `LOG_MAX_BODY_BYTES` | Max bytes printed per log body (default `8192`); longer bodies are truncated. |
| `LOG_SAMPLE_DEBUG_N` | Sample every N debug/trace logs (default `1` = no sampling). |
| `LOG_QUEUE_CAP` | Bounded logger queue capacity (default `2048`). |
| `LOG_COLOR` | `0`/`false`/`no` disables ANSI colors. |

Logging runs on a non‑blocking background thread, so it never blocks the request path. In production prefer `LOG_MIN_LEVEL=info` (most SQL/param logs are at `debug`) and consider sampling under high load.

Every response carries an `x-request-id` header (propagated from the request when the client sends one) so a log line, a client error and a trace can be correlated.

`GET /metrics` (Prometheus text format) exposes, besides the counters:

| Metric | Labels | Meaning |
|--------|--------|---------|
| `flx_http_request_duration_seconds` (histogram) | `route`, `method`, `status` | End‑to‑end latency per entity route. Unknown first path segments are folded into `route="other"`. |
| `flx_db_query_duration_seconds` (histogram) | `kind` = `query`, `begin`, `tx_query`, `tx_execute`, `commit`, `rollback` | Time spent in the database driver. |
| `flx_db_pool_size` / `flx_db_pool_idle` / `flx_db_pool_active` / `flx_db_pool_max` | — | Connection pool occupancy. |
| `flx_db_timeouts` | — | Statements aborted by the client‑side timeout. |
| `flx_cache_hits` / `flx_cache_misses` | — | GET pages served from L1/L2 vs. the database. |

Cached GET responses also return an `ETag`; a request with a matching `If-None-Match` gets `304 Not Modified` without touching cache or database. Load‑test scenarios with latency thresholds live in [`perf/`](perf/README.md).

---

## 5b. Operations: offline init, hot reload, queues, webhooks, tokens

### Offline install

```bash
flx-nocode-api init            # writes .env (random keys), config/{routes,rules}.json, config/entity/flx_*.json, static/, seed/
flx-nocode-api                 # start
```

The server never downloads anything at boot: the core entities are compiled into the binary and written to `LOC_CONFIG` when missing.

### Hot reload (no restart)

Edit or add entity files under `LOC_CONFIG/entity`, list them in `routes.json`, then:

```bash
curl -X POST -H "Authorization: Bearer <admin jwt>" http://localhost:8080/admin/reload
# or
kill -HUP $(pidof flx-nocode-api)
```

The reload re-reads the directory, runs the configuration lint, creates tables/indexes for **new or changed** entities (`CREATE … IF NOT EXISTS`; existing columns are never altered), swaps the in-memory registry atomically and drops every cached page. A rejected reload (`422`) leaves the running configuration untouched.

The other replicas on the same database reload within `CONFIG_FOLLOW_SECS`, with or without Redis. Each reads its own `LOC_CONFIG`, so put the new files on all of them first. `/readyz` shows a `config_hash`, which is equal where the configuration is equal, and a `config_error` where the new one could not be used: that replica keeps the old one and is `degraded`.

 `GET /admin/registry` shows the live generation. Admins are users whose JWT roles match `ADMIN_ROLES` (default `admin,Super Admin,Administrator`).

### Queues on Redis Streams

`WRITE_QUEUE_ENABLED` and `EMAIL_CONSUMER_ENABLED` use Redis Streams with consumer groups: every job goes to one worker, and leaves the stream only after it is applied or set aside. The jobs of a worker that died go to another one after `WRITE_CLAIM_IDLE_MS`; a worker that is still busy says so, however long the job takes. Redis may come up after the server.

* **Refused** (validation, rights, a duplicate, a missing record): set aside at once, because it would be refused again.
* **Passing failure** (lock timeout, deadlock, `5xx`): repeated up to `WRITE_EXEC_RETRY_MAX` times (default 5) with growing pauses. While the database is away the job waits, without using up its attempts. E-mails: `EMAIL_EXEC_RETRY_MAX` (default 8, about three minutes).
* **Set aside** means: kept as a dead job with the reason. The newest 100 000 are kept. Alert on `flx_write_queue_dead` and `flx_email_queue_dead`.

| Endpoint (admin) | Purpose |
|---|---|
| `GET /admin/queues` | Jobs waiting, in progress and dead, per queue (`write`, `email`). |
| `GET /admin/queues/{queue}/dead?after=&limit=` | Dead jobs, newest first, with `error`. `X-Next-Cursor` is the `after` of the next page. |
| `POST /admin/queues/{queue}/dead/{id}/replay` | Send one again, after its reason is gone. Without `/{id}`: all of them. |
| `DELETE /admin/queues/{queue}/dead/{id}` | Drop one. |

A replayed job runs as the caller who sent it, with the rights in `rules.json` of today. Creates carry an `Idempotency-Key`, so one that had been applied after all is not applied twice.

### Background workers

A worker that crashes is started again. `GET /readyz` lists the ones that show no sign of life in `silent_workers` and says `"status": "degraded"`, also when Redis is down. It answers `503` only without a database, because requests are served without the rest. `/metrics` has `flx_worker_up{worker=…}` and `flx_worker_restarts{worker=…}`: alert when the first is 0 or the second grows.

### Stopping a replica

On `SIGTERM` `/readyz` answers `503` with `"status": "stopping"`. Requests are still served for `SHUTDOWN_DELAY_SECS`, so that the load balancer can take the replica out. Then running requests and background work get up to 30 s each. Allow the container that time: `stop_grace_period: 70s` in Compose, `terminationGracePeriodSeconds: 70` in Kubernetes. A second signal, or `Ctrl-C`, does not wait. Point liveness checks at `/livez` and readiness checks at `/readyz`.

### Webhooks and e-mails via transactional outbox

```json
"webhooks": [
  { "event": "on_create", "url": "https://erp.example.com/hooks/so", "headers": { "X-Hook-Secret": "..." } }
]
```

`event` is `on_create`, `on_update`, `on_delete`, `on_restore` or `*`. The event row is written to `flx_outbox` **in the same transaction** as the record, so it exists exactly when the write committed; a background worker POSTs `{event, entity, table, id, actor_id, at, record, old_record}` with exponential backoff (`OUTBOX_MAX_ATTEMPTS`, default 20, about twelve hours; then `status = failed`). Up to `OUTBOX_CONCURRENCY` receivers (default 8) are served at a time, so one that hangs does not hold up the others. Delivered rows are removed after `OUTBOX_KEEP_DAYS` (default 30, `0` = never); failed ones stay. The user's request never waits for the receiver. Metrics: `flx_outbox_pending`, `flx_outbox_sent`, `flx_outbox_failed`.

Actions of type `webhook` and `email` in `action_triggers` ([§10.3](#103-schema-configuration-reference-action_triggers)) and `schedules` ([§11b.7](#11b7-actions)) use the same outbox.

* **Signature.** With `"secret_env": "ERP_HOOK_SECRET"` on a webhook, or `WEBHOOK_SECRET` for all others, each request carries `X-Flx-Signature: t=<unix time>,v1=<hex>`, where `v1` is the HMAC-SHA256 of `<t>.<raw body>`. The receiver computes the same value, compares it, and refuses an old `t`. The configuration names the variable, never the secret.
* `X-Flx-Delivery` is the id of the delivery. A repeated delivery has the same id, so the receiver can ignore one it has already handled. `X-Flx-Event` is the event name.
* Redirects are not followed; give the final URL.
* **E-mail** needs `SMTP_HOST`, `EMAIL_FROM` and usually `SMTP_PORT` (587), `SMTP_USER`, `SMTP_PASS`, `SMTP_TLS` (`starttls`, `tls`, `none`). Redis is not needed for these e-mails.
* `OUTBOX_ENABLED=false` stops only the delivery in this process. Writes still queue, for another replica to deliver.

| Endpoint (admin) | Purpose |
|---|---|
| `GET /admin/outbox?status=failed&kind=&entity=&event=&after=&limit=` | Deliveries, newest first. `X-Next-Cursor` holds the `after` of the next page. |
| `GET /admin/outbox/{id}` | One delivery with its payload. |
| `POST /admin/outbox/{id}/replay` | Send one again, whether it failed or was sent. |
| `POST /admin/outbox/replay?kind=&entity=&event=` | Send all failed ones again that match. |

### Live updates (`GET /events`)

A Server-Sent Events stream that says what changed:

```
event: change
data: {"entity":"sales_order","action":"update","id":"42"}
```

* `?entity=a,b` limits the stream; without it you get every entity you may read. `action` is `create`, `update` or `delete`, or `change` when the record was touched by a trigger, a schedule, an import or an approval; then there is no `id`.
* The stream never contains the record. Reload it with a normal `GET`, which applies your rights. If a row filter (`row_scope`) applies to you, `id` is left out.
* `event: reset` means that changes were missed: reload what you show.
* Send the usual `Authorization` header. The browser's `EventSource` cannot do that; use `fetch` with a stream reader. The stream ends when the token expires or is revoked.
* With Redis, changes made on other replicas arrive too. `SSE_MAX_CONNECTIONS` (default 1000) limits the open streams per process; `0` turns them off.
* If one of your entities is called `events`, use `/changes`.

### Changing the configuration through the API (`/admin/config`)

For a designer screen or a deployment script. The files in `LOC_CONFIG` stay the source; the API reads and writes them.

| Endpoint (admin) | Purpose |
|---|---|
| `GET /admin/config` | Documents, the number of the last change, and whether writing is on. |
| `GET /admin/config/doc/{document}` | One document: `routes`, `rules`, `schedules`, `entity/<route>` or `email/<name>`. |
| `POST /admin/config` | Change one or more documents together. |
| `GET /admin/config/history`, `…/history/{id}` | Who changed what and when; one change with the texts before and after. |
| `POST /admin/config/rollback` | `{ "to": 12 }` returns to the state right after change 12, `0` to the state before the first one. This is a change of its own and can be rolled back too. |

```json
{ "changes": { "entity/expense": { "table": "expense", "columns": [] }, "rules": { "role": [], "rule": [] }, "email/expense": "<p>…</p>" },
  "note": "expense claims", "base": 11, "dry_run": false }
```

* **Writing is off** until you set `CONFIG_API_WRITE=true`. The configuration can hold SQL, so whoever may write it has full access to the database. `dry_run: true` works without it.
* The set is checked as a whole, exactly as at startup, before a file is written. If it is not valid you get a `422` with the reasons, and nothing changes. `null` removes a document.
* A new entity is added to `routes.json` for you, and a removed one taken out. Its access rules are yours to add. Removing an entity keeps its table.
* With `base`, the change is refused with `409` if somebody else changed something since that number.
* A changed entity goes into service at once. New tables are created; columns of an existing table need [`migrate`](#257-schema-migration-migrate).
* With several replicas, put `LOC_CONFIG` on a shared volume. With Redis, the others reload by themselves.

### Descriptions for clients (`GET /meta`, `GET /openapi.json`)

* `GET /meta` lists the routes the caller can use, with their label and operations: enough for a menu.
* `GET /meta/<route>` describes one: columns (label, type, whether the caller may read, create or update them, required, default, rules, reference), filters, report parameters, details, state machine and validations. Fields and operations the caller has no right to are not listed.
* `GET /openapi.json` is the same as an OpenAPI 3.1 document, for Swagger UI, Postman or client generators. `API_TITLE` sets its title.

`label`, `description` and `ui` on an entity, and `label` and `ui` on a column, are passed on as they are. `ui` is a free-form object for your client; its `widget` is filled in when missing (`text`, `textarea`, `number`, `checkbox`, `date`, `datetime`, `time`, `select`, `lookup`, `email`, `url`, `json`). If one of your entities is called `meta`, use `/describe`.

```json
{ "table": "sales_order", "label": "Sales order", "ui": { "group": "Sales", "order": 1 },
  "columns": [{ "name": "total", "type_data": "decimal(18,2)", "label": "Amount", "ui": { "help": "Without tax" } }] }
```

### Access + refresh tokens, revocation

`POST /login` returns the access token in `data` (unchanged) and a refresh token in the `X-Refresh-Token` header (`X-Token-Expires-In` gives the access TTL). `POST /token/refresh` with `Authorization: Bearer <refresh token>` returns a new access token (roles re-read from the database) and rotates the refresh token. An access token lives 15 minutes (`JWT_ACCESS_TTL_SECS`), so a client renews it when a request answers `401`, or shortly before `X-Token-Expires-In` has passed.

A refresh token works once. If a used one is presented again more than 30 seconds later, somebody else has a copy, and every token of that login stops being renewed. `POST /logout` revokes the presented access token and, if sent in `X-Refresh-Token`, the login it belongs to. Revocations are stored in the database: they survive a restart and reach other replicas within `JWT_DENYLIST_SYNC_SECS` (default 5), with or without Redis.

`POST /auth/verify-password` (Bearer required, body `{ "password", "meaning" }`) re-checks the current user's password for GxP electronic signatures and returns a single-use `signature_token` (`JWT_SIGNATURE_TTL_SECS`, default 120 s). It does not count toward `RATE_LIMIT_LOGIN_PER_MIN`, has its own per-user limit `RATE_LIMIT_VERIFY_PASSWORD_PER_MIN` (default 10/min), and does not issue new access/refresh tokens. A signature token is rejected as a Bearer or refresh token. See [Electronic Signature Flow](#electronic-signature-flow-cpob--21-cfr-part-11).

### Transaction correctness (document numbers, locks, conflicts)

* Custom document ids (`"function": "INV/%Y/000ID"`) and trigger `{seq:…}` tokens are served by the `flx_sequences` table: one row-locked `UPDATE … last_value + 1` per number, inside the write transaction. Concurrent inserts get distinct, gap-free numbers; the first use of a prefix is seeded from the existing maximum so numbering continues.
* `PUT`/`PATCH` read the current row with `FOR UPDATE` (PostgreSQL/MySQL) or `WITH (UPDLOCK, ROWLOCK)` (MSSQL), so `state_machine` / `locked_when` checks of two concurrent requests are serialised. Add a `version` column and send `If-Match` to also detect lost updates on the client side.
* FK and unique pre-checks run inside the same transaction as the INSERT. A race that still hits the database unique index returns **409 Conflict**; FK violations return **422**; lock/statement timeouts return **503** with `Retry-After`. Driver messages never reach the client; look them up by `x-request-id` in the server log.
* `SIGTERM`/`SIGINT`: HTTP drains for up to 30 s, queue and outbox workers stop after the entry they are processing, and the audit log is flushed before exit.
* Queued writes (`?isqueue=true`) are executed by the consumer through the very same service code as a direct request (rules.json, allowed fields, formulas, details, triggers, audit), using the caller's validated claims stored with the job.

### HTTP caching hints (`http_cache_secs`, `Link: rel="next"`)

Every GET list response carries `ETag`, `Vary` and `Cache-Control`. By default the policy is `private, no-cache`: the browser keeps the body but revalidates with `If-None-Match`, which the server answers with a `304` without touching cache or database. Master data that rarely changes can opt into a real lifetime:

```json
"http_cache_secs": 300
```

→ `Cache-Control: private, max-age=300, must-revalidate`; the browser does not even ask for five minutes. When a page is full, the response also includes `X-Next-Cursor` and a `Link: </route?…&after=<cursor>>; rel="next"` header so clients can prefetch the next page while the user is still reading the current one.

### Search indexes

`"search_columns": ["name", "code"]` makes `?search=` look only at those columns and, on PostgreSQL, creates a `pg_trgm` GIN index so `ILIKE '%term%'` is index-backed. The startup lint also warns about any filterable or sortable column that has no index.

---

## 6. Configuration layout (`LOC_CONFIG`)

```
LOC_CONFIG/
  routes.json          # enabled routes + public routes
  rules.json           # (optional) role / endpoint authorization rules
  entity/
    <route>.json       # one schema per route — file name must match the route
```

A complete purchasing example (supplier, product, purchase order with approval, goods receipt that updates stock) lives in [`examples/config`](examples/config); try it with `LOC_CONFIG=examples/config`. It is booted and exercised by `tests/examples.rs`.

### `routes.json`

```json
{
  "routes": ["flx_users", "flx_roles", "banks", "bank_types"],
  "route_publics": ["banks", { "route": "bank_types", "methods": ["GET", "POST"] }]
}
```

* `routes` — entities to expose. Each must have a matching `entity/<name>.json`.
* `oidc` — OpenID Connect providers whose tokens are accepted ([§16](#single-sign-on-oidc)).
* `route_publics` — routes reachable without a JWT. A plain name opens `GET` only; list `methods` to open others. `/login` is always public.

### Adding a new route

1. Add the name to `routes` in `routes.json`.
2. Create `entity/<route>.json` (copy an existing one; ensure `table` and the file name align).
3. *(Optional)* `POST /generate/table/<route>` to create the physical table (requires `auto_generate: true`).
4. `GET /validate/<route>` to confirm the schema matches the database.
5. Use the CRUD endpoints.

---

## 6b. Files of records (`file`)

A column with `file` holds a contract, a photo or a certificate:

```json
{ "name": "scan", "type_data": "varchar(200)", "nullable": true, "file": { "accept": ["pdf", "jpg"], "max_mb": 5 } }
```

The column stores the key of the file. The content goes to a folder or to an S3 bucket ([§5](#files-of-records)), and can only be read through the record.

| Request | Purpose |
|---|---|
| `POST /files/{route}/{column}` | Upload a file (multipart). Answers `{ "key", "name", "type", "size" }`; write `key` into the column with the next `POST` or `PUT`. Works for lines too. |
| `POST` / `PUT /{route}` as multipart form | Send the file with the other fields, in the part named like the column. |
| `GET /{route}/{id}/files/{column}` | Download. `?inline=true` lets the browser show images and PDFs; `?info=true` answers name, type, size and SHA-256. |

* **Rights**: whoever may `GET` the record, including `row_scope` and `allowed_fields`, may download its files. Uploading needs the right to write the column, or to write a document that has the entity as lines. `rules.json` needs no entry of its own.
* `accept` lists extensions. The content must match the extension, and programs are always refused. Without `accept`: `UPLOAD_EXT_ALLOW`, or else pdf, png, jpg, gif, webp, txt, csv, json, xlsx, docx, pptx and zip. `max_mb` cannot exceed `UPLOAD_LIMIT_MB`.
* A column accepts only the key of a file that was uploaded for it, or what it holds already. `null` removes the file from the record.
* A file that no record has used is deleted a day after its upload. Files that were used are kept, also when the record is changed or deleted: the audit trail still names them.
* With several replicas, use `s3` or a shared folder. Back the files up together with the database.
* The column needs `varchar(190)` or longer. Columns without `file` keep taking uploads as described at `LOC_IMAGE`; everyone with a token can read those under `/static`.

---

## 7. Entity schema reference

Each `entity/<route>.json` deserializes into a `TableSchema` (see [src/model.rs](src/model.rs)). Sections:

| Key | Purpose |
|-----|---------|
| `table` | Physical table / collection name. |
| `primary_key.columns` | Array of PK columns (supports composite keys). |
| `columns[]` | Column definitions (see below). |
| `foreign_keys[]` | `{ column, reference_table, reference_column, on_delete, on_update }`. Actions: `cascade`, `restrict`, `set null`, `no action`. |
| `details[]` | Array of `DetailSchema` for transactional master‑detail orchestration (see [§9](#9-master-detail-header-detail-transactional-orchestration)). |
| `action_triggers[]` | Array of `ActionTrigger` for declarative, multi‑table cascading ERP workflows, lot stock deductions, AR/GL posting, and state‑change triggers (see [§10](#10-declarative-action-triggers--erp-cascading-workflows-action_triggers)). Also accepts alias `"triggers"`. |
| `locked_when` | Document immutability lock: `{ status: ["SHIPPED", "PAID"], except_columns: ["notes"] }`. Prevents updating or deleting records once locked. Also accepts an ordered array of rules for tiered locks (see [§11](#11-document-immutability--state-machine-governance-locked_when--state_machine)). |
| `period_lock` | Records dated in a closed accounting period cannot be made, changed or deleted (see [§11.4](#114-closed-periods-period_lock)). |
| `state_machine` | Declarative state machine transition matrix: `{ field: "status", initial: "DRAFT", transitions: [...] }` with role-based transition guards (see [§11](#11-document-immutability--state-machine-governance-locked_when--state_machine)). |
| `indexes[]` | `{ name, columns[], unique }`. Unique indexes are enforced on insert/update. |
| `redis` | `{ keys[], ttl }` — cache blueprint. |
| `get` | Read pipeline (see below). |
| `post` / `put` | Create / update behavior + hooks (see [§13](#13-hooks--validation)). Suffix a name in `columns` with `*` to make that field required — e.g. `"columns": ["name*", "phone"]`. |
| `del` | `{ enable_method, columns, type_delete, allowed_when, pre_process, post_process }`; `type_delete` = `soft` or `hard`. `allowed_when` limits which records may be deleted (see [§11.1](#111-document-immutability-lock-locked_when)). |
| `patch` | Stored‑procedure / parameterized op: `{ enable_method, pre_process_sp, parameters[], return_mode, touches[] }`. `return_mode` = `""` / `rows` / `affected`. `touches` names other routes whose data the procedure changes, so their cached pages are dropped. For partial updates by id, see `PATCH /<route>/{id}` in [§15](#15-endpoint-reference). |
| `trace` | Advanced insert + select / upsert pipeline for journaling & change capture. |
| `seed` | If `true`, registers `POST /seed/<route>` and `POST /generate/seed/<route>` for database seeding (see [§12](#12-database-seeding-seed)). |
| `auto_generate` | If `true`, the `POST /generate/table/<route>` endpoint is exposed. |
| `collate` | Per‑table collation override. |
| `row_scope` | Row‑level security: which rows a caller reads and writes ([§16](#row-level-security-row_scope)). |
| `validations[]` | Checks across columns and lines ([below](#computed-columns-and-checks)). |

Each HTTP method answers `405` unless its section sets `"enable_method": true`.

### `columns[]`

```json
{
  "name": "id",
  "type_data": "varchar(15)",
  "auto_increment": false,
  "nullable": false,
  "function": "{request.id_trans}/%Y/%m/000ID",
  "function_endpoint": "",
  "function_endpoint_path": "data",
  "encrypt": false,
  "default": null          // alias: "default_value"
}
```

| Field | Description |
|-------|-------------|
| `name` | Column name. |
| `type_data` | SQL type, e.g. `varchar(255)`, `bigint`, `timestamp`. |
| `auto_increment` | Auto‑increment integer PK. |
| `nullable` | Whether `NULL` is allowed. |
| `function` | *(optional)* A pattern that builds the column value automatically on **insert** — e.g. `"{request.id_trans}/%Y/%m/000ID"` produces `SO/2026/01/0001`. Empty string = no generation (the client supplies the value). Full token list in [§8](#8-custom-id-generation-function). |
| `function_endpoint` | *(optional)* When `function` contains a numeric `…ID` token, fetch the running number from this HTTP endpoint instead of computing `MAX(id)+1`. Empty string = use the built‑in `MAX(id)+1`. Supports `{request.field}` in the URL. Detail in [§8](#8-custom-id-generation-function). |
| `function_endpoint_path` | *(optional)* Dotted JSON path to the number inside the `function_endpoint` response. Defaults to `data`, i.e. a response of `{ "data": 1 }`. Ignored when `function_endpoint` is empty. |
| `encrypt` | If `true`, the value is stored encrypted with `ENCRYPT_KEY` — see [§19](#19-column-encryption). |
| `decrypt_roles` | Roles that receive the plaintext of an `encrypt` column on `GET`; `["*"]` means every authenticated caller. Others get the ciphertext. |
| `default` | Default value used by `generate/table`. |
| `file` | The column holds a file ([§6b](#6b-files-of-records-file)). |
| `compute` | Expression that always gives this column its value ([below](#computed-columns-and-checks)). |
| `required_when` | Expression; while it holds, the column must have a value ([below](#computed-columns-and-checks)). |

#### ID generation fields at a glance

The three `function*` fields work together to auto‑generate an id; they only apply to **POST/insert**:

* **`function`** — the *format*. Either free text with brace tokens (`DRAF-{YYYY}-{0000ID}`, any separator) or split on `/`; tokens like `%Y`/`%m`/`%d` (date), `{request.field}` (request value), and `NNNID` (zero‑padded running number) are resolved, everything else is literal.
* **`function_endpoint`** — *where the running number comes from*. Leave empty → the engine uses `MAX(id)+1` for ids sharing the same prefix. Set it → the engine `GET`s that URL (with the built prefix appended as `?prefix=…` and the request's `Authorization` header forwarded) and uses the returned number. There is **no fallback**: if the call fails the insert is aborted.
* **`function_endpoint_path`** — *how to read the number* out of the endpoint's JSON response (default `data`).

> A column with no id generation simply sets `"function": ""` and omits the two endpoint fields. See [§8](#8-custom-id-generation-function) for worked examples.

#### Computed columns and checks

The rules below use the [expression language](#14b-expression-language). They apply on every path that writes a record: `POST`, `PUT`, `PATCH`, import, the queue and the `*_via_route` trigger actions.

```json
{
  "table": "sales_order",
  "columns": [
    { "name": "discount", "type_data": "decimal(5,2)" },
    { "name": "reject_reason", "type_data": "varchar(200)", "required_when": "status == 'REJECTED'" },
    { "name": "total", "type_data": "decimal(18,2)", "compute": "sum(items, qty * price) * (1 - coalesce(discount, 0) / 100)" }
  ],
  "details": [{ "field": "items", "target_table": "sales_order_item", "foreign_key_column": "order_id" }],
  "validations": [
    { "expr": "count(items) > 0", "message": "An order needs at least one line" },
    { "expr": "due_date >= order_date", "message": "Due date is before the order date", "when": "due_date != null", "on": ["create", "update"] }
  ]
}
```

* A computed column ignores what the client sends. It is rounded, half away from zero, to the scale of its type. `/validate` reports computed columns that depend on each other in a circle.
* Expressions of a document see its lines as lists (`sum(items, qty * price)`). Expressions of a line see the document as `parent` (`qty * price * (1 - parent.discount / 100)`).
* Writing a line through its own route computes the document again, raises its `version` and adds an audit row.
* Raw trigger actions (`insert`, `update`) and SQL hooks write directly to the table and skip these rules.
* A check that fails answers `400` with its `message` and the code `validation_failed`. `when` limits a check to some records, `on` to `create` or `update`.
* Decimals with more than 15 digits are stored exactly.

### `get` (read pipeline)

```json
"get": {
  "enable_method": true,
  "columns": ["banks.id", "banks.name", "bank_types.name"],
  "parameters": ["name.eq", "bank_type_id.eq"],
  "join_tables": [
    { "table": "bank_types", "columns": ["name"], "logical": "banks.bank_type_id = bank_types.id", "type_join": "left" }
  ],
  "column_groups": [],
  "having": [],
  "order_by": ["banks.id"],
  "where_clause": []       // alias: "where_clauses"
}
```

* `parameters` declares which query‑string filters are accepted, in the form `column.operator` (e.g. `name.eq`, `created_at.gte`). Clients then call `GET /banks?name.eq=BCA`. Use `table.column.operator` for a column of a joined table. The query key must be written exactly as declared.
* A filter key that is not declared is refused with `400`, on `GET /<route>` and `GET /export/<route>`, instead of returning unfiltered rows. Set `"strict_filters": false` at the top level of the entity to ignore such keys and only log a warning.
* Pagination is controlled by `LIMIT_DEFAULT` / `LIMIT_MAX`.
* `aggregate` opens columns for `?group_by=&agg=`, see [§14c](#14c-totals-and-reports).

---

## 8. Custom ID generation (`function`)

Set `function` on a text column (typically `id`, or a document number next to a numeric id) to build a formatted identifier on insert — e.g. `SO/2026/01/0001`. On a column other than `id`, a value sent by the client is replaced; an import keeps the numbers in the file. Each column has its own counter. Two syntaxes are available; a pattern that contains a `{0000ID}` counter uses the brace syntax, any other pattern uses the `/` syntax.

### `/` syntax

The pattern is **split on `/`** and each token is resolved:

| Token | Result |
|-------|--------|
| `%Y` | Current 4‑digit year |
| `%m` | Current 2‑digit month |
| `%d` | Current 2‑digit day |
| `{request.field}` | A value from the request body (supports dotted paths) |
| `000ID` (any digits + `ID`) | The running/sequence number, zero‑padded to the number of leading digits (`000ID` → width 3 → `001`) |
| anything else | Used literally |

Example pattern and the value it produces:

```json
{ "name": "id", "type_data": "varchar(15)", "function": "{request.id_trans}/%Y/%m/000ID" }
```

```
request.id_trans = "SO"   →   SO/2026/01/0001
```

A segment that merely *contains* `ID` is read as the running number as a whole, so `DRAF-%Y-0000ID` or `PAID/%Y/000ID` do not give the expected id. `/validate` warns about them; use the brace syntax instead.

### Brace syntax (any separator)

Everything outside the braces is literal text, as in the trigger token `{seq:KEY:PATTERN}`:

```json
{ "name": "id", "type_data": "varchar(50)", "function": "DRAF-{YYYY}-{0000ID}" }
```

→ `DRAF-2026-0142`

| Token | Result |
|-------|--------|
| `{0000ID}` | Running number, zero‑padded to the number of digits. Required, exactly once; may stand anywhere |
| `{YYYY}` `{YY}` `{MM}` `{DD}` | Current year (4 or 2 digits), month, day |
| `{request.field}` | A value from the request body (supports dotted paths). A missing or empty value rejects the insert |
| `%Y` `%m` `%d` `%mROMAWI` | Same as in the `/` syntax |

* Dates use UTC in both syntaxes (trigger `{seq:…}` tokens use the server's local time).
* The counter is scoped to the rest of the id, so `DRAF-{YYYY}-{0000ID}` restarts at 1 every year. Its first use continues from the highest number already stored with the same text.
* An unknown token such as `{YEAR}`, or a second counter, is a `/validate` error.
* `POST /import/<route>` numbers rows without an `id` from the same counter.
* With `function_endpoint`, `prefix` is the text before the counter including its separator (`DRAF-2026-`); text after the counter is sent as `suffix`.

### Where the running number comes from

By default the `…ID` token comes from the counter of its prefix in `flx_sequences`, inside the same transaction as the insert. The first use of a prefix continues after the highest number in the table. An import that brings its own numbers moves the counter up with them. You can instead fetch it from an **external endpoint** — useful when sequence numbers are owned by another service.

Add `function_endpoint` (and optionally `function_endpoint_path`) to the same column:

```json
{
  "name": "id",
  "type_data": "varchar(15)",
  "function": "{request.id_trans}/%Y/%m/000ID",
  "function_endpoint": "http://localhost:8080/api/next-sequence",
  "function_endpoint_path": "data"
}
```

Behavior when `function_endpoint` is set:

1. The URL is interpolated (`{request.field}` placeholders are filled from the request body).
2. The already‑built prefix is appended as a query param, URL‑encoded — e.g. `?prefix=SO%2F2026%2F01` — so the endpoint can scope the sequence per prefix.
3. A `GET` is sent; the inbound request's `Authorization` header is forwarded.
4. The response must be JSON. The number is read from `function_endpoint_path` (dotted path, default `data`) and coerced to an integer.
5. The number is zero‑padded to the token width and spliced into the id.

Expected response shape (with the default path `data`):

```json
{ "data": 1 }
```

→ produces `SO/2026/01/0001`.

> **No fallback:** if the endpoint times out, returns a non‑2xx status, or the field is missing/non‑numeric, the insert is aborted with an error. Leave `function_endpoint` empty to use the built‑in counter.

 Implementation: [src/nocode/repositories/data_create_repo.rs](src/nocode/repositories/data_create_repo.rs) (`generate_custom_id`).

---

## 9. Master‑Detail (Header‑Detail) transactional orchestration

Flexurio provides first-class, **atomic transactional orchestration** for Master‑Detail (Header‑Detail / Parent‑Child) business workflows — such as Purchase Orders with line items, Invoices with tax charges, or Sales Orders with products.

Instead of writing multiple manual API requests and managing partial failure rollbacks on the frontend, clients send a single payload with nested items. The engine orchestrates parent generation, foreign key injection, and child batching within a **single ACID database transaction**.

```
                ┌────────────────────────────────────────────────────────┐
   Single POST  │  { id_trans: "PO", customer: "ACME", items: [...] }   │
                └───────────────────────────┬────────────────────────────┘
                                            │
                                            ▼
                       ┌────────────────────────────────────────┐
                       │  Atomic Database Transaction (ACID)     │
                       │                                        │
                       │  1. INSERT Header (e.g. PO/2026/01/001)│
                       │  2. Extract/Auto-gen Parent PK         │
                       │  3. Inject po_id into each child item  │
                       │  4. Bulk INSERT Detail Items           │
                       │  5. COMMIT (or ROLLBACK all on error)  │
                       └────────────────────────────────────────┘
```

### 9.1 Schema Configuration (`details[]`)

Configure one or more detail relationships inside `LOC_CONFIG/entity/<parent_route>.json`:

```json
{
  "table": "transaction_purchase_orders",
  "primary_key": {
    "columns": ["id"]
  },
  "columns": [
    { "name": "id", "type_data": "varchar(20)", "function": "{request.id_trans}/%Y/%m/000ID" },
    { "name": "customer", "type_data": "varchar(100)" },
    { "name": "total_amount", "type_data": "decimal(15,2)" }
  ],
  "details": [
    {
      "field": "items",
      "target_table": "transaction_purchase_order_items",
      "foreign_key_column": "po_id",
      "parent_key_column": "id",
      "columns": ["item_code", "description", "qty", "unit_price", "subtotal"],
      "update_strategy": "replace",
      "cascade_delete": true
    }
  ],
  "post": { "enable_method": true, "columns": ["id_trans", "customer", "total_amount"] },
  "put": { "enable_method": true, "columns": ["customer", "total_amount"] },
  "get": { "enable_method": true, "columns": ["id", "customer", "total_amount"] },
  "del": { "enable_method": true, "type_delete": "hard" }
}
```

| `DetailSchema` Field | Default | Description |
|----------------------|---------|-------------|
| `field` | *(required)* | Key name in the JSON request payload containing the array of child records (e.g. `"items"`, `"details"`, `"lines"`). |
| `target_table` | *(required)* | Physical table name of the detail/child entity. |
| `foreign_key_column` | *(required)* | Column in the child table referencing the parent header's primary key (e.g. `"po_id"`). |
| `parent_key_column` | `"id"` | Column on the parent table whose value is injected into child records. |
| `columns` | `[]` | *(optional)* Column whitelist for child records. If specified, any extra keys in detail items are safely ignored. |
| `update_strategy` | `"upsert"` | Strategy on `PUT`/`PATCH /<route>/{id}`: `"upsert"` (update rows matching `id`, insert rows without `id`, and delete or keep omitted rows per `delete_missing`), `"replace"` (delete all existing child rows & insert new), or `"append"` (insert new rows only; existing rows are untouched). |
| `delete_missing` | `true` | Only applies when `update_strategy` is `"upsert"`. When `true` (default), existing child rows omitted from the payload are soft-deleted (if `del.type_delete == "soft"` and the child table has `deleted_at`) or hard-deleted. Set to `false` to leave omitted child rows untouched. |
| `lock_with_parent` | `true` | The lines share the lock of their document: while the parent matches [`locked_when`](#111-document-immutability-lock-locked_when), they cannot be changed through `PUT /<route>/{id}` or through the child's own route. `false` turns this off. |
| `cascade_delete` | `true` | Deleting the document deletes its lines, and theirs, in the same transaction. Lines of a soft-deleted document are soft-deleted; without a `deleted_at` column they stay. An `on_delete` of the line's own `foreign_keys[]` (`restrict`, `set null`, `cascade`) takes precedence. |

### 9.2 Creating Master‑Detail Records (`POST`)

Send a `POST /<parent_route>` with multipart/form-data or JSON containing the nested items array:

```json
{
  "id_trans": "PO",
  "customer": "PT Maju Bersama",
  "total_amount": 1500000,
  "items": [
    {
      "item_code": "ITM-001",
      "description": "Mechanical Keyboard",
      "qty": 2,
      "unit_price": 500000,
      "subtotal": 1000000
    },
    {
      "item_code": "ITM-002",
      "description": "Ergonomic Mouse",
      "qty": 1,
      "unit_price": 500000,
      "subtotal": 500000
    }
  ]
}
```

**Execution Lifecycle:**
1. The engine generates or assigns the parent primary key (e.g. `PO/2026/01/0001` via `function` pattern or auto-increment).
2. The parent header is inserted into `transaction_purchase_orders`.
3. The generated `id` is automatically injected as `po_id: "PO/2026/01/0001"` into each item in `items`.
4. All child items are bulk-inserted into `transaction_purchase_order_items`.
5. The entire operation is committed atomically. If any detail record fails validation or DB constraint, the parent record is automatically rolled back.

### 9.3 Updating Master‑Detail Records (`PUT` / `PATCH`): `replace`, `upsert`, `append`

Send `PUT /<parent_route>/{id}` with the updated header fields and new/modified detail items:

```json
{
  "customer": "PT Maju Bersama Perkasa",
  "total_amount": 2000000,
  "items": [
    { "item_code": "ITM-001", "description": "Mechanical Keyboard", "qty": 4, "unit_price": 500000, "subtotal": 2000000 }
  ]
}
```

`PATCH /<parent_route>/{id}` follows exactly the same path. What happens to the existing child rows depends on the detail's `update_strategy`.

> **Detail field omitted?** If the payload does not contain the detail `field` at all (or sends `null`), the child rows are **not touched**, whatever the strategy. This lets you update the header alone (e.g. `{ "status": "APPROVED" }`) without resending all the lines. Sending an empty array `[]` is different: it means "the document now has no lines" (see each strategy below).

#### 9.3.1 Choosing a strategy

| Strategy | Existing rows in the payload (with `id`) | New rows (without `id`) | Existing rows **not** in the payload | Child `id` / `created_at` preserved? | Typical use |
|---|---|---|---|---|---|
| `"replace"` | Deleted, then re-inserted as new rows | Inserted | **Hard-deleted** | No, new `id` on every save | Simple documents whose lines nothing else refers to: drafts, quotations, carts |
| `"upsert"` + `delete_missing: true` *(default strategy)* | **UPDATE in place** | Inserted | **Soft-deleted** (`del.type_delete = "soft"` and `deleted_at` exists), otherwise hard-deleted | Yes | GxP/audited documents where the editor sends the full list: CAPA actions, affected batches, test parameters, audit items |
| `"upsert"` + `delete_missing: false` | **UPDATE in place** | Inserted | **Left untouched** | Yes | Partial edits: the client sends only the lines that changed or were added |
| `"append"` | Not updated (treated as new inserts) | Inserted | **Left untouched** | Yes | Append-only logs: deviation notes, investigation timeline, comments, sampling records |

All strategies run **inside the parent's ACID transaction**: header update, child UPDATE/INSERT/DELETE, `action_triggers` and the outbox either all commit or all roll back.

#### 9.3.2 `"replace"`: delete all and re-insert

```json
"details": [{ "field": "items", "target_table": "transaction_purchase_order_items",
              "foreign_key_column": "po_id", "update_strategy": "replace" }]
```

1. `DELETE FROM <target_table> WHERE <foreign_key_column> = <parent key>`, including rows that were already soft-deleted.
2. Bulk-INSERT every item in the payload (`created_at`/`created_by_id` are set to the current time and actor).

Simple and predictable, but every save gives the child rows **new** `id`, `created_at` and `created_by_id`. Any foreign key from another table to a child row (for example a signature on one action line) breaks. Do **not** use it for regulated documents.

#### 9.3.3 `"upsert"`: keep the identity of each line

```json
"details": [{ "field": "actions", "target_table": "plant_capa_actions", "foreign_key_column": "capa_id",
              "update_strategy": "upsert", "delete_missing": true }]
```

Existing CAPA `CAPA-001` has actions `id=11` ("Root cause analysis") and `id=12` ("Retrain operators"). The user edits action 11, removes action 12 and adds a new one:

```http
PUT /plant_capa/CAPA-001
```
```json
{
  "title": "CAPA-001 rev 2",
  "actions": [
    { "id": 11, "title": "Root cause analysis (5-Why + Fishbone)", "due_date": "2026-12-01" },
    { "title": "Update SOP-QA-017", "due_date": "2026-12-15" }
  ]
}
```

The engine, in a single transaction:

1. Reads the **active** child keys of this parent (`deleted_at IS NULL` when the column exists) → `{11, 12}`.
2. **Row with `id` that belongs to this parent** (`11`) → `UPDATE ... WHERE id = 11 AND capa_id = 'CAPA-001' AND deleted_at IS NULL`.
   - Only the columns actually **sent** in the item are changed. Columns left out keep their value (partial update per line).
   - Updatable columns are the child's `put.columns` (falling back to `post.columns`, then all columns), further limited by `details[].columns` when set. The PK, the FK column and the audit columns (`created_at`, `created_by_id`, `deleted_*`) can never be overwritten from the payload.
   - `updated_at` / `updated_by_id` are set automatically when the table has them. `id`, `created_at` and `created_by_id` stay unchanged.
   - An item containing **only** `{ "id": 11 }` keeps the row exactly as it is (no UPDATE, and it is not counted as "missing").
3. **Row without `id`** → INSERT with `created_at`/`created_by_id` = now/current actor.
4. **Active row missing from the payload** (`12`), with `delete_missing: true`:
   - `del.type_delete = "soft"` (on the child entity, falling back to the parent's) **and** the child table has `deleted_at` → `UPDATE SET deleted_at = now, deleted_by_id = <actor>`. The row stays in the database for the audit trail and FKs pointing to it remain valid.
   - Otherwise → hard `DELETE`.
   - With `delete_missing: false` this step is skipped and row `12` is kept as is.
5. Re-reads the final active child rows and returns them in the response under `actions`.

Validation and safety rules:

| Situation | Result |
|---|---|
| `id` belongs to **another** parent (`capa_id` differs) | `404 Not Found`, whole transaction rolled back (lines of other documents cannot be hijacked) |
| `id` belongs to a row that is already soft-deleted | `404 Not Found`, rolled back (deleted lines cannot be revived by accident) |
| `id` not found and the child PK is **auto-increment** | `404 Not Found`, rolled back |
| `id` not found and the child PK is **not** auto-increment (e.g. a UUID/code generated by the client) | Inserted as a new row with that `id` |
| Same `id` appears twice in one payload | `400 Bad Request` |
| `null` sent for a `NOT NULL` column | `400 Bad Request` |
| `"actions": []` with `delete_missing: true` | All active lines are deleted (soft/hard per rule above) |
| `"actions": []` with `delete_missing: false` | Nothing changes |

#### 9.3.4 `"append"`: insert only

```json
"details": [{ "field": "notes", "target_table": "plant_deviation_notes", "foreign_key_column": "deviation_id",
              "update_strategy": "append" }]
```

```json
PUT /plant_deviation/DEV-2026-0042
{ "notes": [ { "note": "QA confirmed the batch is on hold" } ] }
```

Every item in the payload is INSERTed as a new line. Existing lines are **never** updated or deleted, so the client only needs to send the new lines. Ideal for history records that may only grow. Do not send an `id` for an auto-increment PK. With a non-auto-increment PK, the `id` you send is used as the new row's key and must not already exist.

#### 9.3.5 Consistency with GET, triggers and cache

- **GET** (`GET /<parent_route>` and `/{id}`) embeds only active child rows: soft-deleted lines (`deleted_at IS NOT NULL`) are hidden automatically. Embedding uses `parent_key_column` when it is set.
- **`action_triggers` with `iterate_detail`** read the child rows from the database inside the same transaction, after the detail sync, and skip soft-deleted rows. Totals, stock movements and similar actions therefore always use the **final** rows (old lines that were kept + updated lines + new lines, minus deleted lines).
- With **`"lines": "old"`** the loop runs over the lines as they were *before* the update. Together with the normal loop this moves only the difference:

  ```json
  { "event": "on_update", "actions": [
      { "type": "iterate_detail", "detail_table": "do_item", "lines": "old",
        "actions": [{ "type": "update", "target_table": "stock", "filter": { "sku": "{item.sku}" }, "set": { "qty": "qty + {item.qty}" } }] },
      { "type": "iterate_detail", "detail_table": "do_item",
        "actions": [{ "type": "update", "target_table": "stock", "filter": { "sku": "{item.sku}" }, "set": { "qty": "qty - {item.qty}" }, "validate": { "min": { "qty": 0 } } }] }
  ] }
  ```
- In an **`on_delete`** trigger the loop runs over the lines the document had, so stock can be given back.
- The **`PUT`/`PATCH` response** and the outbox/webhook payload contain the final rows as stored in the database (with real `id`s, `created_at`, `updated_at`), not a copy of the request.
- The GET cache for the parent route **and** for the child `target_table` is invalidated after commit.
- `validate` / lint reports an error for an unknown `update_strategy` value (anything other than `replace`, `upsert`, `append`, case-insensitive).

#### 9.3.6 Example use cases

| Document | Detail | Recommended configuration | Why |
|---|---|---|---|
| CAPA | Actions (`plant_capa_actions`) | `upsert`, `delete_missing: true`, child `del.type_delete: "soft"` | Each action has an owner, signature and due date; its identity and history must survive revisions |
| Deviation / OOS | Affected batches | `upsert`, `delete_missing: true`, soft delete | Batch lines are referenced by disposition records; a removed batch must stay traceable |
| Test specification | Test parameters | `upsert`, `delete_missing: false` | Lab users edit one parameter at a time without resending the whole spec |
| Internal audit | Audit items / findings | `upsert`, `delete_missing: true`, soft delete | Findings are linked to CAPAs through FKs that must not break |
| Deviation / complaint | Investigation notes, timeline | `append` | Append-only history; old entries must not be changed |
| Quotation, draft PO, cart | Item lines | `replace` | Nothing else refers to the lines; simplest behavior |

> **GxP tip:** for 21 CFR Part 11 / EU Annex 11 audit trails, combine `upsert` with `del.type_delete: "soft"` on the child entity and make sure the child table has the columns `created_at`, `created_by_id`, `updated_at`, `updated_by_id`, `deleted_at` and `deleted_by_id`. Every line then keeps who created it, who last changed it and who removed it.

#### 9.3.7 Lines with lines

A line may have `details[]` of its own: declare them on the child entity. Order → items → lots needs nothing else, at any depth:

```json
POST /sales_order
{ "customer": "PT Maju", "items": [
    { "sku": "A", "lots": [ { "lot_no": "L1", "qty": 2 }, { "lot_no": "L2", "qty": 3 } ] },
    { "sku": "B" }
] }
```

* `POST`, `PUT` and `PATCH` write all levels in one transaction, and `GET` returns them nested. Each level follows its own `update_strategy`. A line sent without the nested field keeps its lines.
* Computed columns work from the bottom up: a quantity of `sum(lots, qty)` on the item and a total of `sum(items, qty)` on the order. `parent` is the line one level up.
* `validations[]`, `locked_when` of the line, `row_scope`, `rules.json` of the nested routes and the audit trail apply on every level. An error names the place: `Item #1 in 'items': Item #2 in 'lots': …`.
* Removing a line removes its lines.
* An entity that refers to itself (a tree) is shown one level deep.

#### 9.3.8 Restoring a deleted document

`POST /<route>/{id}/restore` undoes a soft delete, together with the lines that were deleted with the document. Lines deleted earlier stay deleted.

* `rules.json` needs a `POST` rule for `"/<route>/{id}/restore"`; the `row_scope` is that of `DELETE`. The route needs `del.enable_method` and `del.type_delete: "soft"`.
* It answers `404` when the record is not deleted, and `400` when a record it refers to is still deleted, or when it is a line of a locked document.
* `version` goes up by one. Trigger and webhook event: `on_restore`, the place to undo what `on_delete` did. Audit action: `RESTORE`.
* Rows removed by the `on_delete` actions of other entities do not come back, nor do cancelled approvals.
* `deleted_at` of a document and of its lines must have the same type.

### 9.4 Reading Master‑Detail Records (`GET`)

When calling `GET /<parent_route>` or `GET /<parent_route>/{id}`, Flexurio automatically queries and embeds matching child records inside each parent item under the declared `field` name:

```json
{
  "success": true,
  "data": [
    {
      "id": "PO/2026/01/0001",
      "customer": "PT Maju Bersama",
      "total_amount": 1500000,
      "items": [
        { "id": 1, "po_id": "PO/2026/01/0001", "item_code": "ITM-001", "qty": 2, "subtotal": 1000000 },
        { "id": 2, "po_id": "PO/2026/01/0001", "item_code": "ITM-002", "qty": 1, "subtotal": 500000 }
      ]
    }
  ],
  "total_data": 1
}
```

Lines show the columns of the child's own `get.columns` when its `GET` is enabled, plus the key columns. Access to the parent includes its lines, unless `rules.json` has a `GET` rule for the child route: then that rule decides. Its `allowed_fields` apply to the lines, and a caller it refuses gets the document without the field.

`GET /<route>/{id}` works for every entity with `get.enable_method: true`, with or without `details[]`:

- It returns the same envelope as the list, so `data` is an array with exactly one record. An unknown (or soft-deleted) id returns **`404 Not Found`**.
- It does not need `id.eq` in `get.parameters`. `where_clause`, `join_tables`, required (`*`) parameters other than the primary key, `?fields=` and caching apply as on the list; paging parameters are ignored.
- URL-encode ids that contain slashes: `GET /purchase_order/PO%2F2026%2F01%2F0001`. Composite keys are joined with `~` in `primary_key.columns` order, as on `PUT`/`DELETE`.
- In `rules.json` it is authorized by the `"/<route>/{id}"` rule, not by `"/<route>"`: add a `GET` allow entry there. The `allowed_fields` of that entry trim the response; list a detail's `field` name to keep it.

---

## 10. Declarative Action Triggers & ERP Cascading Workflows (`action_triggers`)

In enterprise ERP systems, a single primary transactional state change frequently triggers multiple automated secondary operations across inventory and financial ledgers.

Flexurio provides a native, **declarative, engine-level action trigger framework** configured under `"action_triggers"` (or alias `"triggers"`) in the entity JSON schema. All trigger operations run within the **same ACID database transaction** as the primary update, ensuring complete financial rollbacks on error.

```
                  ┌─────────────────────────────────────────────────────────┐
    Single PATCH  │  PATCH /transaction_sales_order/105                     │
                  │  { "status": "SHIPPED" }                                │
                  └───────────────────────────┬─────────────────────────────┘
                                              │
                                              ▼
                         ┌────────────────────────────────────────┐
                         │  Single Atomic Transaction (ACID)      │
                         │                                        │
                         │  1. UPDATE status -> "SHIPPED"         │
                         │  2. Evaluate Action Trigger Condition  │
                         │     (status: "CONFIRMED" -> "SHIPPED") │
                         │  3. ITERATE detail items & DEDUCT      │
                         │     stock from transaction_product_lot │
                         │     [Assert: qty_available >= 0]       │
                         │  4. INSERT AR invoice draft into       │
                         │     transaction_account_receivable     │
                         │  5. INSERT BATCH balanced GL lines     │
                         │     (Debit AR / Credit Revenue)        │
                         │  6. Write Audit Log (action: "TRIGGER")│
                         │  7. COMMIT (or ROLLBACK ALL on error)  │
                         └────────────────────────────────────────┘
```

---

### 10.1 The ERP Cascading Workflow Challenge

#### 📦 Key Case Study: Sales Order Fulfillment (`transaction_sales_order`)
When a warehouse manager approves the dispatch of goods by updating a Sales Order's `status` from `'CONFIRMED'` (or `'APPROVED'`) to `'SHIPPED'` (via `PATCH /transaction_sales_order/{id}`), the backend engine must automatically execute 3 critical cascading actions within a single atomic database transaction:

1. **Inventory Stock Deduction**: Automatically query line items from `transaction_sales_order_item` and deduct the corresponding quantity (`qty`) from the finished goods lot inventory in `transaction_product_lot`.
2. **Accounts Receivable (AR) Invoicing**: Automatically create an AR invoice draft in `transaction_account_receivable` matching the Sales Order's total amount and customer details.
3. **General Ledger (GL) Auto-Posting**: Automatically insert balanced double-entry journal lines into `transaction_general_ledger_line` (Debit Accounts Receivable / Credit Sales Revenue).

#### Why `pre_process` and `post_process` Were Insufficient
Historically, developers attempted to use `put.post_process` with raw SQL strings. However, relying on `post_process` fails in complex ERP scenarios due to 4 fundamental architectural limitations:

1. **Lack of Conditional Execution (Runs Unconditionally)**:
   - Raw SQL in `post_process` executes **every single time** an update is made, regardless of which field was modified.
   - *Example Problem*: If an operator updates only the shipping address via `PATCH /transaction_sales_order/105` with `{"shipping_address": "Jakarta"}`, static `post_process` SQL would **erroneously deduct stock again**. It cannot evaluate state transitions such as *"Only execute when `status` transitions from `'CONFIRMED'` to `'SHIPPED'`"*.
2. **Inability to Dynamically Loop Over Relational Detail Arrays (BOM / Line Items)**:
   - A static SQL string cannot perform per-row dynamic iteration over relational child items.
   - *Example Problem*: A Sales Order may contain $N$ different line items. A static `UPDATE` query cannot dynamically iterate over child rows in `transaction_sales_order_item` and deduct matching stock in `transaction_product_lot` without resorting to complex, database-specific Stored Procedures.
3. **Database Portability & Maintenance Overhead**:
   - Forcing multi-table logic into stored procedures (`JSON_TABLE` in MySQL vs `json_to_recordset` in PostgreSQL) breaks Flexurio's cross-database no-code portability promise (SQLite, MySQL, PostgreSQL, MSSQL).
4. **Lack of Payload Variable Extraction for Indirect Data**:
   - `post_process` can only substitute direct fields present in the incoming HTTP request body. When receiving a clean status update payload `{"status": "SHIPPED"}`, variables like `{product_id}` and `{qty}` do not exist in the request body, causing placeholders to fail or evaluate to `NULL`.

#### Critical Anti-Patterns: Why Client-Side Orchestration is Strongly Discouraged

Developers must avoid two common anti-patterns:

* **Anti-Pattern 1: Sequential Frontend HTTP Calls**
  ```http
  1. PATCH /transaction_sales_order/105        (Update status -> SHIPPED)
  2. PUT   /transaction_product_lot/1          (Deduct stock Lot 1)
  3. PUT   /transaction_product_lot/2          (Deduct stock Lot 2)
  4. POST  /transaction_account_receivable     (Create AR Invoice)
  5. POST  /transaction_general_ledger_line    (Post GL Lines)
  ```
  - **Loss of Transactional Atomicity (No ACID Guarantee)**: If the client loses connection or crashes at Step 3, the database is left in a **corrupted, half-processed state**.
  - **Security & Data Tampering Risk**: A malicious user can intentionally skip calling the stock deduction or AR creation endpoints.
  - **High Latency & Overhead**: 5+ sequential round-trip network calls introduce significant lag.
  - **Complex Client Rollback Logic**: Writing manual compensation/rollback code on the frontend is fragile and error-prone.

* **Anti-Pattern 2: Client Payload Detail Forcing**
  ```http
  PATCH /transaction_sales_order/105
  { "status": "SHIPPED", "items": [{ "product_id": 12, "qty": 5 }] }
  ```
  - Forcing clients to re-send detail items in status update payloads creates severe security vulnerabilities (payload tampering) and violates the **Single Source of Truth (SSOT)** since items already reside canonically in database detail tables.

#### Entity Schema & Data Flow Visualization

```mermaid
graph TD
    A["transaction_sales_order<br/>(Header: id=105, status=SHIPPED)"] -->|"Iterate Details"| B["transaction_sales_order_item<br/>(Line Items: Product 12 qty=5, Product 14 qty=10)"]
    B -->|"Deduct Stock"| C["transaction_product_lot<br/>(Lot A1: 100-5=95, Lot B2: 50-10=40)"]
    A -->|"Auto-Generate Draft"| D["transaction_account_receivable<br/>(Invoice: Total 250,000, Due +30d)"]
    A -->|"Auto-Post Balanced Entries"| E["transaction_general_ledger_line<br/>(Debit AR 250,000 / Credit Sales 250,000)"]
```

Below are the 5 canonical database tables involved in the `PATCH /transaction_sales_order/105` shipment event:

##### 1. `transaction_sales_order` (Header Document - Trigger Source)
| id (`int`) | so_number (`varchar`) | customer_id (`int`) | so_date (`varchar`) | total_net (`decimal`) | ⚡ status (`varchar`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 105 | SO/2026/09/0001 | 3 | 2026-09-05 | 250000.00 | **SHIPPED** *(Patched)* |

##### 2. `transaction_sales_order_item` (Relational Detail Items)
| id (`int`) | sales_order_id (`int`) | product_id (`int`) | lot_number (`varchar`) | qty (`int`) | unit_price (`decimal`) | subtotal (`decimal`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 10 | 105 | 12 | LOT-2026-A1 | **5** | 10000.00 | 50000.00 |
| 11 | 105 | 14 | LOT-2026-B2 | **10** | 20000.00 | 200000.00 |

##### 3. `transaction_product_lot` (Inventory Stock - Deducted)
| id (`int`) | product_id (`int`) | lot_number (`varchar`) | qty Before | ⚡ qty After Trigger | status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | 12 | LOT-2026-A1 | 100 | **95** *(Deducted 5)* | AVAILABLE |
| 2 | 14 | LOT-2026-B2 | 50 | **40** *(Deducted 10)* | AVAILABLE |

##### 4. `transaction_account_receivable` (AR Invoice - Auto-Generated Draft)
| id (`int`) | so_id (`int`) | customer_id (`int`) | invoice_date | due_date | amount (`decimal`) | status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 50 | 105 | 3 | 2026-09-05 | 2026-10-05 | **250000.00** | UNPAID |

##### 5. `transaction_general_ledger_line` (GL Journal Entries - Auto-Posted Balanced Voucher)
| id (`int`) | reference_id (`int`) | account_code (`varchar`) | description (`varchar`) | debit (`decimal`) | credit (`decimal`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | 105 | 1120 | AR - Invoice SO/2026/09/0001 | **250000.00** | 0.00 |
| 2 | 105 | 4100 | Sales Revenue - SO/2026/09/0001 | 0.00 | **250000.00** |

---

### 10.2 The Solution: Declarative Action Trigger Engine

Flexurio solves this natively with an enterprise **Declarative Action Trigger Engine**:

* **ACID Transaction Scope**: All trigger actions run within the primary update transaction (`tx`). If any action fails (e.g., negative stock, DB constraint), `tx.rollback()` is executed automatically.
* **State Transition Evaluation**: Triggers evaluate state transitions by comparing the pre-fetched `old_record` against `new_record`. A trigger with `"from": "CONFIRMED"` and `"to": "SHIPPED"` fires **only when `status` actually transitions**. Repeated updates or unrelated field modifications do not fire the trigger.
* **First-Class `PATCH /{route}/{id}` Support**: Clients can send partial JSON payloads (e.g. `{"status": "SHIPPED"}`) without resending the entire entity or detail arrays.
* **Automated Audit Trail**: Every executed trigger logs an audit entry to `LOC_AUDIT` via `write_audit` with `action: "TRIGGER"` for regulatory compliance.
* **Cross-Database Unified Syntax**: Works out of the box across MySQL, PostgreSQL, SQLite, and MSSQL.

---

### 10.3 Schema Configuration Reference (`action_triggers[]`)

Add an `"action_triggers"` (or `"triggers"`) array to `LOC_CONFIG/entity/<route>.json`:

| Field | Type | Description |
|-------|------|-------------|
| `name` | `string` | Human-readable identifier for the trigger (appears in logs and audit trails). |
| `event` | `string` | Lifecycle event to listen for: `"on_create"` (or `"create"` / `"insert"`), `"on_update"` (or `"update"`), `"on_delete"` (or `"delete"`), `"on_restore"`, `"on_status_change"`, `"any"`. Names are case-insensitive and the `on_` prefix is optional; unknown names fail the startup config lint. |
| `condition` | `object` | *(optional)* Filter specifying when the trigger activates. |
| `condition.field` | `string` | Column name to monitor for changes (e.g. `"status"`). |
| `condition.from` | `string` / `array` | Required previous value(s) (e.g. `"CONFIRMED"` or `["CONFIRMED", "APPROVED"]`). Supports `"*"` for any. |
| `condition.to` | `string` | Target value that activates the trigger (e.g. `"SHIPPED"`). Supports `"*"` for any. |
| `actions[]` | `array` | Sequential list of actions executed atomically within the database transaction. |

#### Supported Action Types (`actions[].type`)

| Action Type | Key Attributes | Purpose |
|-------------|----------------|---------|
| `iterate_detail` (or `loop_detail`) | `target_table`, `foreign_key`, `lines`, `actions[]` | Queries relational detail line items matching the parent header and executes nested actions for each line item. `foreign_key` defaults to the one of the matching `details[]`. `lines: "old"` uses the lines as they were before an update; `on_delete` always uses the lines the document had. |
| `lookup` | `target_table`, `filter`, `as`, `optional` | Queries master reference data (e.g. product catalog, currency rates) by key and injects the row attributes into the trigger evaluation context under the specified alias (e.g. `{product.cost_price}`). If `optional: false` (default) and the record is not found, the transaction aborts with an HTTP 400 error. |
| `accumulate` | `accumulate: { "<metric>": "<expression>" }` | Evaluates arithmetic expressions per detail line and accumulates a running total in the runtime context (accessible via `{acc.<metric>}`). |
| `update` | `target_table`, `filter`, `set`, `validate`, `atomic` | Updates records in `target_table`. Supports dynamic arithmetic (`set`), boundary validations (`validate.min`), and row-level locking (`atomic: true`). |
| `insert` | `target_table`, `values` (or `fields`) | Inserts a new single row into `target_table` with dynamic placeholder resolution, type coercion, and formula calculations. |
| `insert_batch` | `target_table`, `rows[]`, `validate` | Bulk-inserts multiple rows within the transaction (e.g. balanced GL journal vouchers). Supports `validate.assert_balanced` for double-entry ledger verification. |
| `create_via_route` | `route`, `body`, `as`, `then_set_parent`, `as_caller` | Creates a record through another route's `POST` rules in the same transaction. See [below](#create-a-document-in-another-route-create_via_route). |
| `update_via_route` | `route`, `id`, `body`, `as`, `then_set_parent`, `as_caller`, `optional` | Updates a record through another route's `PUT` rules in the same transaction. See [below](#change-a-document-in-another-route-update_via_route). |
| `delete` | `target_table`, `filter` | Deletes the matching rows, softly if the entity has `del.type_delete: "soft"`. Finding none is not an error. Skips `locked_when` and `del.allowed_when` of the target. |
| `delete_via_route` | `route`, `id`, `as_caller`, `optional` | Deletes one record under the rules of `DELETE /<route>/{id}`: locks, `allowed_when`, foreign keys, its own triggers. `optional: true` accepts an empty `id` or a missing record. |
| `email` | `to`, `cc`, `subject`, and `text`, `html` or `template` | Sends an e-mail after the commit. See [below](#send-an-e-mail-or-a-webhook-email-webhook). |
| `webhook` | `url`, `event`, `headers`, `secret_env`, `body` | Calls a URL after the commit. |
| `sql` | `statement`, `params[]` | Parameterized raw SQL escape hatch. Placeholders (`{:?}`, `?`, `$1`, `@p1`) are automatically rehydrated per database dialect. |

#### Create a Document in Another Route (`create_via_route`)
`insert` writes a raw row. When the target is a document with rules of its own, use `create_via_route`: the record goes through the same code as `POST /<route>`, inside the transaction of the request that fired the trigger. If any step fails, the triggering change is rolled back too.

```json
{
  "name": "minta_capa",
  "event": "on_status_change",
  "condition": { "field": "status", "from": "INVESTIGATION", "to": "CAPA_REQUESTED" },
  "actions": [
    {
      "type": "create_via_route",
      "route": "plant_capas",
      "body": {
        "site_id": "{parent.site_id}",
        "problem": "{parent.problem}",
        "sources": [{ "source_type": "DEVIATION_MANAGEMENT", "source_record_no": "{parent.id}" }]
      },
      "as": "capa",
      "then_set_parent": { "capa_no": "{capa.id}" }
    }
  ]
}
```

| Attribute | Description |
|-----------|-------------|
| `route` | Route name from `routes.json` (not the table name). |
| `body` | Request body template, including `details[]` arrays. A string that is exactly one reference (`"{parent.qty}"`) keeps its JSON type, and `null` stays `null`. |
| `as` | Name under which later actions of the same trigger read the created record: `{capa.id}`, `{capa.status}`. Defaults to the route name. The record is re-read after its own `on_create` triggers, so stamped columns are included. |
| `then_set_parent` | Columns written back to the record that fired the trigger. They are included in the response and in the `on_update` webhook, and later actions see them as `{parent.<column>}`. |
| `as_caller` | Default `false`: the step belongs to the configuration, so the caller does not need `POST` permission on the target. With `true`, the caller's `rules.json` access and `allowed_fields` for `POST /<route>` apply, and `post.enable_method` must be on; a refusal returns `403`. |

* **What runs**: required fields and column rules, the `function` id (same `flx_sequences` counter as `POST`, so no duplicates or gaps), `state_machine.initial`, foreign keys, unique indexes, `validate_data`, `pre_process` / `post_process`, `details[]`, `on_create` triggers, webhooks and `audit_trail`.
* **Audit**: the new record is logged as `TRIGGER_CREATE` and the write-back as `TRIGGER_UPDATE`, with the caller as actor.
* **Limits**: at most 5 nested creates, to stop trigger loops. In cron schedules it works through the entity's `on_update` triggers, not as a direct `schedules[].actions[]` type.

#### Change a Document in Another Route (`update_via_route`)
`update` writes columns directly: it skips the target's `state_machine` and `locked_when` (the config lint warns about it). `update_via_route` applies the same code as `PUT /<route>/{id}`, inside the transaction of the request that fired the trigger:

```json
{
  "type": "update_via_route",
  "route": "purchase_order",
  "id": "{parent.po_id}",
  "body": { "status": "RECEIVED" },
  "as": "po",
  "then_set_parent": { "po_status": "{po.status}" }
}
```

* `body`, `as` and `then_set_parent` work as in `create_via_route`. `as` holds the whole updated record.
* A refusal (illegal transition, locked record, failed guard, missing field) rolls back the triggering change too.
* `optional: true` skips the step when `id` is empty or the record does not exist; otherwise both are errors.
* Without `as_caller`, transitions run with the role `system`, as in cron schedules: add it to `roles` of a transition that is restricted. With `as_caller: true` the caller's `PUT` access, `allowed_fields` and roles apply.
* The change is audited as `TRIGGER_UPDATE`. Nested steps are limited to 5, as for creates.

#### Send an E-mail or a Webhook (`email`, `webhook`)

```json
{ "type": "email", "to": "{customer.email}", "cc": ["sales@example.com"],
  "subject": "Order {parent.order_no} has been shipped", "template": "order_shipped" },
{ "type": "webhook", "url": "https://wms.example.com/orders/{parent.id}", "event": "order_shipped", "secret_env": "WMS_SECRET",
  "body": { "order_no": "{parent.order_no}", "carrier": "{parent.carrier}" } }
```

* Both are queued in the transaction of the request: if it fails, nothing is sent; if the mail server is down, the request still succeeds and the message is retried ([§5b](#webhooks-and-e-mails-via-transactional-outbox)).
* `to` and `cc` take one text or a list; one text may hold several addresses separated by `,` or `;`. An e-mail without a recipient is skipped with a warning in the log.
* `template` is the file `email/<name>.html` in `LOC_CONFIG`, read when the message is made. In `html` and `template` the values are escaped, and braces of CSS stay as they are.
* In a `url`, tokens may only follow the host, and are percent-encoded. Without `body` the payload is the standard one, with `record` and `old_record`. `event` defaults to the name of the trigger.
* Inside `iterate_detail` one message is sent per line, with `{item.*}`.

#### Concurrency & Atomic Row-Locking (`atomic: true`)
High-volume ERP environments face race condition risks during inventory deductions and account balance updates (e.g. concurrent checkout requests attempting to fulfill orders against the same remaining stock).

To eliminate dirty reads and stock overdrafts:
* Flexurio defaults `atomic: true` on `update` actions.
* For **PostgreSQL** and **MySQL**, the engine automatically injects a `SELECT ... FOR UPDATE` row lock on the target records prior to modification.
* For **SQLite** and **MSSQL**, operations are serialized within the exclusive ACID database transaction.
* If another transaction has locked the row, the incoming request waits until the lock is released or throws a transaction timeout, guaranteeing complete serializability.

#### Boundary Validations & Accounting Balance Assertion (`validate`)
Use `validate` inside `update` and `insert_batch` actions to enforce business invariants:

##### 1. Lower-Bound Quantity Check (`validate.min`)
Prevents negative inventory balances:
```json
"validate": {
  "min": {
    "qty_available": 0
  },
  "error_message": "Insufficient inventory for product {item.product_id} lot {item.lot_number}"
}
```
If the resulting calculated value drops below the threshold, the transaction rolls back immediately with an HTTP `400 Bad Request`.

##### 2. Double-Entry Accounting Balancing (`validate.assert_balanced`)
In financial ledgers, unbalanced journal entries violate fundamental accounting principles:
```json
"validate": {
  "assert_balanced": {
    "debit_field": "debit",
    "credit_field": "credit",
    "tolerance": 0.001
  },
  "error_message": "General Ledger transaction unbalanced: total debits must equal total credits"
}
```
The engine sums all rows in `insert_batch` and verifies $|\sum \text{debits} - \sum \text{credits}| \le \text{tolerance}$. If unbalanced, the entire transaction is rejected.

#### Embedded Arithmetic Formula Evaluator (`{calc: ...}`)
`{calc:}` evaluates the [expression language](#14b-expression-language) inside `set`, `values`, `rows`, and `accumulate`:

* **Syntax**: `{calc: expression}` (e.g. `{calc: item.qty * lookup.product.cost_price}` or `{calc: parent.subtotal * 0.11}`).
* **Operators and functions**: see [§14b](#14b-expression-language). Results are exact decimals.
* **Direct Variable Support**: Variables inside formulas can be referenced with or without braces: `{calc: item.qty * product.cost_price}` or `{calc: {item.qty} * {product.cost_price}}`.

#### Conditional Action Execution (`condition` & `{if: ...}`)
Individual actions within an `action_triggers` pipeline can be conditionally executed:
```json
{
  "type": "insert",
  "target_table": "transaction_shipping_notice",
  "condition": {
    "field": "shipping_method",
    "from": "*",
    "to": "COURIER"
  },
  "values": { ... }
}
```
A condition may be an expression instead, or in addition; then both must hold. It sees the columns of the record, `old.<column>` and `user.<claim>`:
```json
"condition": { "expression": "status == 'APPROVED' and old.status != 'APPROVED' and total > 1000000" }
```
Inline ternary conditional strings are also supported:
```
"{if: parent.is_taxable == 1 ? {calc: parent.subtotal * 0.11} : 0}"
```

#### Template Interpolation Tokens
Strings inside `filter`, `set`, `values`, `rows`, and `error_message` support dynamic token replacement:

| Token Pattern | Description | Example |
|---------------|-------------|---------|
| `{parent.<column>}` | Value from the updated parent header document | `{parent.id}`, `{parent.customer_id}`, `{parent.total_amount}` |
| `{item.<column>}` | Value from the current child detail item (inside `iterate_detail`) | `{item.product_id}`, `{item.lot_number}`, `{item.qty}` |
| `{lookup.<alias>.<col>}` or `{<alias>.<col>}` | Master record field retrieved via a `lookup` action | `{lookup.product.cost_price}`, `{product.standard_cost}` |
| `{acc.<name>}` | Running total aggregated across detail lines via `accumulate` | `{acc.total_cogs}`, `{acc.total_weight}` |
| `{calc:<expression>}` | Arithmetic calculation evaluated via the math engine | `{calc: item.qty * product.cost_price}`, `{calc: round(parent.subtotal * 0.11, 2)}` |
| `{if: cond ? val1 : val2}` | Inline conditional ternary expression | `{if: parent.is_taxable == 1 ? 11 : 0}` |
| `{request.<field>}` | Value supplied in the incoming HTTP request payload | `{request.status}`, `{request.notes}` |
| `{user.id}`, `{user.name}`, `{user.custom}`, `{user.roles}` | Identity of the authenticated caller (JWT `id`, `nm`, `cs`, role names). A value that is exactly one `{user.*}` token keeps its type: `{user.custom}` stays text, so a NIP keeps its leading zeros. See [§14](#14-formula-placeholders). | `"approved_by": "{user.custom}"` |
| `{user.has_role:<role>}` | `1` / `0`. Also usable inside `{if: ...}`. To compare identity with a column, write the tokens in braces: `{if: {user.custom} == {parent.pic_nip} ? 'PIC' : 'OTHER'}`. In a `condition.expression`, use `user.custom` and `has_role('…')`. | `{if: user.has_role:plant_qa_manager == 1 ? 'QA_APPROVED' : 'NEEDS_QA'}` |
| `{now:FORMAT}` | Current timestamp formatted with date tokens | `{now:YYYY-MM-DD}` $\to$ `2026-09-05` |
| `{seq:KEY:PATTERN}` or `{seq:KEY}` | Atomic running sequence number generator (e.g. `{seq:INV:INV/{YYYY}/{MM}/{0000ID}}`). Downstream steps can reuse `{seq:KEY}` to share the exact same number across documents. | `{seq:AR_INVOICE:INV/{YYYY}/{MM}/{0000ID}}` $\to$ `INV/2026/09/0001` |
| `{token|default}` | Fallback syntax if the variable is null or absent | `{request.notes|No notes provided}` |

> **Mistakes stop the transaction.** A `{calc:}` that cannot be calculated, `{parent.x}` / `{item.x}` naming a column that does not exist, a `set` that takes an empty value into a calculation, and a `validate.assert_balanced` amount that is not a number are errors: nothing is saved. Where an empty value is meant, write a fallback: `{item.qty|0}`.

> **Note on Action `update`**: The `set` dictionary in `update` actions supports arithmetic modifications (`"qty": "qty - {item.qty}"`), as well as non-numeric column assignments including status transitions (`"status": "FULFILLED"`), dates (`"closed_at": "{now:YYYY-MM-DD}"`), booleans (`"is_closed": true`), and null.
>
> **State Machine & `locked_when` Harmony**: When a document is locked (e.g., `status IN ('APPROVED', 'POSTED')`), users with authorized roles listed in `state_machine.transitions[].roles` can still submit status transitions (e.g., `APPROVED` $\to$ `SHIPPED`). The engine strictly permits only the status change while prohibiting modifications to any locked business columns.

---

### 10.4 Complete Production Configuration Example

Here is the complete configuration for `LOC_CONFIG/entity/transaction_sales_order.json` featuring master data lookup, line item COGS accumulation, lot inventory deduction with row-level locks, AR invoice creation, and balanced GL journal posting:

```json
{
  "table": "transaction_sales_order",
  "primary_key": {
    "columns": ["id"],
    "auto_increment": true
  },
  "columns": [
    { "name": "id", "type_data": "int", "auto_increment": true, "nullable": false },
    { "name": "so_number", "type_data": "varchar(50)", "nullable": false },
    { "name": "customer_id", "type_data": "int", "nullable": false },
    { "name": "order_date", "type_data": "date", "nullable": false },
    { "name": "subtotal", "type_data": "decimal(15,2)", "default_value": "0" },
    { "name": "total_amount", "type_data": "decimal(15,2)", "default_value": "0" },
    { "name": "status", "type_data": "varchar(20)", "default_value": "'DRAFT'" },
    { "name": "notes", "type_data": "text", "nullable": true }
  ],
  "locked_when": {
    "status": ["SHIPPED", "PAID", "POSTED", "CANCELLED"],
    "except_columns": ["notes"]
  },
  "state_machine": {
    "field": "status",
    "initial": "DRAFT",
    "transitions": [
      { "from": "DRAFT", "to": "CONFIRMED", "roles": ["sales", "sales_manager", "admin"] },
      { "from": "CONFIRMED", "to": "SHIPPED", "roles": ["warehouse", "logistics", "admin"] },
      { "from": "SHIPPED", "to": "PAID", "roles": ["finance", "admin"] },
      { "from": ["DRAFT", "CONFIRMED"], "to": "CANCELLED", "roles": ["sales_manager", "admin"] }
    ]
  },
  "details": [
    {
      "field": "items",
      "target_table": "transaction_sales_order_item",
      "foreign_key_column": "sales_order_id",
      "parent_key_column": "id",
      "columns": ["product_id", "lot_number", "qty", "unit_price"],
      "update_strategy": "replace"
    }
  ],
  "action_triggers": [
    {
      "name": "sales_order_fulfillment",
      "event": "on_update",
      "condition": {
        "field": "status",
        "from": ["CONFIRMED", "APPROVED"],
        "to": "SHIPPED"
      },
      "actions": [
        {
          "type": "iterate_detail",
          "target_table": "transaction_sales_order_item",
          "actions": [
            {
              "type": "lookup",
              "target_table": "master_product",
              "filter": {
                "id": "{item.product_id}"
              },
              "as": "product"
            },
            {
              "type": "accumulate",
              "accumulate": {
                "total_cogs": "{calc: item.qty * product.cost_price}"
              }
            },
            {
              "type": "update",
              "target_table": "transaction_product_lot",
              "atomic": true,
              "filter": {
                "product_id": "{item.product_id}",
                "lot_number": "{item.lot_number}"
              },
              "set": {
                "qty_available": "qty_available - {item.qty}"
              },
              "validate": {
                "min": {
                  "qty_available": 0
                },
                "error_message": "Insufficient inventory for product {item.product_id} lot {item.lot_number}"
              }
            }
          ]
        },
        {
          "type": "insert",
          "target_table": "transaction_account_receivable",
          "values": {
            "so_id": "{parent.id}",
            "customer_id": "{parent.customer_id}",
            "invoice_date": "{now:YYYY-MM-DD}",
            "due_date": "{now+30d:YYYY-MM-DD}",
            "amount": "{parent.total_amount}",
            "status": "UNPAID"
          }
        },
        {
          "type": "insert_batch",
          "target_table": "transaction_general_ledger_line",
          "validate": {
            "assert_balanced": {
              "debit_field": "debit",
              "credit_field": "credit",
              "tolerance": 0.001
            },
            "error_message": "GL Transaction unbalanced: debits and credits must match"
          },
          "rows": [
            {
              "reference_id": "{parent.id}",
              "account_code": "1120",
              "description": "AR - Invoice {parent.so_number}",
              "debit": "{parent.total_amount}",
              "credit": 0
            },
            {
              "reference_id": "{parent.id}",
              "account_code": "4100",
              "description": "Sales Revenue - {parent.so_number}",
              "debit": 0,
              "credit": "{parent.subtotal}"
            },
            {
              "reference_id": "{parent.id}",
              "account_code": "2150",
              "description": "VAT Output Tax (11%)",
              "debit": 0,
              "credit": "{calc: parent.total_amount - parent.subtotal}"
            },
            {
              "reference_id": "{parent.id}",
              "account_code": "5100",
              "description": "Cost of Goods Sold - {parent.so_number}",
              "debit": "{acc.total_cogs}",
              "credit": 0
            },
            {
              "reference_id": "{parent.id}",
              "account_code": "1300",
              "description": "Inventory Finished Goods Asset",
              "debit": 0,
              "credit": "{acc.total_cogs}"
            }
          ]
        }
      ]
    }
  ],
  "get": { "enable_method": true, "columns": ["id", "so_number", "customer_id", "subtotal", "total_amount", "status", "notes"] },
  "post": { "enable_method": true, "columns": ["so_number*", "customer_id*", "order_date*", "subtotal*", "total_amount*", "status", "notes"] },
  "put": { "enable_method": true, "columns": ["so_number", "customer_id", "order_date", "subtotal", "total_amount", "status", "notes"] }
}
```

---

### 10.5 Request & Response Lifecycle

#### 1. Firing the Shipment Trigger (`PATCH`)
The client sends a clean partial update request:

```http
PATCH /transaction_sales_order/105 HTTP/1.1
Host: api.flexurio.com
Authorization: Bearer <token>
Content-Type: application/json

{
  "status": "SHIPPED"
}
```

**Success Response (`200 OK`)**:
```json
{
  "success": true,
  "message": "Data updated successfully",
  "total_data": 1,
  "data": {
    "id": 105,
    "status": "SHIPPED"
  }
}
```

#### 2. Automatic Rollback on Stock Validation Failure
If any lot does not have enough stock to satisfy line item quantities, the engine halts immediately and executes a rollback:

**Validation Failure Response (`400 Bad Request`)**:
```json
{
  "success": false,
  "message": "Trigger 'sales_order_fulfillment' action failed: Insufficient inventory for product 12 lot LOT-2026-A1",
  "total_data": 0,
  "data": null
}
```
*Result*: The Sales Order status remains `CONFIRMED`, no inventory is deducted, no AR invoice is created, and no GL lines are posted. Database integrity is 100% preserved.

#### 3. Automatic Rollback on Unbalanced Accounting Voucher
If journal debits do not equal credits within the specified tolerance, the trigger transaction immediately rolls back:

```json
{
  "success": false,
  "message": "Trigger 'sales_order_fulfillment' action failed: GL Transaction unbalanced: debits and credits must match (total_debit=250000.00, total_credit=225000.00)",
  "total_data": 0,
  "data": null
}
```

---

### 10.6 Two-Step Delivery (Delivery Order) & Partial Fulfillment Pattern

In enterprise supply chain operations, shipping is frequently handled via a dedicated **Delivery Order (Surat Jalan)** entity rather than modifying the Sales Order directly. A single Sales Order can be fulfilled across multiple partial shipments.

Flexurio supports this natively by placing `action_triggers` on `transaction_delivery_order`:

```json
{
  "table": "transaction_delivery_order",
  "action_triggers": [
    {
      "name": "delivery_order_dispatch",
      "event": "on_update",
      "condition": {
        "field": "status",
        "from": "DRAFT",
        "to": "DISPATCHED"
      },
      "actions": [
        {
          "type": "iterate_detail",
          "target_table": "transaction_delivery_order_item",
          "actions": [
            {
              "type": "update",
              "target_table": "transaction_product_lot",
              "atomic": true,
              "filter": {
                "product_id": "{item.product_id}",
                "lot_number": "{item.lot_number}"
              },
              "set": {
                "qty_available": "qty_available - {item.qty_shipped}"
              },
              "validate": {
                "min": { "qty_available": 0 },
                "error_message": "Insufficient stock for product {item.product_id} lot {item.lot_number}"
              }
            },
            {
              "type": "update",
              "target_table": "transaction_sales_order_item",
              "filter": {
                "sales_order_id": "{parent.sales_order_id}",
                "product_id": "{item.product_id}"
              },
              "set": {
                "qty_delivered": "qty_delivered + {item.qty_shipped}"
              }
            }
          ]
        }
      ]
    }
  ]
}
```

---

## 11. Document Immutability & State Machine Governance (`locked_when` & `state_machine`)

Enterprise ERP and accounting software require strict governance guarantees over document lifecycles to comply with audit regulations (such as SOX, GAAP, and IFRS) and prevent unauthorized status manipulations.

Flexurio provides two native, declarative engine features directly inside each entity schema:
1. **Document Immutability Lock (`locked_when`)**
2. **State Machine Transition Matrix (`state_machine`)**

---

### 11.1 Document Immutability Lock (`locked_when`)

Once a transactional document (e.g. Sales Order, Purchase Order, Bank Disbursement) reaches a finalized status such as `SHIPPED`, `INVOICED`, `PAID`, or `POSTED`, modifying line items, quantities, or financial totals corrupts inventory and ledger integrity.

#### Schema Definition
Add `"locked_when"` to `LOC_CONFIG/entity/<route>.json`:

```json
{
  "table": "transaction_sales_order",
  "locked_when": {
    "status": ["SHIPPED", "PAID", "POSTED", "CANCELLED"],
    "except_columns": ["notes", "internal_memo"]
  }
}
```

| Key | Type | Description |
|-----|------|-------------|
| `<column_name>` | `string` / `array` | The field and corresponding value(s) that trigger the immutability lock (e.g. `"status": ["SHIPPED", "PAID"]`). |
| `except_columns` | `array` | *(optional)* List of non-financial columns that remain editable even when locked (e.g. `"notes"`, `"internal_memo"`). System timestamp columns starting with `updated_` are also permitted. |

#### Behavior & Enforcement
* **Updates (`PUT` / `PATCH`)**:
  - Before applying any update, the engine reads the current record from the database.
  - If the record matches the `locked_when` conditions and the incoming payload contains fields outside `except_columns`, the transaction is rolled back immediately:
    ```json
    {
      "success": false,
      "message": "Cannot modify locked record: field 'status' is currently 'SHIPPED'",
      "total_data": 0,
      "data": null
    }
    ```
* **Deletions (`DELETE`)**:
  - Deleting a locked record is strictly forbidden. The delete request is rejected with HTTP `400 Bad Request`:
    ```json
    {
      "success": false,
      "message": "Cannot delete locked record: field 'status' is currently 'SHIPPED'",
      "total_data": 0,
      "data": null
    }
    ```

#### Tiered Locks (`locked_when` as an array)

Use an array when the editable columns depend on the state:

```json
"locked_when": [
  { "status": ["SUBMITTED", "PLANNED", "APPROVED"], "except_columns": ["pic_nip", "evaluation", "due_date"] },
  { "status": ["CLOSED", "CANCELLED"], "except_columns": ["reopen_reason"] }
]
```

- **Update**: rules are read in order and the **first** one that matches the current record decides which columns stay editable. Later rules are ignored.
- **Delete**: a record matched by **any** rule cannot be deleted.
- A `PUT`/`PATCH` is rejected when it *contains* a locked column, even with an unchanged value. Send only the columns that change.
- The lock covers `details[]` too, also when a line is written through its own route. To keep the lines of one rule editable, list the detail `field` in its `except_columns`; to exempt a detail from every rule, set `lock_with_parent: false` on it.

#### Restricting Deletes (`del.allowed_when`)

```json
"del": { "enable_method": true, "type_delete": "soft", "allowed_when": { "status": ["DRAFT"] } }
```

`DELETE` is accepted only when the current record matches **every** listed column (one value or an array of accepted values). It is checked in addition to `locked_when`. Otherwise the request fails with HTTP `400`:

```json
{
  "success": false,
  "message": "Cannot delete record: field 'status' is currently 'SUBMITTED', delete is only allowed for: DRAFT",
  "total_data": 0,
  "data": null
}
```

Deletes caused by a foreign-key cascade or an `action_triggers` step are not checked.

---

### 11.2 Declarative State Machine Transition Matrix (`state_machine`)

Business documents must transition through predictable lifecycles (e.g. `DRAFT` $\to$ `CONFIRMED` $\to$ `SHIPPED` $\to$ `PAID`). Unregulated updates could allow an operator to skip mandatory approval steps or resurrect a cancelled order.

#### Schema Definition
Add `"state_machine"` to `LOC_CONFIG/entity/<route>.json`:

```json
{
  "table": "transaction_sales_order",
  "state_machine": {
    "field": "status",
    "initial": "DRAFT",
    "transitions": [
      { "from": "DRAFT", "to": "CONFIRMED", "roles": ["sales", "sales_manager", "admin"] },
      { "from": "CONFIRMED", "to": "SHIPPED", "roles": ["warehouse", "logistics", "admin"] },
      { "from": "SHIPPED", "to": "PAID", "roles": ["finance", "admin"] },
      { "from": ["DRAFT", "CONFIRMED"], "to": "CANCELLED", "roles": ["sales_manager", "admin"] }
    ]
  }
}
```

| Field | Type | Description |
|-------|------|-------------|
| `field` | `string` | The status column governed by the state machine (e.g. `"status"`, `"approval_stage"`). |
| `initial` | `string` | *(optional, opt-in)* The state every new record must start in. When set, `POST` (incl. write queue and MCP) and file import fill it when the status is omitted and reject any other value with HTTP `400`. When omitted, the status is not checked on create. |
| `actor_claim` | `string` | *(optional)* Default JWT claim (`"id"` or `"cs"`) used by `transitions[].actor_column` and `transitions[].not_same_as` when a transition omits its own `actor_claim`. Defaults to `"id"`. |
| `transitions[]` | `array` | List of allowed state transitions. |
| `transitions[].from` | `string` / `array` | The current state(s) from which transition is valid. Supports `"*"` for any. |
| `transitions[].to` | `string` | The target state. |
| `transitions[].roles` | `array` | *(optional)* User roles authorized to perform this transition. If omitted or `["*"]`, any authenticated user may transition. |
| `transitions[].actor_column` | `string` | *(optional)* Per-record actor guard: transition is allowed only when the current row's value in this column equals the caller's identity (`id` or `cs`, chosen via `actor_claim`). Rejected with HTTP `403 Forbidden` if empty or mismatched. |
| `transitions[].actor_claim` | `string` | *(optional)* Overrides `state_machine.actor_claim` for this transition (`"id"` or `"cs"`). |
| `transitions[].not_same_as` | `array` | *(optional)* Separation-of-duties (SoD) guard: transition is rejected with HTTP `403 Forbidden` if the caller's identity matches the current row's value in any listed column (e.g. `["prepared_by", "pic_nip"]`). |
| `transitions[].require_signature` | `object` | *(optional)* GxP / 21 CFR Part 11 electronic signature requirement: `{ "meaning_column", "by_column", "at_column", "allowed_meanings" }`. Requires a valid `X-Signature-Token` header from `POST /auth/verify-password` belonging to the same user; missing/invalid token returns `403 Forbidden` (`Signature required`). Auto-populates the configured columns with server-authoritative values, writes a `SIGN` row to `flx_audit_trail`, and consumes the token (single-use). |
| `transitions[].guard` | `array` | *(optional)* Business rules for this transition: `[{ "sql", "message" }]`. Each `sql` is one read-only `SELECT` that must return a truthy value; otherwise the request fails with HTTP `400` and the `message`. See [Business-rule guards](#business-rule-guards-guard). |
| `transitions[].require_columns` | `array` | *(optional)* Columns that must be non-empty once the request is applied to the record; otherwise HTTP `400`. See [Required columns and reason](#required-columns-and-reason-per-transition). |
| `transitions[].require_reason` | `object` / `true` | *(optional)* This transition needs a change reason; otherwise HTTP `400`. `{ "column": "reject_reason" }` also accepts the reason from that body field and stores it there; `true` accepts the `X-Change-Reason` header only. |

#### Electronic Signature Flow (CPOB / 21 CFR Part 11)

1. The authenticated user re-enters their password and selects a signature meaning via `POST /auth/verify-password` (Bearer token required, isolated per-user rate limit `RATE_LIMIT_VERIFY_PASSWORD_PER_MIN`, default `10`/min/user; failed attempts return `401` without leaking the reason):
   ```json
   POST /auth/verify-password
   Authorization: Bearer <access_token>
   { "password": "...", "meaning": "APPROVED" }
   ```
   Response:
   ```json
   {
     "success": true,
     "message": "Password verified",
     "total_data": 1,
     "data": { "signature_token": "<jwt 2m>", "expires_in": 120 }
   }
   ```
   The `signature_token` (`typ = "signature"`) cannot be used as a Bearer access token on normal endpoints.
2. The client submits the `PATCH /{route}/{id}` (or `PUT /{route}/{id}`) transition with header `X-Signature-Token: <signature_token>`. The engine verifies that the token is valid, unexpired, unused, and belongs to the same authenticated user; populates `by_column` (`id` or `cs`/NIP per `actor_claim`), `at_column` (server timestamp), and `meaning_column` (from the token, ignoring any spoofed body values); records a `SIGN` row in `flx_audit_trail` inside the same transaction; and revokes the token's `jti` upon commit.

Schema example (CAPA approval by QA Manager):

```json
"state_machine": {
  "field": "status",
  "actor_claim": "cs",
  "transitions": [
    {
      "from": "EVALUATION_APPROVAL",
      "to": "IMPLEMENTATION",
      "roles": ["plant_qa_manager"],
      "not_same_as": ["prepared_by"],
      "require_signature": {
        "meaning_column": "approved_meaning",
        "by_column": "approved_by",
        "at_column": "approved_at",
        "allowed_meanings": ["APPROVED"]
      }
    }
  ]
}
```

Request:

```http
PATCH /plant_capas/CAPA-0001
Authorization: Bearer <access_token>
X-Signature-Token: <signature_token>
X-Change-Reason: Root cause and action plan verified
Content-Type: application/json

{ "status": "IMPLEMENTATION" }
```

Responses:

| Situation | HTTP | Message |
|---|---|---|
| Header `X-Signature-Token` missing | `403` | `Signature required` |
| Token expired / malformed / already used | `403` | `Signature required (<reason>)` |
| Token belongs to another user | `403` | `Signature required (token does not match authenticated user)` |
| Meaning not in `allowed_meanings` | `403` | `Signature meaning '<m>' is not permitted for transition from '<a>' to '<b>'` |
| Wrong password at `POST /auth/verify-password` | `401` | `Password verification failed` (same for unknown/disabled user) |
| Too many attempts at `POST /auth/verify-password` | `429` | `Too many password verification attempts` |
| Success | `200` | columns filled, `SIGN` audit row written, token consumed |

Signature semantics:

- **`by_column`** receives the signer's NIP (`cs`) when the transition's effective `actor_claim` is `"cs"`, otherwise the user `id`. **`at_column`** receives the server time (UTC; on PostgreSQL temporal columns `CURRENT_TIMESTAMP` is used). **`meaning_column`** receives the meaning stored in the token. All three are optional; omit the ones your table does not have.
- **`allowed_meanings`** *(optional)*: case-insensitive whitelist. When empty, any non-empty meaning (max 128 characters) is accepted.
- **Single-use & short-lived**: the token lives `JWT_SIGNATURE_TTL_SECS` (default `120` s) and is used up by the first successful signed transition, on every replica. If the transaction fails (validation error, conflict, …) the token is **not** consumed and can be retried until it expires.
- **Scope**: the token is bound to the user and the meaning. Send `"entity"` (route), `"record_id"` and `"to"` (target state) to `verify-password` as well and it signs only that transition of that record. With `"bind_record": true` in `require_signature`, tokens without this scope are refused. Request a new token for every signature (one click = one `verify-password` call).
- **Audit row**: the `SIGN` row is always written, even when `audit_trail.enabled` is false for the entity: `column_name` = state field, `old_value`/`new_value` = old/new status, `actor_id` / `actor_custom` = signer, `reason` = `"<meaning>"` or `"<meaning> | <X-Change-Reason>"`.
- **Write queue**: `X-Signature-Token` is forwarded with the queued job and verified by the consumer, so the job must run before the token expires. Do not use `?isqueue=true` for signed transitions.

#### Per-Record Actor & Separation-of-Duties Example (CPOB / GxP)

```json
{
  "table": "plant_capas",
  "state_machine": {
    "field": "status",
    "initial": "ROOT_CAUSE_ANALYSIS",
    "actor_claim": "cs",
    "transitions": [
      {
        "from": "ROOT_CAUSE_ANALYSIS",
        "to": "ACTION_PLANNING",
        "actor_column": "pic_nip"
      },
      {
        "from": "EVALUATION_APPROVAL",
        "to": "IMPLEMENTATION",
        "roles": ["plant_qa_manager"],
        "not_same_as": ["prepared_by", "pic_nip"]
      }
    ]
  }
}
```

Both `actor_column` and `not_same_as` are evaluated inside the same `SELECT ... FOR UPDATE` transaction against the persisted row (`old_record`), so a caller cannot spoof `pic_nip` or `prepared_by` in the same `PUT`/`PATCH` payload to bypass the guard. When rejected, the transaction rolls back and returns HTTP `403 Forbidden`.

#### Required Columns and Reason per Transition

`put.columns` with `*` applies to every update, and `audit_trail.require_reason_when` looks only at the target value. Use these keys when the rule depends on both `from` and `to`:

```json
"transitions": [
  { "from": "DRAFT", "to": "ROOT_CAUSE_ANALYSIS", "require_columns": ["pic_nip", "due_date"] },
  { "from": "EVALUATION_APPROVAL", "to": "ROOT_CAUSE_ANALYSIS", "require_reason": { "column": "reject_reason" } }
]
```

| Rule | HTTP `400` message |
|---|---|
| `require_columns` | `Missing required field for transition DRAFT -> ROOT_CAUSE_ANALYSIS: pic_nip, due_date` |
| `require_reason` | `Change reason required for transition EVALUATION_APPROVAL -> ROOT_CAUSE_ANALYSIS: send the 'X-Change-Reason' header or field 'reject_reason'` |

- **`require_columns`** checks the stored record merged with the request, so a value saved earlier counts. `null`, blank text and the text `"null"` are empty; `0` and `false` are not. All missing columns are listed. Columns filled by `require_signature` or `require_reason` count as present.
- **`require_reason`** needs the reason in the *same* request. A value left in `column` by an earlier transition does not count.
- If both the header and the body field are sent, the header is used and overwrites the field.
- The reason is also the `reason` of the request's `flx_audit_trail` rows, and it satisfies `require_reason_when`.
- On a locked record, a reason sent in the body must be listed in `except_columns`. A reason sent in the header does not.
- **Scheduler**: `require_columns` applies. The reason is `schedule:<name>`, unless the action's `set` fills the column.
- **Write queue**: a missing reason is rejected before the request is queued. `require_columns` is checked by the consumer.

#### Business-Rule Guards (`guard`)

Use `guard` when a transition depends on child rows, other tables or record values. Unlike `put.validate_data`, which runs on every update, a guard runs only for its own transition and has its own message.

```json
"transitions": [
  {
    "from": "ACTION_PLANNING", "to": "EVALUATION_APPROVAL",
    "guard": [
      {
        "sql": "SELECT COUNT(*) > 0 FROM plant_capa_actions WHERE capa_id = {record.id} AND action_type = 'CORRECTIVE' AND deleted_at IS NULL",
        "message": "Minimal satu Tindakan Perbaikan wajib diisi"
      },
      {
        "sql": "SELECT CASE WHEN {record.category} = 'CRITICAL' AND COALESCE({record.risk_assessment_no}, '') = '' THEN 0 ELSE 1 END",
        "message": "Kategori Kritis wajib memiliki nomor kajian risiko"
      }
    ]
  }
]
```

When both rules fail:

```json
{
  "success": false,
  "message": "Minimal satu Tindakan Perbaikan wajib diisi; Kategori Kritis wajib memiliki nomor kajian risiko",
  "total_data": 0,
  "data": null
}
```

- **When it runs**: inside the update transaction, after the record and its `details[]` are written and before `action_triggers`. Children sent in the same `PATCH` as the status are therefore checked. A failure rolls everything back.
- **Result**: the first column of the first row decides. `true`, a non-zero number, `'1'`, `'true'` and `'yes'` pass. `false`, `0`, `NULL`, no row and any other text fail. Select one column only.
- **Messages**: all guards are evaluated. The messages of those that fail are returned verbatim, in config order, joined with `"; "`.
- **Placeholders** are bound as parameters, so do not put quotes around them:
  - `{record.<col>}`: the row after the patch (old row merged with the request), bound with the type of the column.
  - `{request.*}` and `{user.*}`: as in [§13](#13-hooks--validation).
  - `{table[{record.<col>}].col}`: lookup by `id`, for example `{plant_capas[{record.capa_id}].status}` to test the parent of a child record.
- **SQL dialect**: the SQL is sent to your database as written. MSSQL has no boolean result, so write `SELECT CASE WHEN COUNT(*) > 0 THEN 1 ELSE 0 END …` there.
- **SQL errors** (for example a missing table) return `500` and roll back; the transition never passes by accident. `GET /validate/<route>` finds them beforehand: it lets the database compile every guard without running it, which reports syntax errors and missing tables or columns.
- **Startup lint** rejects an empty `sql` or `message`, anything other than a single `SELECT`, unknown placeholders or `{record.*}` columns, placeholders inside quotes, and a literal `?`.
- **Scheduler**: scheduled updates evaluate the same guards. `{request.*}` is the row returned by the schedule's `select`, and `{user.*}` is empty. A failing row is rolled back and audited as `SCHEDULE_FAILED` with the message.
- **Write queue**: with `?isqueue=true` guards run in the consumer, so the client does not receive the message. Send guarded transitions without the queue.

#### Behavior & Enforcement
0. **Initial State on Create (`initial`)**:
   - Without `initial` a record can be created in any state, which skips every transition guard below. Set `initial` for regulated workflows.
   - With `initial` set:

     | Status in `POST` body / import row | Result |
     |---|---|
     | omitted, `null`, `""` or `"null"` | filled with `initial` (works even when the column is marked `status*`) |
     | equal to `initial` (trimmed, case-sensitive) | accepted |
     | anything else | HTTP `400`, nothing written |

     ```json
     {
       "success": false,
       "message": "Invalid initial state on 'status': new records must start in 'ROOT_CAUSE_ANALYSIS' (got 'IMPLEMENTATION')",
       "total_data": 0,
       "data": null
     }
     ```
   - The check runs before the write queue, so a rejected `?isqueue=true` request is never enqueued. On import, a multipart field with the status column overrides every row and is checked once; otherwise each row is checked and the error names the row (`Row 3: Invalid initial state ...`). One bad row rejects the whole file.
   - The status column must be in `post.columns`, otherwise the filled value is not written (startup lint warns).
   - **Migrating in-flight records** (e.g. CAPAs already in `IMPLEMENTATION` at go-live): load them with `LOC_SEED` seed files or directly in the database. Seeding does not go through `POST` and is not subject to `initial`.
   - Rows inserted by `action_triggers` / `schedules` are not checked.
1. **Illegal State Transitions**:
   - If a client attempts an illegal state jump (e.g. jumping from `DRAFT` directly to `PAID`), the engine rejects the request with HTTP `400 Bad Request`:
     ```json
     {
       "success": false,
       "message": "Illegal state transition on 'status': cannot transition from 'DRAFT' to 'PAID'",
       "total_data": 0,
       "data": null
     }
     ```
2. **Role-Based Transition Guards**:
   - The user's role is extracted from their authenticated JWT claims (`role` or `rl`).
   - If a warehouse operator (`role: "warehouse"`) attempts to confirm a draft order (which requires role `"sales"` or `"sales_manager"`), the engine rejects the request with HTTP `403 Forbidden`:
     ```json
     {
       "success": false,
       "message": "Forbidden: state transition on 'status': role 'warehouse' is not permitted to transition from 'DRAFT' to 'CONFIRMED'",
       "total_data": 0,
       "data": null
     }
     ```
3. **Per-Record Actor Guard (`actor_column`)**:
   - The caller's identity (`id` claim by default, or `cs` with `actor_claim: "cs"`) must equal the value stored in `actor_column` on the current row. Otherwise HTTP `403 Forbidden`:
     ```json
     {
       "success": false,
       "message": "Forbidden: state transition on 'status' from 'ROOT_CAUSE_ANALYSIS' to 'ACTION_PLANNING' is restricted to the actor in column 'pic_nip'",
       "total_data": 0,
       "data": null
     }
     ```
   - **Fail-closed**: an empty/`NULL` column value or a missing caller claim is also rejected with `403`. A transition with an `actor_column` can therefore never be executed by an unauthenticated (public) route.
4. **Separation of Duties (`not_same_as`)**:
   - The transition is rejected with HTTP `403 Forbidden` (`"... violates separation of duties: caller cannot be the same as 'prepared_by'"`) when the caller's identity equals the value of **any** listed column.
   - A listed column that is empty/`NULL` on the row does not block the transition (there is nobody to conflict with). A missing caller claim is rejected (`403`).

#### Guard Evaluation Order & Semantics

Inside one `PUT`/`PATCH` transaction, after the row is read with `SELECT ... FOR UPDATE`:

1. transition exists for `from → to` (else `400`, *Illegal state transition*)
2. `roles` (else `403`)
3. `actor_column` (else `403`)
4. `not_same_as` (else `403`)
5. `require_signature`: `X-Signature-Token` present, valid, unused, same user, meaning in `allowed_meanings` (else `403 Signature required…`)
6. `locked_when` (an authorized status change is allowed even on a locked row; else `400`)
7. `require_columns`, then `require_reason` (else `400`)
8. signature columns (`by_column` / `at_column` / `meaning_column`) and `require_reason.column` are filled by the server **after** `locked_when`, overwriting any value sent in the body
9. the record and its `details[]` are written, then `guard` is evaluated (else `400` with the guard messages)

Any failure rolls back the whole transaction, so no other field from the same payload is written.

| Rule | Behaviour |
|------|-----------|
| Source of comparison | Always the **persisted** row (`old_record`), never the request body. Changing `pic_nip` and `status` in the same request is checked against the old `pic_nip`. |
| Value comparison | Both sides are trimmed. Numeric columns are compared as their string form (`owner_id = 42` matches claim `id = "42"`). `actor_column` is **case-sensitive**; `not_same_as` is **case-insensitive** (stricter in both directions). |
| One identity per transition | `actor_claim` selects a single claim for both checks of a transition. Columns in `not_same_as` must store the same kind of identity (all NIPs for `cs`, or all user ids such as `created_by_id` for `id`). |
| Scheduler (`schedules`) | Cron jobs run as role `system` without `id`/`cs`, so they cannot pass a transition that has `actor_column` or `not_same_as`. Give time-based transitions their own entry with `roles: ["system"]`. |
| Startup lint | `actor_column` / `not_same_as` / `require_signature.{meaning,by,at}_column` must reference declared columns and `actor_claim` must be `id` or `cs`; otherwise schema validation reports an error. |
| Scheduler & `require_signature` | Cron jobs have no `X-Signature-Token`, so they can never execute a signed transition. |
| Status written by `action_triggers` | Not checked: a trigger that sets the status of a record (`update`, `then_set_parent`) does not go through `state_machine`, so no `guard` runs. |

### 11.3 Approvals (`approval`)

A transition with `approval` is not taken by one person's `PUT`. The people named in its steps must agree first; the last answer moves the record.

```json
"transitions": [
  { "from": "DRAFT", "to": "SUBMITTED", "roles": ["buyer"] },
  { "from": "SUBMITTED", "to": "APPROVED", "not_same_as": ["created_by_id"],
    "approval": {
      "reject_to": "DRAFT",
      "ignore_columns": ["notes"],
      "steps": [
        { "name": "head of department", "user_column": "head_id", "due_hours": 24 },
        { "name": "finance", "roles": ["finance"], "when": "total > 10000000", "min": 2 },
        { "name": "director", "roles": ["director"], "when": "total > 100000000" }
      ]
    } },
  { "from": "SUBMITTED", "to": "DRAFT", "roles": ["buyer"], "require_reason": true }
]
```

| Key | Meaning |
|-----|---------|
| `steps[].roles` / `user_column` | Who may answer: anyone with one of the roles, or the person whose id (`cs` with `"actor_claim": "cs"`) stands in this column. With both, either. |
| `steps[].when` | [Expression](#14b-expression-language) over the columns of the record; the step is needed only where it holds. An empty column makes `total > 5` false, so make such columns required or use `coalesce`. |
| `steps[].min` | Number of different people who must approve this step (default 1). |
| `steps[].order` | Steps run one after another. Give several the same number to run them side by side. |
| `steps[].due_hours` | Fills `due_at` of the task; select overdue tasks from `flx_approvals` in a schedule to send reminders. |
| `reject_to` | State after a rejection. It needs a transition of its own, without `approval`, from the same state. |
| `ignore_columns` | Columns and details that may change without starting again. |
| `allow_same_person` | One person may answer several steps. By default everybody answers once. |

**Endpoints**

| Method & path | Purpose |
|---------------|---------|
| `GET /tasks?entity=&limit=&after=` | Open tasks the caller can answer, with their record. `X-Next-Cursor` holds the `after` of the next page. |
| `POST /tasks/{id}` | `{ "decision": "approve" }` or `{ "decision": "reject", "note": "…" }`. A rejection needs a note. |
| `GET /<route>/{id}/approvals` | All rounds of a record with their answers. |
| `POST /<route>/{id}/approvals` | Open the tasks of a record that reached its state without the API (SQL, raw triggers, a new configuration). |
| `GET /<route>/{id}/transitions` | Ways out of the current state: `allowed`, the `reason` if not, and what each one asks for (`missing_columns`, `require_reason`, `require_signature`, `approval`, `blocked_by`). |
| `GET` / `POST /tasks/delegations`, `DELETE /tasks/delegations/{id}` | Let somebody else answer for you: `{ "delegate_id": 42, "until": "2027-01-31" }`, optionally `from`. |

* Tasks open when the record enters the state, and belong to the content it had then. Any later change to the record or its lines starts the approval again. If the change is only noticed when somebody answers, the answer is refused with `409` and the code `document_changed`.
* When no step applies, the transition is an ordinary one and its `roles` decide.
* `roles` and `actor_column` of the transition are not asked from the approvers; `not_same_as`, `require_columns`, `require_signature` and `guard` hold as usual. With `require_signature` every approver signs. For a delegate, `not_same_as` holds for both people.
* An approver needs `GET` access to the record, including its `row_scope`. `PUT` is not needed.
* A delegation passes on the roles the person had when it was created, and ends at `until`.
* The scheduler and `update_via_route` cannot take a transition that needs an approval.
* A webhook with the event `on_approval` fires for every task that opens; `record.approval` describes it.
* The tables are `flx_approvals`, `flx_approval_decisions` and `flx_approval_delegates`. If one of your entities is called `tasks`, use `/approvals` instead of `/tasks`.

---

### 11.4 Closed periods (`period_lock`)

Once January is reported, nothing may be booked into it any more. The periods are an ordinary entity; `period_lock` on journals, invoices or stock movements refers to it:

```json
"period_lock": {
  "date": "posting_date",
  "table": "fiscal_periods", "from": "start_date", "to": "end_date",
  "closed_when": { "status": "CLOSED" },
  "match": { "company_id": "company_id" },
  "except_columns": ["paid_amount", "attachments"]
}
```

| Field | Meaning |
|---|---|
| `date` | Column of this entity that decides the period. Use a `date`; of a timestamp only the first ten characters count. A record without a date belongs to no period. |
| `table`, `from`, `to` | Table of the periods, and its columns with the first and the last day. |
| `closed_when` | Column values of a closed period, as in `locked_when`. |
| `match` | *(optional)* Column of the period table → column of this entity, where each company closes on its own. |
| `except_columns` | *(optional)* Columns and `details[]` fields that may still change, such as what has been paid. |
| `allow_missing` | *(optional)* `true` accepts a date for which there is no period. By default it is refused. |

* A refused write answers `400` with `The period of posting_date 2026-01-31 is closed`.
* It holds for `POST`, `PUT`, `PATCH`, `DELETE`, restore, import, lines (also through their own route), triggers and schedules. A document can be moved neither into nor out of a closed period.
* Closing is a `PATCH` of the period. It waits for bookings that are under way, and those that come later see it. Put a `state_machine` on the period entity to decide who may close and reopen.
* Not covered: statements of your own (`type: "sql"`, `SQL:` hooks, `TRACE` and procedures) and rows removed by a cascading foreign key.

## 11b. Scheduled jobs & time-based workflows (`schedules`)

Many regulated workflows change state **because time passes**, not because a user clicked something:

| Workflow (GMP / CPOB, ERP) | Time rule | Engine effect |
|---|---|---|
| CAPA past its due date | `plan_due_date < today` while `IMPLEMENTATION` | status → `OVERDUE`, notify QA |
| Instrument calibration | due in ≤ 30 days (H-30) | reminder webhook, once |
| Controlled document | periodic review date reached | status → `DUE_REVIEW` |
| Approved supplier | GMP / halal certificate expired | status → `SUSPENDED`, notify purchasing |
| Retained sample | retention period ended | create a disposal task |
| Sales order | unpaid for 7 days | status → `CANCELLED`, release stock (via `action_triggers`) |

The usual workaround is an external cron that calls the API. It has real problems: it is not part of the engine's audit trail, it fires once per replica (so 3 pods send 3 notifications), it needs a service account that bypasses or fakes `state_machine` roles, and it lives outside FLEXURIO's configuration.

`schedules[]` moves these jobs into the engine. A schedule is a cron expression plus a read-only `SELECT` that finds the affected rows, plus a list of actions to run for each row. Each row runs in its own transaction and follows the same rules as a normal `PUT`.

### 11b.1 Quick example — CAPA overdue

`LOC_CONFIG/entity/plant_capas.json` (excerpt):

```json
{
  "table": "plant_capas",
  "state_machine": {
    "field": "status",
    "transitions": [
      { "from": "IMPLEMENTATION", "to": "OVERDUE", "roles": ["system"] },
      { "from": "OVERDUE", "to": "IMPLEMENTATION", "roles": ["qa_manager"] }
    ]
  },
  "webhooks": [
    { "event": "capa_overdue", "url": "https://qms.example.com/hooks/capa-overdue" }
  ],
  "schedules": [
    {
      "name": "capa_overdue",
      "cron": "0 1 * * *",
      "timezone": "Asia/Jakarta",
      "select": "SQL:SELECT id FROM plant_capas WHERE status = 'IMPLEMENTATION' AND plan_due_date < CURRENT_DATE AND deleted_at IS NULL",
      "actions": [
        { "type": "update", "table": "plant_capas", "where": { "id": "{row.id}" }, "set": { "status": "OVERDUE" } },
        { "type": "webhook", "event": "capa_overdue" }
      ]
    }
  ]
}
```

Every day at 01:00 WIB, exactly one replica picks up the slot. It selects the overdue CAPAs and, for each one, in one transaction:
1. locks the row,
2. checks `IMPLEMENTATION → OVERDUE` against `state_machine` with role `system`,
3. writes the status,
4. runs the entity's `on_update` triggers and webhooks,
5. queues the `capa_overdue` webhook in the outbox, and
6. commits.

Each changed row and the run itself are written to the audit trail as `SCHEDULE`. To try it without waiting for 01:00, call `POST /admin/schedules/capa_overdue/run`.

### 11b.2 Where schedules are declared

| Location | Notes |
|---|---|
| `entity/<route>.json` → `"schedules": [...]` | Recommended. The schedule **belongs to** that entity (`owner_route`): a `webhook` action with no `table` targets this entity, and audit rows default to this route. |
| `routes.json` → `"schedules": [...]` | Cross-entity jobs. |
| `schedules.json` (optional) | Either a JSON array or `{ "schedules": [...] }`. Lets you keep jobs separate from entities. |

All three sources are merged. A schedule `name` must be unique across all of them, because the lint rejects duplicates. Schedules hot-reload with `POST /admin/reload` or `SIGHUP`: added, changed, and removed schedules take effect on the next tick, without a restart.

### 11b.3 Schedule reference

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | string | — | Unique id, `[A-Za-z0-9_.-]`. Used in the admin endpoint, lock rows, audit, and logs. |
| `cron` | string | — | 5-field cron expression or macro. See [§11b.4](#11b4-cron-syntax). |
| `timezone` | string | `UTC` | Timezone the cron fields are evaluated in. See [§11b.5](#11b5-timezone). |
| `enabled` | bool | `true` | `false` keeps the definition but stops cron firing. A manual run still works. |
| `select` | string | `""` | Read-only `SELECT` (optional `SQL:` prefix) that returns the rows to process. Empty means the actions run **once** with an empty row (pure periodic job). |
| `actions[]` | array | `[]` | Actions run in order for **each** selected row, inside one transaction per row. |
| `catch_up_secs` | int | `SCHEDULER_CATCH_UP_SECS` (3600) | A slot missed because of a restart, deploy, or long previous run is still executed if it is at most this many seconds old. `0` means only in the exact minute. Max 7 days. |
| `max_rows` | int | `SCHEDULER_MAX_ROWS` (10000) | Upper bound on rows per run. Extra rows are left for the next run, and the report shows `truncated: true`. |
| `lock_ttl_secs` | int | `SCHEDULER_LOCK_TTL_SECS` (120) | Run lease lifetime. It is renewed while the run lasts. If a replica dies mid-run, another one can take over after this time. |

### 11b.4 Cron syntax

`minute hour day-of-month month day-of-week`

| Field | Range | Names |
|---|---|---|
| minute | 0–59 | |
| hour | 0–23 | |
| day of month | 1–31 | |
| month | 1–12 | `JAN`–`DEC` |
| day of week | 0–7 (0 and 7 = Sunday) | `SUN`–`SAT` |

Each field accepts `*`, values (`5`), lists (`1,15`), ranges (`9-17`), and steps (`*/15`, `0-30/10`, `5/20`). Macros: `@hourly`, `@daily` / `@midnight`, `@weekly`, `@monthly`, `@yearly` / `@annually`.

Day matching follows Vixie cron. If **both** day-of-month and day-of-week are restricted, a day matches when **either** one matches (`0 8 1 * MON` = the 1st of the month *and* every Monday). If either field starts with `*` (including `*/2`), both must match.

| Expression | Meaning |
|---|---|
| `0 1 * * *` | every day at 01:00 |
| `*/15 7-18 * * MON-FRI` | every 15 min during working hours, Mon–Fri |
| `0 6 1 * *` | 06:00 on the 1st of every month |
| `30 23 28-31 * *` | 23:30 on the last days of the month (check the date in `select`) |
| `0 9 * * 1` | Mondays 09:00 |

### 11b.5 Timezone

- IANA names from the tz database, for example `Asia/Jakarta`, `Asia/Makassar`, `Asia/Jayapura`, `Asia/Singapore`, `Europe/Berlin`, `America/New_York`. **Daylight-saving time is handled.** A `30 1 * * *` job in `Europe/Berlin` runs at 01:30 local time before and after the clock change.
- Indonesian aliases: `WIB`, `WITA`, `WIT`.
- `UTC` / `GMT`, `Local` (the server's local zone), or fixed offsets: `+07:00`, `+0700`, `UTC+7`, `GMT-05:00`.

> The timezone only decides **when** the job fires. Date functions inside `select` (`CURRENT_DATE`, `NOW()`) use the **database session timezone**. If the database runs in UTC and the job fires at 01:00 WIB (18:00 UTC the previous day), `CURRENT_DATE` is still yesterday. Either set the database timezone to match, or compare against explicit offsets (PostgreSQL: `(now() AT TIME ZONE 'Asia/Jakarta')::date`).

### 11b.6 `select`

- A single read-only statement starting with `SELECT` or `WITH`. `;` and the keywords `INSERT`, `UPDATE`, `DELETE`, `DROP`, `ALTER`, `TRUNCATE`, `CREATE`, `REPLACE`, `MERGE`, `GRANT`, `REVOKE`, `EXEC` are rejected by the startup/reload lint. Text inside quoted literals is ignored for this check.
- Every returned column is available to actions as `{row.<column>}`. Return the primary key (usually `id`) and whatever the actions need.
- Make the query **state-based**, for example `status = 'IMPLEMENTATION' AND due < CURRENT_DATE`, rather than time-window-based such as "changed in the last 24 h". A missed or repeated run then cannot skip or double-process anything, because the next run simply finds whatever is still pending.
- Exclude soft-deleted rows (`deleted_at IS NULL`) and back the filter with an index for large tables. `update` actions additionally skip soft-deleted rows by themselves.
- The engine wraps the query as `SELECT * FROM (<select>) LIMIT max_rows + 1` (PostgreSQL, MySQL, SQLite). On MSSQL the result is capped in memory instead, so use `TOP` yourself for very large result sets.

### 11b.7 Actions

| `type` | Keys | What it does |
|---|---|---|
| `update` | `table`, `where`, `set` | Updates the record(s) matching `where`, following the same rules as `PUT` (see below). `table` may be the **route name or the physical table name**, because both resolve to the entity. |
| `delete` | `table`, `where` | Deletes the matching records under the rules of `DELETE /<route>/{id}`. A table that is no entity is deleted from directly, for example old rows of `flx_outbox`. When nothing matches, the row is skipped like an `update` without a change. |
| `create_via_route` | `route`, `body` | Creates a record, with its `details[]`, under the rules of `POST /<route>`: numbering, validation, triggers. Use it for recurring documents. |
| `email` | `to`, `cc`, `subject`, and `text`, `html` or `template` | Sends an e-mail after the row committed. Works as in [§10.3](#send-an-e-mail-or-a-webhook-email-webhook), with `{row.*}` tokens. |
| `webhook` | `event`, optional `table`, `url`, `headers`, `secret_env`, `body` | Queues a webhook in `flx_outbox` inside the row's transaction, so it is delivered only if the row committed. Without `url`, it is delivered to the entity's `webhooks[]` entries whose `event` equals this `event` (or `*`). The target entity is `table` if set, otherwise the entity of the preceding `update`, otherwise the owning entity. With `url`, it is delivered directly to that URL. `event` defaults to the schedule name. |
| `insert` | `table`, `fields` (alias `values`) | Inserts one row. On an entity table, `created_at` and `created_by_id` are filled in automatically. |
| `sql` | `statement`, `params[]`, optional `table` | Parameterized escape hatch (`?` placeholders, rehydrated per dialect). No entity rules are applied. Set `table` to invalidate that route's cache. |

**What an `update` does for each matching record (one transaction per selected row):**

1. Reads the target rows with a row lock (`SELECT … FOR UPDATE` on PostgreSQL and MySQL, `UPDLOCK` on MSSQL), excluding soft-deleted rows.
2. Skips any record where every `set` value already equals the stored value (idempotency).
3. Runs the **same guard as `PUT`/`PATCH`**:
   - `state_machine`: the transition must be declared, and its `roles` must contain `system` or `*`, or be empty. Its `guard` conditions run after step 4.
   - `locked_when`: a locked document may only change the status field through an authorized transition, or columns listed in `except_columns`.
4. Writes `set` plus `updated_at = NOW()`, `updated_by_id` (`NULL` for cron runs, the admin's user id for manual runs), and `version = version + 1` when the entity has a `version` column, so clients using optimistic locking see the change.
5. Fires the entity's `action_triggers` for `on_update` / `on_status_change` (audited as `TRIGGER`), and queues `on_update` webhooks with the stored `record` and the previous `old_record`.

If any step fails, that row's transaction is rolled back. The row is counted as failed and audited as `SCHEDULE_FAILED`, and the run continues with the next row.

**Idempotency rule:** when an `update` action changes nothing, because the record is already `OVERDUE` or no record matched, the row is **skipped**: the remaining actions for that row (webhook, insert, …) do not run. Two overlapping runs, or a manual run right after a cron run, therefore never send the same notification twice. If you need a notification without a status change (for example a calibration reminder), add a marker column and `update` it first, as in the H-30 example below.

### 11b.8 Template tokens

Allowed in `where`, `set`, `fields`, and `params`:

| Token | Value |
|---|---|
| `{row.<col>}` | Column from the `select` row. A value that is exactly `"{row.id}"` keeps its JSON type (number stays a number). Nested objects: `{row.meta.owner}`. |
| `{schedule.name}` | The schedule name. |
| `{now:YYYY-MM-DD}`, `{now:YYYY-MM-DD HH:mm:ss}`, `{now:YYYY/MM/DD}`, `{now:YYYY/MM}`, `{now()}` | Current time in the **schedule timezone**. |
| `{now+30:YYYY-MM-DD}`, `{now-7:YYYY-MM-DD}` | Today ± N days. |

Tokens are bound as parameters and never concatenated into SQL. Column and table names must be plain identifiers.

### 11b.9 Running on several replicas

Every replica runs the worker. It ticks every `SCHEDULER_TICK_SECS` (default 15 s), finds the latest due slot of each enabled schedule within `catch_up_secs`, and fires it on its own task, so a slow schedule never delays another. Coordination happens in the database (`flx_sequences`), with **two rows per schedule**; the table does not grow over time:

| Row (`scope`) | `seq_value` | Purpose |
|---|---|---|
| `sched:lease:<name>` | lease expiry (unix seconds) | Only one run of a schedule at a time, cron or manual, on any replica. Taken with `UPDATE … WHERE seq_value < now()`. |
| `sched:slot:<name>` | last finished slot `YYYYMMDDHHMM` (UTC) | Written after the run, so that a run cut short is repeated. |

Consequences:
- **No double runs.** Three pods produce one run per slot.
- **Missed slots are caught up once.** If the server was down at 01:00 and starts at 01:40, the 01:00 slot runs at 01:40 (within the default 1 h window). It does not run again after a second restart.
- **A run that was cut short is repeated** inside its catch-up window. Every row leaves a marker in the transaction of its changes, so the rows that were done are skipped and none is done twice. A `select` that fails is tried again with growing pauses.
- **Overlapping runs wait.** If a run is still holding the lease when the next slot is due, the new slot waits and retries every tick while it is inside its catch-up window.
- Disable the worker on a replica with `SCHEDULER_ENABLED=false`. For example, run jobs only on dedicated worker pods. Manual runs keep working there.

### 11b.10 Audit trail

Schedule activity is written to the audit log (`LOC_AUDIT`, JSON lines) with extra keys:

```json
{"at":"2026-11-20T18:00:03Z","actor_id":"system","action":"SCHEDULE","route":"plant_capas","id":"42","schedule":"capa_overdue","trigger":"cron","slot":202611191800}
{"at":"2026-11-20T18:00:03Z","actor_id":"system","action":"TRIGGER","route":"plant_capas:log_overdue","id":"42","schedule":"capa_overdue","trigger":"cron"}
{"at":"2026-11-20T18:00:03Z","actor_id":"system","action":"SCHEDULE_FAILED","route":"plant_capas","id":"57","schedule":"capa_overdue","trigger":"cron","slot":202611191800,"error":"Unauthorized state transition on 'status': role 'system' is not permitted to transition from 'DRAFT' to 'OVERDUE'"}
{"at":"2026-11-20T18:00:03Z","actor_id":"system","action":"SCHEDULE_FAILED","route":"schedule:capa_overdue","schedule":"capa_overdue","trigger":"cron","slot":202611191800,"matched":2,"succeeded":1,"skipped":0,"failed":1,"updated":1,"webhooks":2,"truncated":false}
```

| `action` | Written when |
|---|---|
| `SCHEDULE` (route = entity) | a row was changed by the run |
| `SCHEDULE_FAILED` (route = entity) | a row was rolled back, with `error` |
| `SCHEDULE` / `SCHEDULE_FAILED` (route = `schedule:<name>`) | once per run, with a summary. A run whose `select` fails is also recorded. |
| `TRIGGER` | an `action_trigger` fired by a schedule update |

`actor_id` is `system` for cron runs and the admin's user id for manual runs.

### 11b.11 Admin endpoints

All require an admin JWT (see [§5b](#5b-operations-offline-init-hot-reload-queues-webhooks-tokens)).

**`GET /admin/schedules`** lists the configured schedules, their next run and their `last_run`:

```json
{ "success": true, "total_data": 1, "data": [
  { "name": "capa_overdue", "cron": "0 1 * * *", "timezone": "Asia/Jakarta", "enabled": true,
    "owner_route": "plant_capas", "actions_count": 2, "catch_up_secs": null, "max_rows": null,
    "lock_ttl_secs": null, "next_run_at": "2026-11-21T01:00:00+07:00" } ] }
```

**`GET /admin/schedules/<name>/runs?limit=`** gives the history, newest first, from the table `flx_schedule_runs`: `status` (`running`, `ok`, `failed`, or `interrupted` when the process died), `started_by`, times, host, row counts and `error`. `/metrics` counts them in `flx_schedule_runs{schedule=…,status=…}`: alert when `failed` grows.

**`POST /admin/schedules/<name>/run`** runs a schedule now. It is meant for UAT and validation evidence, or for a one-off run after fixing data. It takes the same lease as cron, so it never overlaps a cron run. Disabled schedules can still be run manually.

```json
{ "success": true, "message": "Schedule 'capa_overdue' executed", "total_data": 3,
  "data": { "schedule": "capa_overdue", "trigger": "manual", "slot": null,
            "matched_rows": 3, "succeeded_rows": 2, "skipped_rows": 1, "failed_rows": 0,
            "updated_rows": 2, "webhooks_enqueued": 4, "triggers_executed": 2,
            "truncated": false, "errors": [], "elapsed_ms": 18 } }
```

| Status | Meaning |
|---|---|
| `200` | Run finished. `success: false` when at least one row failed (see `data.errors`). |
| `403` | Not an admin. |
| `404` | Unknown schedule name. |
| `409` | The schedule is already running (cron or another manual run). |
| `422` | Run could not start (invalid `select`, `select` failed). |

### 11b.12 Environment variables

| Variable | Default | Description |
|---|---|---|
| `SCHEDULER_ENABLED` | `true` | Start the cron worker on this instance. |
| `SCHEDULER_TICK_SECS` | `15` | Evaluation interval (1–30 s). |
| `SCHEDULER_CATCH_UP_SECS` | `3600` | Default `catch_up_secs`. |
| `SCHEDULER_LOCK_TTL_SECS` | `120` | Default `lock_ttl_secs` (min 60). |
| `SCHEDULER_RUNS_KEEP_DAYS` | `90` | How long the history of runs is kept. |
| `SCHEDULER_MAX_ROWS` | `10000` | Default `max_rows`. |

### 11b.13 Validation (config lint)

At startup and on every reload (`CONFIG_LINT=strict` rejects errors; `warn` only logs them):

- **Errors:**
  - empty, invalid, or duplicate `name`
  - invalid `cron` or `timezone`
  - a `select` that is not a single read-only `SELECT`
  - unknown action `type`
  - an `update` without `where` or `set`
  - an `insert` without `fields`
  - a `sql` action without `statement`
  - a `webhook` without `event`/`url`, or with no target entity
- **Warnings:**
  - a schedule without actions
  - an `update` on a table that is not a configured entity (so `state_machine`, `locked_when`, triggers, and webhooks are **not** applied)
  - `catch_up_secs` or `lock_ttl_secs` out of range

### 11b.14 Use-case recipes

The examples use PostgreSQL date syntax. On MySQL use `CURDATE()` and `DATE_ADD(CURDATE(), INTERVAL 30 DAY)`; on SQLite use `date('now')` and `date('now','+30 day')`; on MSSQL use `CAST(GETDATE() AS date)` and `DATEADD(day, 30, CAST(GETDATE() AS date))`.

**1. Calibration due in 30 days (H-30 reminder, sent once).** A marker column makes the reminder idempotent: the `update` changes the marker only once, so the webhook runs only once.

```json
{
  "name": "calibration_due_h30",
  "cron": "0 7 * * *",
  "timezone": "Asia/Jakarta",
  "select": "SQL:SELECT id, code, next_calibration_date FROM qc_instruments WHERE next_calibration_date <= CURRENT_DATE + 30 AND (reminder_for IS NULL OR reminder_for <> next_calibration_date) AND deleted_at IS NULL",
  "actions": [
    { "type": "update", "table": "qc_instruments", "where": { "id": "{row.id}" }, "set": { "reminder_for": "{row.next_calibration_date}" } },
    { "type": "webhook", "event": "calibration_due" }
  ]
}
```

When the instrument is recalibrated and `next_calibration_date` moves forward, the reminder fires again for the new date.

**2. Controlled document periodic review.** This requires the transition `{ "from": "EFFECTIVE", "to": "DUE_REVIEW", "roles": ["system"] }` in the document's `state_machine`.

```json
{
  "name": "document_due_review",
  "cron": "0 2 * * *",
  "timezone": "Asia/Jakarta",
  "select": "SQL:SELECT id FROM qa_documents WHERE status = 'EFFECTIVE' AND next_review_date <= CURRENT_DATE AND deleted_at IS NULL",
  "actions": [
    { "type": "update", "table": "qa_documents", "where": { "id": "{row.id}" }, "set": { "status": "DUE_REVIEW" } },
    { "type": "webhook", "event": "document_due_review" }
  ]
}
```

**3. Supplier certificate expired.** This suspends the supplier; `locked_when` and other entity rules still apply.

```json
{
  "name": "supplier_cert_expired",
  "cron": "15 0 * * *",
  "timezone": "Asia/Jakarta",
  "select": "SQL:SELECT s.id FROM purchasing_suppliers s WHERE s.status = 'APPROVED' AND s.gmp_cert_expiry < CURRENT_DATE AND s.deleted_at IS NULL",
  "actions": [
    { "type": "update", "table": "purchasing_suppliers", "where": { "id": "{row.id}" }, "set": { "status": "SUSPENDED", "suspend_reason": "GMP certificate expired (detected {now:YYYY-MM-DD})" } },
    { "type": "webhook", "event": "supplier_suspended", "url": "https://purchasing.example.com/hooks/supplier", "headers": { "X-Hook-Secret": "..." } }
  ]
}
```

**4. Retained sample due for disposal.** This creates a task and marks the sample in one transaction.

```json
{
  "name": "retained_sample_disposal",
  "cron": "0 6 * * MON",
  "timezone": "Asia/Jakarta",
  "select": "SQL:SELECT id, batch_no, location FROM qc_retained_samples WHERE status = 'STORED' AND retain_until < CURRENT_DATE AND deleted_at IS NULL",
  "actions": [
    { "type": "update", "table": "qc_retained_samples", "where": { "id": "{row.id}" }, "set": { "status": "DISPOSAL_DUE" } },
    { "type": "insert", "table": "qc_disposal_tasks", "fields": { "sample_id": "{row.id}", "batch_no": "{row.batch_no}", "location": "{row.location}", "due_date": "{now+7:YYYY-MM-DD}", "status": "OPEN" } }
  ]
}
```

**5. Auto-cancel unpaid sales orders.** Stock is released by the order's own `action_triggers` (`on_status_change` → `CANCELLED`). Those triggers run because the schedule's `update` goes through the same trigger engine as `PUT`.

```json
{
  "name": "so_auto_cancel",
  "cron": "*/30 * * * *",
  "timezone": "Asia/Jakarta",
  "select": "SQL:SELECT id FROM transaction_sales_order WHERE status = 'CONFIRMED' AND payment_status = 'UNPAID' AND confirmed_at < NOW() - INTERVAL '7 days'",
  "max_rows": 500,
  "actions": [
    { "type": "update", "table": "transaction_sales_order", "where": { "id": "{row.id}" }, "set": { "status": "CANCELLED" } }
  ]
}
```

**6. Periodic job without rows.** With an empty `select`, the actions run once per slot, for example to refresh a summary table.

```json
{
  "name": "refresh_stock_snapshot",
  "cron": "@hourly",
  "actions": [
    { "type": "sql", "table": "inventory_stock_snapshot", "statement": "INSERT INTO inventory_stock_snapshot (taken_at, product_id, qty) SELECT CURRENT_TIMESTAMP, product_id, SUM(qty) FROM transaction_product_lot GROUP BY product_id" }
  ]
}
```

### 11b.15 Limits & good practice

- `insert` and `sql` actions write directly. They do **not** fire the target entity's `on_create` triggers or webhooks, and do not apply its `state_machine`. Use `update` on an entity when the rules must apply.
- `select` and `sql` statements are trusted configuration written by administrators. They are never built from user input. Restrict write access to `LOC_CONFIG` accordingly.
- Use `max_rows` to split large backlogs across runs.
- For validation (IQ/OQ), use `POST /admin/schedules/<name>/run` on a test dataset and keep the JSON report together with the audit lines it produced.

---

## 11c. Structured Audit Trail (`audit_trail` & `GET /audit_trail`)

For regulated workflows (CPOB / GMP Annex 11 / 21 CFR Part 11), Flexurio maintains an append-only core table `flx_audit_trail` created automatically at startup on all SQL backends (`SQLite`, `MySQL`, `PostgreSQL`, `MSSQL`):

```
flx_audit_trail (
  id, entity, table_name, record_id, action, column_name,
  old_value, new_value, actor_id, actor_custom, reason, request_id, at
)
```

### 11c.1 Enabling per entity

Add `"audit_trail"` to `LOC_CONFIG/entity/<route>.json`:

```json
"audit_trail": {
  "enabled": true,
  "columns": ["status", "problem", "evaluation"],
  "require_reason_when": {
    "status": ["CLOSED", "IMPLEMENTATION"]
  },
  "readers": ["qa_reviewer", "auditor"]
}
```

- **`enabled`**: Turns on atomic, transactional audit logging into `flx_audit_trail` (committed in the same DB transaction as the write; rolled back if the write fails).
- **`columns`**: Columns tracked for diffing. When omitted/empty, all changed business columns (excluding `updated_at`, `updated_by_id`, `version`) are tracked.
- **`require_reason_when`**: Map of `column -> target value(s)` (array, single value, `"*"`, or `true`). When a `PUT` or `PATCH` changes that column to a matching value and the `X-Change-Reason` HTTP header is missing or blank, the request fails with **`400 Bad Request`** and rolls back.
- **`readers`**: Additional JWT roles (beyond `ADMIN_ROLES`) permitted to read this entity's rows via `GET /audit_trail`.

### 11c.2 Querying (`GET /audit_trail`)

`GET /audit_trail` is a read-only core endpoint supporting standard Flexurio filters, sorting, pagination, `?count=true`, and keyset cursors (`?after=`):

```bash
curl -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8080/audit_trail?entity.eq=capa&record_id.eq=42&sort=-id&limit=50"
```

- **Authorization**:
  - Roles in `ADMIN_ROLES` may read audit rows across all entities.
  - Roles listed in an entity's `audit_trail.readers` may read only the entities they are authorized for (requesting another entity returns `403 Forbidden`).
  - All other authenticated callers receive `403 Forbidden`; unauthenticated callers receive `401 Unauthorized`.
- **Immutability**: `POST`, `PUT`, `PATCH`, `DELETE`, and `TRACE` on `/audit_trail`, `/audit_trail/{id}`, or any route targeting `flx_audit_trail` always return **`405 Method Not Allowed`**. Audit rows can never be modified or deleted via the API.
- **Filtering tips**: `record_id` and `actor_id` are stored as text; numeric literals (`record_id.eq=42`) are bound as strings automatically. `at` is ISO-8601 UTC with milliseconds, so ranges like `at.gte=2026-01-01T00:00:00.000Z&at.lte=2026-03-31T23:59:59.999Z` work on every backend (useful for periodic MOD-29 reviews).
- A reader scoped to some entities who filters `entity.eq=<other>` gets `403`; without an `entity` filter, results are restricted to their permitted entities.

### 11c.3 What gets recorded

| Operation | `action` | Rows written | `old_value` / `new_value` |
|---|---|---|---|
| `POST /<route>` | `POST` | one per tracked, non-null column | `NULL` / new value |
| `PUT /<route>/{id}` | `PUT` | one per tracked column that actually changed | old / new |
| `PATCH /<route>/{id}` | `PATCH` | one per tracked column that actually changed | old / new |
| `DELETE /<route>/{id}` (hard or soft) | `DELETE` | one per tracked, non-null column (or a single `column_name = "*"` row if none) | old value / `NULL` |
| `PUT`/`PATCH` transition with `require_signature` | `SIGN` | one row (always, even when `audit_trail.enabled` is false) on the state field | old / new status; `reason = "<meaning>"` or `"<meaning> \| <X-Change-Reason>"` |
| `schedules` update action | `SCHEDULE` | one per changed tracked column | old / new; `reason = "schedule:<name>"` |
| `details[]` child rows written via the parent `POST`/`PUT`/`PATCH` | `DETAIL_CREATE` / `DETAIL_UPDATE` / `DETAIL_DELETE` | per child row and tracked column, on the **child** entity | as above |
| `action_triggers` `update` / `insert` / `insert_batch` / `create_via_route` on another entity | `TRIGGER_UPDATE` / `TRIGGER_CREATE` | per affected row and tracked column, on the **target** entity | as above; `reason = "<request reason> [trigger:<name>]"` or `"trigger:<name>"` |
| FK `on_delete: cascade` / `set null` when the parent is deleted | `CASCADE_DELETE` / `CASCADE_UPDATE` | per affected child row and tracked column | as above |
| Lines deleted with their document | `CASCADE_DELETE` | per line and tracked column | as above |
| `POST /<route>/{id}/restore` | `RESTORE` | per tracked, non-null column of the record and of the lines that came back | `NULL` / value |
| `POST /import/{route}` (CSV/XLSX) | `IMPORT` | per imported row and tracked, non-null column | `NULL` / new value |

Indirect writes (the last four rows) are recorded only when the **affected** entity itself has `audit_trail.enabled`. They are found by mapping the physical table name to a registered entity, and use the same `actor_id`, `actor_custom` and `request_id` as the request that caused them. To see everything one user action did, filter on `request_id.eq=<id>`. Soft-deleted child rows are recorded as `*_DELETE`. When `details[]` uses `replace`, it physically deletes and re-inserts child rows, so it shows up as `DETAIL_DELETE` plus `DETAIL_CREATE` with new ids. Use `upsert` if you want updates recorded as `DETAIL_UPDATE`.

- **Diff semantics**: strings compare case-sensitively (`open` → `OPEN` is audited); numbers compare numerically (`42` == `"42"`, `1` == `1.0`); booleans match `0/1`; `null` == absent. A `PUT` that changes no tracked column writes no rows. When `columns` is empty, only real schema columns are tracked: embedded `details[]` arrays and internal keys never produce rows.
- **Actor & correlation**: `actor_id` = JWT `id` (`"0"` when auth is off), `actor_custom` = JWT `cs` claim, `request_id` = the `x-request-id` header, `reason` = `X-Change-Reason`. The reason is stored on every row of the request, including `POST`/`DELETE`/`IMPORT` when supplied.
- **`require_reason_when` on child entities**: it is also enforced for `DETAIL_UPDATE` changes made through the parent `PUT`/`PATCH`, and the whole request returns `400` and rolls back. It is not enforced for system-driven trigger, cascade or schedule writes.
- **Atomicity**: audit rows are inserted in the same transaction as the business write; if either fails, both roll back.
- **Write queue (`?isqueue=true` with `WRITE_QUEUE_ENABLED`)**: `X-Change-Reason`, the original `x-request-id` and `X-Signature-Token` are stored on the queued job and replayed by the consumer (a signature token that expires while queued makes the job fail with `403`). A `PUT`/`PATCH` that violates `require_reason_when` is rejected with `400` **before** it is queued. The consumer re-checks it against the row's state at execution time.
- **Import performance**: when an audited entity's primary key is generated by the database, `POST /import` inserts row by row so each audit row gets the real `record_id`. Entities whose PK comes from the file, or that have no `audit_trail`, keep the bulk insert path.
- **Validation**: the schema lint (run at startup and on `POST /admin/reload`) reports an error when `audit_trail.columns` or `require_reason_when` names a column the entity does not have.
- The legacy file log (`LOC_AUDIT`, `write_audit`) is still written; `flx_audit_trail` is the reviewable, queryable record.

Values of columns named `password`, `secret`, `token` or `api_key`, also as the last part of a name such as `door_token`, are recorded as `***`.

### 11c.4 For all entities, seals and retention

| Variable | Default | Description |
|---|---|---|
| `AUDIT_TRAIL_DEFAULT` | `false` | `true`: every entity without an `audit_trail` of its own is audited in all its columns. Turn it off for one with `"audit_trail": { "enabled": false }`. `init` sets it in new installations. |
| `AUDIT_SEAL_KEY` | `ENCRYPT_KEY` | Key of the seals. Keep it where database administrators cannot read it. `AUDIT_SEAL_KEY_PREVIOUS` lists earlier ones. |
| `AUDIT_SEAL_EVERY_SECS` / `AUDIT_SEAL_DELAY_SECS` | `60` / `3600` | How often rows are sealed, and how old they are by then. The delay must be longer than the longest transaction, such as a large import. |
| `AUDIT_KEEP_DAYS` | `0` | Remove rows this many days after they were sealed. `0` keeps them for ever. Export them first if the law asks for it. |

The API cannot change audit rows, but whoever has access to the database can. So the server seals the rows in blocks: `flx_audit_seals` holds an HMAC over the content of each block and the seal before it. `GET /admin/audit/verify` compares them:

```json
{ "valid": false, "seals": 412, "purged_seals": 0, "rows": 401233, "unsealed": true,
  "last_seal": { "id": 412, "last_row": 401233, "seal": "9f2c…", "sealed_at": "2026-03-01T02:00:00.000Z" },
  "problems": [ { "seal": 88, "after_row": 87000, "last_row": 88000, "problem": "the content of a row was changed" } ] }
```

* `?from=<seal>` starts after a seal, for a daily check of what is new.
* Rows younger than the delay are not protected yet.
* Cutting off the newest seals together with their rows leaves a chain that is shorter but correct. Each seal is also written to the log and to `LOC_AUDIT`: ship those elsewhere, and compare the last one with `last_seal`.

### 11c.5 Current limitations

- **`action_triggers` `type: "sql"`** (free-form SQL statements) and `pre_process`/`post_process` `SQL:` formulas are **not** audited, because their effect cannot be determined generically. For GxP-relevant entities, use the `update` / `insert` / `insert_batch` / `create_via_route` actions instead.
- `require_reason_when` applies to `PUT`/`PATCH` (including child rows changed through them); `POST`/`DELETE`/`IMPORT` record a reason when sent but never require one.
- **Electronic signatures**:
  - The server fills `by_column` / `at_column` / `meaning_column` only during the signed transition. A normal `PATCH` without a status change can still write those columns, unless the row is covered by `locked_when`. Protect them with `locked_when` (for example, lock from the signed state onward).
  - The `SIGN` row stores the signer's `id` and `cs` (NIP), not the printed name. Join `flx_users` when reporting.
  - Failed `POST /auth/verify-password` attempts are rate-limited but not written to `flx_audit_trail`.
  - The token is revoked after commit: immediately on the same replica, and on other replicas within `JWT_DENYLIST_SYNC_SECS`. Two parallel requests with the same token, even on one replica, can both succeed because the check runs before the first one commits.

---

## 12. Database seeding (`seed`)

Flexurio supports declarative database seeding for initial master data, lookup tables, and test fixtures.

```
   LOC_SEED/ (or seed/)
     ├── banks.json          # JSON seed
     ├── bank_types.csv      # CSV seed with schema-aware type casting
     └── init_roles.sql      # Multi-statement raw SQL script
```

### 12.1 Enabling Seeding in Entity Schema

Add `"seed": true` to `LOC_CONFIG/entity/<route>.json`:

```json
{
  "table": "banks",
  "seed": true,
  "columns": [
    { "name": "id", "type_data": "int", "auto_increment": true },
    { "name": "name", "type_data": "varchar(50)", "nullable": false },
    { "name": "code", "type_data": "varchar(10)", "nullable": false }
  ]
}
```

When `"seed": true` is enabled, the engine registers two administrative endpoints:
* `POST /seed/<route>`
* `POST /generate/seed/<route>`

> **Security**: Seed endpoints require an **Admin** role token (`admin`, `administrator`, or bitmask `127` / `*/127`). Non-admin requests receive `403 Forbidden`.

### 12.2 Supported Seed File Formats

Seed files are stored in the directory configured by `LOC_SEED` (default: `seed/`). The engine automatically detects and loads files named `<route>.*` or `<table_name>.*`:

#### 1. JSON (`<LOC_SEED>/<route>.json`)
An array of objects matching column names:
```json
[
  { "name": "Bank Central Asia", "code": "BCA" },
  { "name": "Bank Mandiri", "code": "MANDIRI" },
  { "name": "Bank Rakyat Indonesia", "code": "BRI" }
]
```

#### 2. CSV (`<LOC_SEED>/<route>.csv`)
Comma-separated values with a header row matching column names. Flexurio uses the entity schema to perform **schema-aware type casting** (converting integers, decimals, booleans, dates, timestamps, and JSON strings, while omitting empty auto-increment PKs):
```csv
name,code
Bank Central Asia,BCA
Bank Mandiri,MANDIRI
Bank Rakyat Indonesia,BRI
```

#### 3. SQL Script (`<LOC_SEED>/<route>.sql`)
Raw multi-statement DDL/DML script. The engine parses and splits statements safely (preserving semicolons within quotes and ignoring line/block comments) and executes them inside a transaction:
```sql
-- Initial seed for banks
INSERT INTO banks (name, code) VALUES ('Bank Central Asia', 'BCA');
INSERT INTO banks (name, code) VALUES ('Bank Mandiri', 'MANDIRI');
INSERT INTO banks (name, code) VALUES ('Bank Rakyat Indonesia', 'BRI');
```

### 12.3 Triggering a Seed Run

Trigger seeding by sending an authenticated POST request:

```bash
curl -X POST http://localhost:8080/seed/banks \
  -H "Authorization: Bearer <ADMIN_JWT_TOKEN>"
```

Response:
```json
{
  "success": true,
  "message": "Seeding for 'banks' completed successfully from 'seed/banks.json' (3 records inserted)",
  "total_data": 3,
  "data": null
}
```

---

## 13. Hooks & validation

`post`, `put`, and `del` can run extra logic around the main database operation. All hook strings are **prefixed** to indicate their kind; an empty string or a value without a recognized prefix is ignored.

| Schema field | Runs | Prefixes |
|--------------|------|----------|
| `post.validate_data` | Before INSERT (reject on failure) | `SQL:` or `API:` |
| `post.pre_process` | Before INSERT | `SQL:` |
| `post.post_process` | After a successful INSERT | `SQL:` |
| `put.validate_data` | Before UPDATE (reject on failure) | `SQL:` or `API:` |
| `put.pre_process` | Before UPDATE | `SQL:` |
| `put.post_process` | After a successful UPDATE | `SQL:` |
| `del.pre_process` | Before DELETE | `SQL:` |
| `del.post_process` | After DELETE | `SQL:` |

> These are the actual field names the engine reads. (Older drafts of this README referred to `before`/`after`; those keys are **not** used.)

### `SQL:` hooks

```json
"post": {
  "enable_method": true,
  "pre_process":  "SQL:UPDATE counters SET val = val + 1 WHERE name = 'menus'",
  "post_process": "SQL:INSERT INTO audit_logs(entity, action, user_id) VALUES('menus','CREATE',{request.created_by_id})",
  "columns": ["name"]
}
```

* Placeholders are bound as parameters automatically (SQL‑injection safe) — you do not write `?` yourself.
* Each hook is a **single statement**. For multi‑table cascading transactional workflows (such as ERP lot deduction, AR generation, and GL posting), use declarative Action Triggers ([§10](#10-declarative-action-triggers--erp-cascading-workflows-action_triggers)). For stored procedures, use `patch.pre_process_sp`.
* `pre_process` / `post_process` run in the operation's transaction on SQL backends; `validate_data` runs first and can reject the request.

### `API:` validation (`validate_data`)

Call an external endpoint and assert on its response before allowing the write. Format:

```
API:<METHOD>:<URL>|<operator>:<response_path>:<request_path>
```

Example — only allow a `role` that the `/roles` endpoint returns:

```json
"validate_data": "API:GET:http://127.0.0.1:8080/roles|in:data:request.role"
```

`SQL:` validation expects a query returning an `is_valid` boolean:

```json
"validate_data": "SQL:SELECT CASE WHEN email NOT LIKE '%@%' THEN FALSE ELSE TRUE END AS is_valid FROM customers WHERE email = {request.email}"
```

### Required fields (`*` suffix)

The `post.columns` array lists the fields the **POST** endpoint accepts. To make a
field **mandatory**, append a `*` to its name. The `*` is only a marker — the engine
strips it and uses the real column name everywhere.

```json
"post": {
  "enable_method": true,
  "columns": ["name*", "email*", "phone"]
}
```

Here `name` and `email` are required; `phone` is optional. A required field is
rejected when it is **absent, `null`, an empty string, or the literal string
`"null"`**, returning:

```
400 Bad Request — Missing required field: name
```

Notes:

* A field is **also** treated as required (even without `*`) when its `columns[]`
  definition has `"nullable": false` and `"auto_increment": false`. The `*` suffix
  is the explicit way to enforce it for any column.
* Empty datetime/timestamp values (`""` or `"null"`) are coerced to SQL `NULL`
  before the required check runs.
* **PUT** (`put.columns`) uses the exact same `*` convention for updates.

---

## 14. Formula placeholders

Placeholders are available inside hooks (`validate_data`, `pre_process`, `post_process`) for `post`, `put` and `del`, in `API:` validation URLs, and in `action_triggers` (see [§10.3](#template-interpolation-tokens)):

| Placeholder | Expands to |
|-------------|-----------|
| `{request.field}` | A value from the request body. Multipart form fields are supported; text that is valid JSON is parsed. Dotted paths work: `{request.user.id}`, `{request.items.0.price}`. |
| `{user.id}` | Caller's JWT `id` claim (bound as integer if canonical numeric, otherwise string; `NULL` when unauthenticated). |
| `{user.name}` | Caller's JWT `nm` claim (bound as string; `NULL` when unauthenticated/empty). |
| `{user.custom}` | Caller's JWT `cs` claim, e.g. NIP populated via `CUSTOME_JWT_QUERY` (always bound as string so leading zeros are preserved; `NULL` when unauthenticated/empty — fail-closed for SoD checks). |
| `{user.roles}` | Caller's role names from the JWT `rl` claim, **without** the `/bitmask` suffix, as one comma-separated string — e.g. `rl = "plant_qa_manager/127,auditor/1"` → `"plant_qa_manager,auditor"` (`""` when unauthenticated). |
| `{user.<claim>}` | Any other claim of the token, e.g. `{user.branch_id}` or, nested, `{user.org.unit}`. Tokens issued by `/login` carry every column of the `CUSTOME_JWT_QUERY` row; converter tokens carry their whole payload. A list becomes comma-separated text; a claim the token does not have is `NULL`. |
| `{user.has_role:<role>}` | `1` if the caller holds `<role>` (case-insensitive, ignoring optional `/bitmask` suffix), otherwise `0` (bound as integer). |
| `{table[123].col}` | Subquery `(SELECT col FROM table WHERE id = 123)`. |
| `{table[{request.id}].col}` / `{table[{user.id}].col}` | Subquery with a dynamic id taken from the request or caller JWT. |

Example (contextual PIC + Separation of Duties in `put.validate_data`):

```json
"put": {
  "validate_data": "SQL:SELECT (pic_nip = {user.custom}) AND (prepared_by <> {user.custom}) AS is_valid FROM plant_capas WHERE id = {request.id}"
}
```

More recipes:

```json
// Only QA managers, and never the person who prepared the record, may approve
"validate_data": "SQL:SELECT ({user.has_role:plant_qa_manager} = 1) AND (prepared_by <> {user.custom}) AS is_valid FROM plant_capas WHERE id = {request.id}"

// Stamp the actor in pre_process
"pre_process": "SQL:UPDATE plant_capas SET approved_by = {user.custom}, approved_by_name = {user.name} WHERE id = {request.id}"

// Look up the caller's department through a subselect
"validate_data": "SQL:SELECT ({employees[{user.id}].department_id} = department_id) AS is_valid FROM plant_capas WHERE id = {request.id}"

// API validation: pass the caller to an external check
"validate_data": "API:GET:http://hr/api/check?nip={user.custom}&doc={request.id}"
```

Notes:

* All SQL hook and trigger placeholders are **bound as query parameters** (`?` / `$1, $2, …` / `@P1, @P2, …`), never string-interpolated. In `API:` URLs the values are URL-encoded.
* **Fail-closed**: on public routes, or when `require_auth` is off, there is no caller. `{user.id}`, `{user.name}` and `{user.custom}` then bind `NULL`, so comparisons such as `pic_nip = {user.custom}` evaluate to `NULL` and the `validate_data` check fails. `{user.has_role:*}` gives `0`. Scheduled jobs (`schedules`, [§11b](#11b-scheduled-jobs--time-based-workflows-schedules)) also have no caller.
* `{user.has_role:<role>}` matches the role name only. The super‑admin wildcard `*/127` does **not** count as holding every role, so SoD rules cannot be bypassed by an admin account. Add `OR {user.has_role:*} = 1` explicitly if admins should pass.
* In a hook, a malformed key (e.g. `{user.e-mail}`) or an empty role (`{user.has_role:}`) is a configuration error. The transaction is rolled back and the request is rejected.
* `{user.custom}` is bound as text. Store NIPs in a `varchar` column, or cast explicitly on PostgreSQL (`pic_nip::text = {user.custom}`), to avoid an `integer = text` mismatch.
* For `PUT`/`PATCH`, the path parameter `/{id}` (and composite PK columns) is auto-injected into `{request.id}` when omitted from the request body.
* For `POST` with auto‑increment ids, the new id is not available via `{request.*}` during `validate_data`/`pre_process` (available in `post_process` via `{request.id}` / `{request.id_new}`).
* Bindings are numeric/string‑inferred automatically (except `{user.custom}`, `{user.name}`, and `{user.roles}`, which always bind as text). On PostgreSQL, `?` placeholders are rewritten to `$1, $2, …` internally.

---

## 14b. Expression language

Used by `compute`, `required_when`, `validations`, trigger `condition.expression`, `{calc:}` and `{if:}`. Expressions cannot reach SQL, files or the network. Syntax errors and unknown functions are found by `/validate` and at startup.

```text
status == 'APPROVED' and total > 1000000
round(qty * price * (1 - discount / 100), 2)
count(items, qty <= 0) == 0
if(date_diff(due_date, today(), 'day') < 0, 'LATE', 'OK')
```

| Group | Available |
|-------|-----------|
| Operators | `+ - * / %`, `== != < <= > >=`, `and or not` (also `&& \|\| !`), `x in ('A', 'B')`, `x not in (…)`, `(…)` |
| Names | `column`, `old.column` (stored value), `user.<claim>`, `parent.column` on a detail line |
| Logic | `if(cond, a, b)`, `coalesce(a, b, …)`, `has_role('name')` |
| Lines | `sum(items, expr)`, `avg`, `count(items, cond)`, `any(items, cond)`, `all(items, cond)` |
| Numbers | `round(x, digits)`, `floor`, `ceil`, `abs`, `power`, `min`, `max`, `number(text)` |
| Text | `concat`, `upper`, `lower`, `trim`, `substr`, `replace`, `len`, `contains`, `starts_with`, `ends_with`, `matches(text, regex)`, `pad_left`, `text(x)` |
| Dates | `today()`, `now()`, `date(x)`, `year`, `month`, `day`, `date_add(d, n, unit)`, `date_diff(a, b, unit)`; units `minute` `hour` `day` `week` `month` `year` |

* Numbers are exact decimals, not floating point. `0.1 + 0.2` is `0.3`.
* `null` spreads through arithmetic, equals only `null`, and is never smaller or larger than anything. `sum`, `min` and the other aggregates skip it.

---

## 14c. Totals and reports

### Totals of a route (`get.aggregate`)

```json
"get": { "aggregate": { "group_by": ["status", "customers.region", "month(order_date)"], "measures": ["total"] } }
```

```
GET /sales_order?group_by=status,month(order_date)&agg=sum(total),count&sort=-sum_total&order_date.gte=2026-01-01
```

```json
[{ "status": "OPEN", "order_date_month": "2026-01", "sum_total": 1250.5, "count": 4 }]
```

* Only the listed columns can be used; anything else is a `400`. `table.column` needs the table in `get.join_tables`. The periods `year()`, `month()` and `day()` must be listed as such.
* Functions: `count`, `count(c)`, `count_distinct(c)`, `sum(c)`, `avg(c)`, `min(c)`, `max(c)`. Without `agg` the rows are counted. `count_distinct` also takes the columns of `group_by`.
* Filters, joins, `where_clause` and `row_scope` apply before the totals are made, so a caller only gets totals of rows they can read. A column missing from `allowed_fields` of their role gives `403`.
* `sort` takes the names of the result. `page` and `limit` work, `after` and `with_count` do not. `GET /export/<route>` accepts the same parameters.

### Report routes (`report`)

A report is an entity file with a query in place of a table. Add its name to `routes.json` and `rules.json` like any other route.

```json
{
  "columns": [
    { "name": "region", "type_data": "varchar(10)" },
    { "name": "amount", "type_data": "decimal(18,2)" }
  ],
  "get": { "parameters": ["region.eq"], "order_by": ["region"] },
  "report": {
    "sql": "SELECT region, SUM(total) AS amount FROM sales_order WHERE deleted_at IS NULL AND order_date >= {param.from} AND ({param.status} IS NULL OR status = {param.status}) GROUP BY region",
    "parameters": [
      { "name": "from", "type": "date", "required": true },
      { "name": "status" }
    ]
  }
}
```

`GET /sales_by_region?from=2026-01-01&region.eq=W&sort=-amount`

| Key | Meaning |
|---|---|
| `columns` | The columns of the result. All of them are returned unless `get.columns` says otherwise. |
| `report.sql` | One `SELECT` in the dialect of your database. `{param.<name>}` and `{user.<claim>}` are bound as parameters, never pasted into the text. |
| `report.parameters[]` | `name`, `type` (default `varchar`), `required`, `default`, or `default_expr` ([§14b](#14b-expression-language)) for a default such as `today()`. An absent optional parameter is `NULL`. |

* Filters, `sort`, paging, `with_count`, `get.aggregate`, `row_scope`, `allowed_fields` and export work on the result of the query.
* The query reads the tables as they are: write `deleted_at IS NULL` yourself, and add `row_scope` to the report when the scope of the underlying entity has to hold here too.
* An unknown or badly typed parameter is a `400`. Writing to a report is a `405`.
* `redis.keys` caches a report until its `ttl` ends. Changes to the tables it reads do not clear it.
* `GET /validate/<route>` runs the query without returning rows and names columns that do not exist.

---

## 15. Endpoint reference

For a route `<route>` listed in `routes.json` (each method requires `enable_method: true` in its schema section):

| Method & path | Schema section | Description |
|---------------|----------------|-------------|
| `GET /<route>?col.op=value` | `get` | Filtered read (automatically embeds child records if `details[]` configured). |
| `GET /<route>/{id}` | `get` | Read one record by primary key; `404` when it does not exist. See [§9.4](#94-reading-masterdetail-records-get). |
| `POST /<route>/{id}/restore` | `del` | Undo a soft delete, with the lines of the document. See [§9.3.8](#938-restoring-a-deleted-document). |
| `GET /<route>/{id}/transitions` / `…/approvals` | `state_machine` | What the caller can do next, and the approval history. See [§11.3](#113-approvals-approval). |
| `POST /<route>` | `post` | Create (multipart/form‑data; supports file uploads & atomic master‑detail items). Required fields use `*` suffix — see [§13](#required-fields--suffix). |
| `PUT /<route>/{id}` | `put` | Update by id (synchronizes child detail records per `update_strategy`; executes `action_triggers`). |
| `PATCH /<route>/{id}` | `put` | Partial update by id (updates only sent fields; executes `action_triggers` & writes audit trail). |
| `DELETE /<route>/{id}` | `del` | Delete (soft or hard per `del.type_delete`; cascade deletes details if enabled). |
| `PATCH /<route>` | `patch` | Stored‑procedure / parameterized operation. |
| `TRACE /<route>` | `trace` | Custom select + insert / upsert pipeline. |
| `POST /seed/<route>` | `seed` | Trigger database seeding from `<LOC_SEED>/<route>.*` (Admin only; requires `"seed": true`). |
| `POST /generate/seed/<route>` | `seed` | Alternative seed endpoint (Admin only; requires `"seed": true`). |
| `POST /import/<route>` | `post` | Bulk import (CSV / XLSX). See [§17](#17-import--export). |
| `GET /export/<route>` | `get` | Export (CSV / XLSX). See [§17](#17-import--export). |
| `GET /validate/<route>` | — | Validate the entity JSON, and compile the `state_machine` `guard` SQL on the database. |
| `POST /generate/table/<route>` | — | Create the physical table (requires `auto_generate: true`; not for core tables). |

Core / system endpoints:

| Method & path | Description |
|---------------|-------------|
| `POST /login` | Authenticate, returns a JWT (see [§16](#16-authentication--authorization)). |
| `POST /register` | Register a user (multipart text fields `email`, `password`, `name`, `phone`). Needs `ALLOW_REGISTER=true`. |
| `GET /roles` | List roles. |
| `POST /token/refresh` | Exchange a refresh token for a new access + refresh pair. |
| `POST /logout` | Revoke the current token. |
| `POST /auth/verify-password` | Re-authenticate and obtain an `X-Signature-Token` for a signed transition. |
| `POST /email/send` | Queue an e-mail (needs Redis and `EMAIL_CONSUMER_ENABLED`). |
| `GET /tasks`, `POST /tasks/{id}` | Approval inbox and answers (see [§11.3](#113-approvals-approval)). |
| `GET /audit_trail` | Query the structured audit trail (see [§11c](#11c-structured-audit-trail-audit_trail--get-audit_trail)). |
| `GET /livez` / `GET /readyz` | Liveness (no dependencies) / readiness (`503` without a database or while stopping). |
| `GET /healthz` | Health check: `{ "status": "ok", "db": "up\|down", "db_type": "…" }`. Returns `503` if the DB is unreachable. |
| `GET /metrics` | Prometheus‑format metrics. |
| `GET /admin/audit/verify` | Does the audit trail still match its seals (admin)? See [§11c.4](#11c4-for-all-entities-seals-and-retention). |
| `POST /admin/reload` / `GET /admin/registry` | Hot reload / inspect the live configuration (admin). See [§5b](#5b-operations-offline-init-hot-reload-queues-webhooks-tokens). |
| `POST /admin/migrate` | Compare the tables with the entity files; `?dry_run=false` applies the difference (admin). See [§25.7](#257-schema-migration-migrate). |
| `GET /admin/outbox`, `POST /admin/outbox/replay` | Webhook and e-mail deliveries, and sending them again (admin). See [§5b](#webhooks-and-e-mails-via-transactional-outbox). |
| `GET /admin/config`, `POST /admin/config` | Read and change the configuration (admin). See [§5b](#changing-the-configuration-through-the-api-adminconfig). |
| `GET /meta`, `GET /meta/<route>`, `GET /openapi.json` | Descriptions for clients. See [§5b](#descriptions-for-clients-get-meta-get-openapijson). |
| `GET /events` | Stream of changes. See [§5b](#live-updates-get-events). |
| `GET /admin/schedules` | List cron schedules with their next run (admin). See [§11b](#11b-scheduled-jobs--time-based-workflows-schedules). |
| `POST /admin/schedules/<name>/run` | Run a schedule now (admin; `409` if it is already running). |
| `POST /mcp` | MCP Streamable HTTP endpoint (see [§18](#18-mcp-server-model-context-protocol)). |
| `GET /.well-known/oauth-protected-resource[/mcp]` | MCP Protected Resource Metadata (RFC 9728), public. |
| `GET` / `POST /admin/api-keys`, `DELETE /admin/api-keys/{id}` | API keys for programs (admin). See [§16](#api-keys). |
| `POST /files/<route>/<column>`, `GET /<route>/{id}/files/<column>` | Upload and download files of records. See [§6b](#6b-files-of-records-file). |
| `GET /static/...` | Static files from `LOC_STATIC` (directory listing in debug mode). |

---

## 16. Authentication & authorization

### Login

```bash
curl -X POST http://localhost:8080/login \
  -H "Authorization: Basic $(printf 'admin:1234' | base64)"
```

* Credentials are passed via HTTP Basic auth (`Basic base64(email:password)`).
* Success returns a JWT with claims such as `id`, `nm` (name), `rl` (roles), and optional `cs` (custom claim from `CUSTOME_JWT_QUERY`).
* Send it on every protected request: `Authorization: Bearer <token>`.

The default admin (email `admin`) is seeded on first start; its password is `ADMIN_PASSWORD`, or a generated one that is printed to the console.

### Authorization

* Routes in `route_publics` are public for `GET`, or for the `methods` listed there. `/login` is public; `/register` only with `ALLOW_REGISTER=true`.
* All other routes require a valid `Bearer` token.
* IPs/CIDRs in `WHITE_LIST_IP` bypass token checks.
* `/admin/*` needs a role of `ADMIN_ROLES`. With `REQUIRE_AUTH=false` nobody can show one, so only requests from the machine itself are accepted.
* Writing `flx_users` or `flx_roles` needs a role of `ADMIN_ROLES` or `USER_ADMIN_ROLES`, besides the rule. The password hash is never returned.
* Fine‑grained, role‑/endpoint‑based rules can be defined in `LOC_CONFIG/rules.json` (per‑method `permission_id`, `allowed_fields`, and `if` conditions such as `$user.role` / `$user.id`). Several `allows` entries may name the same method, e.g. one per role: access needs one entry whose `if` holds, and the `allowed_fields` of all such entries are combined (an entry without `allowed_fields` allows every field).

### Row-level security (`row_scope`)

`row_scope` in an entity limits which rows a caller reads and writes. It is the way to separate branches, tenants or owners:

```json
"row_scope": { "filter": { "branch_id": "{user.branch_id}" }, "except_roles": ["admin", "auditor"] }
```

The same filter, without `except_roles`, can stand on one `allows[]` entry of `rules.json`, e.g. to give staff only their own records:

```json
{ "method": "GET", "permission_id": "GET", "allowed_fields": [], "if": { "eq": ["$user.role", "staff"] }, "row_scope": { "created_by_id": "{user.id}" } }
```

* A filter maps columns to a value, a list, `null`, or `{ "in": "{user.branches}" }` for a comma-separated claim. All columns must match. A list of filters matches when one of them does.
* A caller without the claim sees no rows. Mind this for scheduled jobs and public routes, which have no caller.
* The scope of the entity and the scope of the rule must both match. When several `allows` entries apply, the caller gets the rows of any of them; one entry without a scope opens all.
* Reading: lists, one record, counts, exports and embedded lines. A record outside the scope answers `404`, also for `PUT`, `PATCH` and `DELETE`.
* Writing: a new record receives the scoped column when the claim has exactly one value. A record cannot be created in, or moved to, a place outside the scope (`403`). This includes import, detail lines and trigger actions with `as_caller`.
* A document cannot replace its lines while some of them are hidden from the caller (`403`), because they would be lost.
* `TRACE` and the stored-procedure `PATCH /<route>` cannot be limited and are refused (`403`) to scoped callers. `GET /audit_trail` asks them for `entity` and `record_id`.
* Your own SQL (`SQL:` hooks, guards, schedules, raw trigger actions) is not filtered.

### API keys

For programs: a shop, a scale, another system. An administrator creates a key:

```bash
curl -X POST http://localhost:8080/admin/api-keys -H "Authorization: Bearer <admin jwt>" -H "Content-Type: application/json" \
  -d '{ "name": "Web shop", "roles": ["sales"], "user_id": 77, "claims": { "branch_id": 3 }, "allowed_ips": ["203.0.113.0/24"], "expires": 365 }'
```

The answer holds the `key` (`flxk_…`). It is shown this once; only its hash is stored. The program sends it as `X-API-Key: flxk_…` or `Authorization: Bearer flxk_…`.

* The key has exactly the `roles` you give it, so `rules.json` and `row_scope` decide what it may do, as for a person. Give it a role of its own rather than an administrator role.
* `user_id` is what `created_by_id` and `{user.id}` say (default: you). `claims` can be read as `{user.<claim>}`.
* `expires` is a number of days or a time (RFC 3339). Without it, the key is valid until you revoke it. `allowed_ips` limits the addresses it can be used from.
* `GET /admin/api-keys` lists the keys with their last use, and `DELETE /admin/api-keys/{id}` revokes one. Other replicas follow at once with Redis, otherwise within `API_KEY_SYNC_SECS` (default 30).

### Single sign-on (`oidc`)

Accept the tokens of Keycloak, Microsoft Entra, Google, Auth0 or another OpenID Connect provider. Name it in `routes.json`:

```json
"oidc": [{
  "issuer": "https://id.example.com/realms/erp",
  "audience": "erp-api",
  "claims": { "roles": "realm_access.roles" },
  "roles": { "erp-sales": "sales", "erp-admins": "admin" }
}]
```

The client signs in at the provider and sends the token it gets as `Authorization: Bearer …`. The signature is checked with the keys the provider publishes; new keys are picked up without a restart. `/login` keeps working beside it.

| Key | Meaning |
|---|---|
| `issuer` | Exactly the `iss` of the tokens. `https://`, except on localhost. |
| `audience` | The `aud` meant for this API, one or a list. Required: other applications of the same provider get tokens too. |
| `link` | `email` (default): the caller is the enabled `flx_users` account with the token's e-mail, with that account's roles and `CUSTOM_JWT_QUERY` claims. There must be such an account; none is created. `none`: the token alone says who it is. |
| `roles` | Role of the provider → role here, added to those of the account. Roles that are not listed give nothing. |
| `default_roles` | Roles of everyone who signs in through this provider. |
| `claims` | Where to find `id` (default `sub`), `name`, `email`, `roles` and `custom` (the `cs` claim), as dotted paths. |
| `jwks_url` | The keys, if the provider has no `/.well-known/openid-configuration`. |

* All claims of the token can be read as `{user.<claim>}`, e.g. in `row_scope`.
* With `link: "email"`, use only providers where people cannot choose any e-mail address themselves. A token must say `email_verified: true`. Microsoft Entra never says it: use the issuer of your own tenant and set `"trust_email": true`.
* Changes to an account (roles, `enabled`) take effect within a minute.
* Electronic signatures ask for the password in `flx_users`; an account without one cannot sign.

### Converter‑token mode (external IdP)

For one provider with a fixed key and claims in Flexurio's own form. Prefer [`oidc`](#single-sign-on-oidc) for anything new.

When `routes.json` defines a non‑default `converter_token` mapping, JWTs are issued by an external identity provider and Flexurio **verifies their signature** using the `CONVERTER_JWT_*` variables ([§5](#5-environment-variables-env)). This is fail‑closed: with no verification key configured, converter‑token requests are rejected (unless `CONVERTER_JWT_INSECURE_SKIP_VERIFY=true`).

`rules.json` applies to these tokens with the roles in their `rl` claim, unless `CONVERTER_SKIP_RULES=true`. Set `CONVERTER_JWT_AUDIENCE`, or tokens the issuer made for other applications are accepted too.

---

## 17. Import & export

* **Import** — `POST /import/<route>` with a multipart file. CSV and XLSX are supported; column headers must match `post.columns`. Every row passes the same pipeline as `POST /<route>` (required fields, field rules, `allowed_fields`, foreign keys, unique indexes, initial state, generated ids, triggers, webhooks, audit trail). All rows are saved in one transaction: a bad row cancels the import. Rows that can be refused without the database are all named in the error (up to 100), otherwise the first one. CSV may be separated by `,`, `;` or tab. A row with more or fewer cells than the header, a column that occurs twice and a file without any known column are refused; other unknown columns are listed in `data.ignored_columns`. Rows with an `id` keep it, also when the column has a `function`; the others get the next number. With `?isqueue=true` each row becomes its own queued `POST`.
* **Export** — `GET /export/<route>?type=csv|xlsx` returns the route's data in the requested format (default CSV). It is the same query as `GET /<route>` (filters, `?filter=`, `?search=`, `?sort=`, `get.where_clause`, joins, `allowed_fields`, `decrypt_roles`), without paging. When more rows match than `EXPORT_LIMIT_DEFAULT` (10 000) it answers `400` instead of an incomplete file. With `?limit=` (at most `EXPORT_LIMIT_MAX`) you get the first rows, and the header `X-Export-Truncated: true` when there are more. In XLSX a text column stays text, also when it looks like a number.

---

## 18. MCP server (Model Context Protocol)

Flexurio ships a built‑in [MCP](https://modelcontextprotocol.io) server so AI clients (Claude Desktop, Claude Code, Cursor, MCP Inspector, …) can discover your entities and read or write data through the same engine, validation and authorization as the REST API. It uses the official Rust SDK (`rmcp`) and supports protocol revisions `2024-11-05` through `2026-07-28`.

### 18.1 Transports

| Transport | How to use | Notes |
|-----------|------------|-------|
| Streamable HTTP | `POST {MCP_PATH}` (default `/mcp`) on the API port | Stateless (no `Mcp-Session-Id`), safe with many Actix workers. JSON responses, SSE when the server streams. |
| stdio | `flx-nocode-api mcp --stdio [--token <jwt> \| --email <user>]` | For clients that spawn a local process. Boot logs go to stderr; stdout carries JSON‑RPC only. |

### 18.2 Capabilities

**Tools** (each maps to the REST call shown and goes through the same service layer):

| Tool | REST equivalent | Annotations |
|------|-----------------|-------------|
| `list_entities` | — | read‑only; lists entities, enabled operations and the operations **the caller** is allowed by `rules.json` |
| `describe_entity` | — | read‑only; columns, PK/FK, indexes, master‑detail, per‑operation columns & filter parameters, locks, state machine |
| `query_records` | `GET /<route>` | read‑only; filters use declared `get.parameters` keys, undeclared keys are reported in `ignored_parameters`; capped at `MCP_MAX_ROWS` |
| `create_record` | `POST /<route>` | additive |
| `update_record` | `PUT /<route>/{id}` | destructive, idempotent |
| `patch_record` | `PATCH /<route>/{id}` | destructive |
| `delete_record` | `DELETE /<route>/{id}` | destructive (soft/hard per `type_delete`) |
| `run_procedure` | `PATCH /<route>` | destructive |
| `validate_entity` | `GET /validate/<route>` | read‑only |
| `health` | `GET /healthz` | read‑only |

The write tools take the optional arguments `reason` (`X-Change-Reason`), `if_match`, `signature_token` and, for `create_record`, `idempotency_key`; they work like the headers of the REST call.

Every tool publishes an `inputSchema` (JSON Schema 2020‑12, `entity` restricted to valid names), an `outputSchema`, and returns `structuredContent`. Mistakes the model can fix (unknown entity, bad arguments, validation or authorization failures) come back as results with `isError: true` plus a hint; only unknown tool names are JSON‑RPC errors. Write tools are hidden unless `MCP_WRITE_TOOLS_ENABLED=true`, and a tool is hidden when no entity enables its operation.

**Resources:** `flexurio://guide` (usage guide), `flexurio://entities` (catalogue), `flexurio://entity/{name}` (template, one per entity), `flexurio://rules` (`rules.json`, only for roles in `MCP_ADMIN_ROLES`).

**Prompts:** `explore_entity`, `safe_write` (inspect → propose → confirm → execute → verify), `data_quality_report`. **Completions** suggest entity names for prompt arguments and the resource template.

### 18.3 Authentication & authorization

* `/mcp` is protected by the normal JWT middleware. Get a token with `POST /login` (or use an externally issued JWT in converter‑token mode) and send `Authorization: Bearer <token>`.
* An unauthenticated request receives `401` with `WWW-Authenticate: Bearer resource_metadata="…/.well-known/oauth-protected-resource/mcp"`, and the Protected Resource Metadata document (RFC 9728) is served at `/.well-known/oauth-protected-resource[/mcp]`. List your OAuth authorization server(s) in `MCP_OAUTH_AUTHORIZATION_SERVERS` and verify their tokens with the `CONVERTER_JWT_*` variables to enable the full MCP OAuth flow.
* Each tool call is authorized against `rules.json` exactly like the equivalent REST method + path (e.g. `delete_record` → `DELETE /<route>/{id}`). There is no MCP‑only bypass.
* `Host` headers are validated against `MCP_ALLOWED_HOSTS` (DNS‑rebinding protection) and, optionally, `Origin` against `MCP_ALLOWED_ORIGINS`.
* Values of sensitive‑looking fields (`MCP_REDACT_FIELDS`, default `password,secret,token,api_key,apikey`) are replaced with `***REDACTED***` before results reach the model.

### 18.4 Client configuration

Claude Code (HTTP):

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/login \
  -H "Authorization: Basic $(printf 'admin:<password>' | base64)" | jq -r .data)
claude mcp add --transport http flexurio http://localhost:8080/mcp \
  --header "Authorization: Bearer $TOKEN"
```

Claude Desktop / any stdio client (`claude_desktop_config.json`):

```json
{
  "mcpServers": {
    "flexurio": {
      "command": "/usr/local/bin/flx-nocode-api",
      "args": ["mcp", "--stdio"],
      "cwd": "/path/to/folder/with/.env",
      "env": { "MCP_STDIO_EMAIL": "admin" }
    }
  }
}
```

MCP Inspector: `make mcp-inspect` (HTTP) or `npx @modelcontextprotocol/inspector flx-nocode-api mcp --stdio`.

### 18.5 Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `MCP_ENABLED` | `true` | Mount the Streamable HTTP endpoint. |
| `MCP_PATH` | `/mcp` | Endpoint path (takes precedence over an entity with the same name). |
| `MCP_WRITE_TOOLS_ENABLED` | `false` | Expose create/update/patch/delete/run_procedure tools. |
| `MCP_MAX_ROWS` | `200` | Max rows returned by one `query_records` call. |
| `MCP_REDACT_FIELDS` | `password,secret,token,api_key,apikey` | Field names masked in tool output (`none` disables). |
| `MCP_ADMIN_ROLES` | `admin,Super Admin,Administrator` | Roles (JWT `rl`) allowed to read `flexurio://rules`. |
| `MCP_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` + host of `BASE_URL` | Accepted `Host` headers; `*` disables the check (only behind a trusted proxy). |
| `MCP_ALLOWED_ORIGINS` | — | Accepted browser `Origin`s (empty = not enforced). |
| `MCP_RESOURCE_URL` | `BASE_URL` + `MCP_PATH` | Canonical resource URL advertised in the metadata. |
| `MCP_OAUTH_AUTHORIZATION_SERVERS` | — | Authorization server issuer URLs (comma‑separated). |
| `MCP_OAUTH_SCOPES` | — | Scopes advertised in metadata and the `WWW-Authenticate` challenge. |
| `MCP_WORKERS` | CPU count (2–16) | Threads executing tool calls. |
| `RATE_LIMIT_MCP_PER_SEC` | `30` | Per‑IP limit for `/mcp` (overridden by `RATE_LIMIT_ALL_PER_SEC`). |
| `MCP_STDIO_TOKEN` / `MCP_STDIO_EMAIL` | — | Identity for `mcp --stdio` (token wins). Not needed when `REQUIRE_AUTH=false`. |

Metrics: `flx_mcp_requests`, `flx_mcp_tool_calls`, `flx_mcp_tool_errors` on `/metrics`. Build without MCP: `cargo build --release --no-default-features --features "mysql postgres sqlite mssql"`.

---

## 19. Column encryption

Set `"encrypt": true` on a column to store its value encrypted at rest using `ENCRYPT_KEY` (AES‑GCM). The engine encrypts on write. `GET` returns the ciphertext, except to the roles in the column's `decrypt_roles`. Sending that ciphertext back in a `PUT` leaves the value unchanged. The audit trail, webhooks and triggers only ever see the ciphertext. Keep `ENCRYPT_KEY` secret and stable — rotating it requires re‑encrypting existing data.

---

## 20. Logging & observability

* Structured logs cover endpoint registration and query execution; control verbosity with the `LOG_*`, `DEBUG`, and `LOGGING` variables ([§5](#5-environment-variables-env)).
* `GET /healthz` for liveness/readiness probes.
* `GET /metrics` exposes Prometheus metrics.
* An audit trail is written to `LOC_AUDIT`.
* Logs and static assets are served under `/static` (e.g. `GET /static/log/`). Keep the audit log outside `static/` so it is not publicly served.

---

## 21. Database feature flags (compile‑time)

Database backends are gated behind Cargo features so you can build a lean binary with only what you need.

```toml
[features]
default  = ["mysql", "postgres", "sqlite", "mssql", "mcp"]
mysql    = ["sqlx/mysql", "sqlx/chrono"]
postgres = ["sqlx/postgres", "sqlx/chrono"]
sqlite   = ["sqlx/sqlite", "sqlx/chrono"]
mssql    = ["tiberius/chrono", "bb8"]
mcp      = ["dep:rmcp", ...]   # MCP server, see §18
```

If you disable a backend but set `DB_TYPE` to it at runtime, the app exits with an error (e.g. `mysql feature disabled`).

```bash
# Only MySQL
cargo build --release --no-default-features --features mysql

# MySQL + SQLite
cargo build --release --no-default-features --features "mysql sqlite"

# Everything (default)
cargo build --release

# Build & run in one step
cargo run --release --no-default-features --features mysql
```

Smaller builds compile faster, produce smaller binaries, and remove unused code paths from production.

---

## 22. Multi‑target build script (`build.sh`)

`build.sh` produces per‑database, per‑OS binaries with feature‑gated builds, and optionally signs/notarizes macOS artifacts when Apple credentials are present.

> Use `./build.sh` or `bash build.sh` (not `sh build.sh`) — macOS ships Bash 3.2.

```bash
./build.sh [--db <list>] [--os <list>] [--arch <list>] [--help]
```

* `--db` — `mysql,postgres,sqlite,all` (default `all`).
* `--os` — `macos,windows,linux,all` (default `all`).
* `--arch` — `x86_64,aarch64,all` (filters after OS expansion, default `all`).

OS group expansion:

* `macos` → `x86_64-apple-darwin`, `aarch64-apple-darwin`
* `windows` → `x86_64-pc-windows-gnu`
* `linux` → `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`

Examples:

```bash
./build.sh                                   # all DBs, all OS targets
./build.sh --db mysql                        # MySQL only, all OS
./build.sh --db mysql,sqlite --os macos      # MySQL + SQLite for macOS (both arches)
./build.sh --db postgres --os macos --arch aarch64
./build.sh --db mysql --os windows,linux --arch x86_64
```

Artifacts land in `release/` as `flx-nocode-<driver>-<target>` (Windows adds `.exe`; signed macOS produces `.pkg`). With `--db all` (default) a single combined multi‑driver binary is emitted per target as `flx-nocode-<target>` for installer compatibility.

For each driver the script runs `cargo build --release --target <triple> --no-default-features --features <driver>`. macOS signing/notarization activates when `APPLE_ID`, `APPLE_TEAM_ID`, an app‑specific password, `APPLE_IDENTITY`, `APPLE_IDENTITY_INS`, `PRIMARY_BUNDLE_ID`, and `KEYCHAIN_PROFILE` are set; otherwise it just copies the binary.

---

## 23. Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Exit: `LOC_CONFIG not set` | Missing env var | Set `LOC_CONFIG` to a config profile path. |
| Panic: `Invalid routes.json` / `ROUTES NOT VALID` | Malformed `routes.json` | Validate JSON; ensure at least one route. |
| Panic: `Cannot read entity file` | Route listed but `entity/<route>.json` missing | Create the file or remove the route. |
| Duplicate table error | Two schemas share the same `table` value | Rename one. |
| `401 Unauthorized` | Missing/invalid `Authorization` header | Re‑login and send `Bearer <token>`. |
| Table not found | Table never created | `POST /generate/table/<route>` (needs `auto_generate: true`) or create it manually. |
| `<backend> feature disabled` | `DB_TYPE` points to a backend not compiled in | Rebuild with that feature, or change `DB_TYPE` ([§21](#21-database-feature-flags-compile-time)). |
| Hooks not running | Used `before`/`after` keys | Use `pre_process` / `post_process` with the `SQL:` prefix ([§13](#13-hooks--validation)). |
| Custom id insert fails | `function_endpoint` unreachable / bad response | Endpoint must return 2xx JSON with the configured field; or clear `function_endpoint` to use `MAX(id)+1` ([§8](#8-custom-id-generation-function)). |

---

## 24. Security checklist

### Upgrading from 0.7.0

| Change | What to do |
|--------|------------|
| `details[]` without `update_strategy` is `upsert` | It was `replace`, which gave every line a new id on each save. Clients should send the `id` of existing lines. Lines without `id` are added and the missing ones deleted, as before, but softly where the line table has `deleted_at`: a unique index such as `(po_id, line_no)` then needs `"update_strategy": "replace"` or the `id`s. |
| Trigger mistakes stop the transaction | A failed `{calc:}`, an unknown `{parent.x}` / `{item.x}` and an empty value in a calculation were stored as text, `NULL` or 0. Add a fallback (`{item.qty\|0}`) where empty is meant. |
| `on_delete` loops see the lines | They found none before. Remove workarounds that gave stock back in another way, or it is given back twice. |
| A field set to the same text in another case does not fire a trigger | `shipped` over `SHIPPED` is no change. |
| Access tokens live 15 minutes instead of 24 hours | Clients must renew them with `POST /token/refresh`. To gain time, set `JWT_ACCESS_TTL_SECS=86400`. |
| `rules.json` applies to converter tokens | They were let through everywhere. Add rules for the roles in their `rl` claim, or set `CONVERTER_SKIP_RULES=true`. |
| Writing `flx_users` / `flx_roles` needs an administrator | Name other roles in `USER_ADMIN_ROLES`. |
| `/admin/*` with `REQUIRE_AUTH=false` answers only the machine itself | Turn logins on, or call it locally. |
| `WHITE_LIST_IP` ignores a proxy that forwards for others | `.env.example` no longer lists `127.0.0.1`; check your own `.env`. |
| `oidc` with `link: "email"` needs `email_verified: true` | For Microsoft Entra set `"trust_email": true`. |
| MCP write tools are off | Set `MCP_WRITE_TOOLS_ENABLED=true`. |
| CSV exports write `'` before text that looks like a formula | The import removes it again. |
| An import takes at most 50 000 rows | `IMPORT_MAX_ROWS`. |
| An export that would be incomplete answers `400` | Pass `limit`, or raise `EXPORT_LIMIT_DEFAULT`. |
| An import checks its columns | Fix files with double columns or rows of unequal length. |
| Filters on text columns compare text | `code.eq=12` no longer finds `0012` on MySQL. |
| A decimal of more than about 15 digits is a JSON string | It was a rounded number. Clients should accept both. |
| PostgreSQL and MySQL times show fractions of a second when stored | `2026-01-31T08:00:00.123456Z`. `TIMESTAMPTZ` columns are no longer `null`. |
| MySQL: `DATE`, `SMALLINT`, `MEDIUMINT`, `YEAR` and `JSON` columns show their value | They always read as `null`. `CHAR` with a `_bin` collation is text, no longer base64. |
| A malformed `API:` validation refuses the write | It was skipped. Check `validate_data`. |
| Queued jobs that are refused are set aside at once | They were tried three times. See `GET /admin/queues/write/dead`. |
| Finished jobs leave the Redis stream | `flx_write_queue_len` is the real backlog now, and so is what `WRITE_QUEUE_MAX_LEN` limits. |
| Delivered outbox rows are removed after 30 days | `OUTBOX_KEEP_DAYS=0` keeps them. |
| Dates in document numbers follow `BUSINESS_TIMEZONE` | Set it, e.g. `Asia/Jakarta`. Numbers used UTC; without the setting the zone of the machine counts, as in `today()`. |
| The server does not start without its system tables or without any route | It started and failed later. The database user needs the right to create tables, or create them first. |
| `SIGTERM` takes 5 seconds longer | `SHUTDOWN_DELAY_SECS=0` where no load balancer is used. Raise the grace period of the container to 70 s. |
| An audit row never shows a password hash or token | `***` instead. Rows written before keep what they have. |
| The audit trail is sealed | One small table more, `flx_audit_seals`. Nothing to do; consider `AUDIT_TRAIL_DEFAULT=true`. |
| The lint knows more mistakes | Warnings only: amounts in `float`, foreign keys without an index, states that cannot be reached, stock without a floor. |
| A schedule that was cut short runs again | It was lost. Rows that were done are skipped; an action outside the database may repeat. |

### Upgrading to 0.7.0

0.7.0 changes defaults that were unsafe. Check these before deploying:

| Change | What to do |
|--------|------------|
| MongoDB backend removed | Move to one of the SQL backends first. |
| `TRUST_PROXY_HEADERS` is off by default | Set it, with `TRUSTED_PROXIES`, if the API runs behind a proxy. |
| `route_publics` names open `GET` only | List `methods` for routes that accept anonymous writes. |
| `POST /register` is off by default | Set `ALLOW_REGISTER=true` if you use it. |
| User id `1` and role `flx_roles` are no longer admin | The seeded `admin` user receives the role `admin`; give it to your other administrators. |
| Weak or missing `SECRET_KEY` / `ENCRYPT_KEY` stop the boot | Set real keys. A new `SECRET_KEY` ends all sessions; a new `ENCRYPT_KEY` makes existing encrypted values unreadable. |
| `DELETE` / `PUT` of a missing or soft-deleted record answers `404` | Clients that relied on `200` must accept `404`. |
| Encrypted columns are no longer returned in plaintext by `POST` | Add `decrypt_roles` for the roles that need to read them. |
| Import runs the full `POST` pipeline | Files must satisfy `post.columns`, field rules, unique indexes and `state_machine.initial`; triggers and webhooks now run for each row. `IMPORT_BATCH_SIZE` is gone. |
| Export returns what `GET` returns | `get.where_clause` and `allowed_fields` now apply to files. |
| Lines of a locked document are locked | Set `lock_with_parent: false` on a detail that must stay editable. |
| Deleting a document deletes its `details[]` | `cascade_delete` was documented but did nothing. Set it to `false` where lines must stay. |
| `details[].columns` also applies to `POST` | It limited `PUT` only. Add the columns that clients send when they create a document. |
| `POST` fills `created_at` | Only `created_by_id` was filled. A column with a default, or a value you send, is left alone. |
| Lines are returned with their own `details[]` | One more query per level. |
| Embedded lines follow the child's `get.columns` and `GET` rules | Add columns, or `rules.json` entries, where a client needs more. |
| A foreign key cannot point to a soft-deleted record | Restore the record or choose another. Unchanged references are not checked. |
| All matching `allows` entries of `rules.json` count | Before, only the first entry of a method was read; check entries that were never reached. |
| Trigger `condition.expression` is evaluated | It was ignored before. Check the triggers that have one; a syntax error stops the boot. |
| `{calc:}` uses exact decimals | Results may differ in the last digits from the floating-point ones. |
| Text that is not a number in a numeric column of a detail line answers `400` | It was stored as `NULL`. |
| Errors have one shape | Clients that read `error`, or plain text, must read `message` and `code` ([§25.8](#258-errors)). |
| `cs` = `converter_token` from `CUSTOME_JWT_QUERY` is refused | The value is reserved. |

### Checklist

* Behind a reverse proxy, set `TRUST_PROXY_HEADERS=true` together with `TRUSTED_PROXIES`; otherwise rate limits and the IP whitelist see the proxy's address.
* Use long, random `SECRET_KEY` and `ENCRYPT_KEY`; keep them out of version control.
* Rotate keys periodically (reissue tokens; re‑encrypt data if `ENCRYPT_KEY` changes).
* Grant the database user least privilege.
* Keep the audit log (`LOC_AUDIT`) outside the publicly served `static/` directory.
* Record every entity with `AUDIT_TRAIL_DEFAULT=true`, call `GET /admin/audit/verify` regularly, and ship the seals in the log to another system.
* With several companies in one database, set `TENANT_COLUMN`.
* Terminate TLS at a reverse proxy (nginx / traefik / Caddy).
* In converter‑token mode, always configure signature verification — avoid `CONVERTER_JWT_INSECURE_SKIP_VERIFY=true` in production.
* Validate any externally‑supplied formula inputs.
* MCP: set `MCP_ALLOWED_HOSTS` to your public hostname(s), set `MCP_WRITE_TOOLS_ENABLED=true` only for assistants that shall write, and give AI clients a dedicated low‑privilege user whose `rules.json` rules grant only what they need.

---

## 25. Query language, validation rules & hardening

### 25.1 Startup config lint (`CONFIG_LINT`)

Every entity file is linted before the server binds. Errors (invalid identifiers, unknown columns in `get.columns` / `post.columns` / `order_by` / `parameters`, unknown filter operators, unknown trigger events, `details[]` pointing at a missing table or column, duplicate tables, `state_machine.field` not a column) stop the process with exit code 3. Warnings (unknown JSON keys, empty `get.parameters`, foreign key to a table that is not a route, bare text defaults) are logged only.

| `CONFIG_LINT` | Behaviour |
|---------------|-----------|
| `strict` (default) | errors abort startup |
| `warn` | errors are logged, startup continues |
| `off` | lint skipped |

With `TENANT_COLUMN=company_id` an entity that has this column but no `row_scope` on it is an error, and one without the column a warning. This way no new entity shows the rows of one company to another by mistake.

### 25.2 GET query syntax

All of the following work even when `get.parameters` is empty; filters still require the column to be declared there, and an undeclared filter key returns `400` (see `strict_filters` in [§7](#7-entity-schema-reference)).

| Parameter | Meaning |
|-----------|---------|
| `?<col>.<op>=<v>` | Filter. `op` ∈ `eq` (comma list ⇒ IN; on a text column the whole value counts too, so `PT Maju, Tbk` is found), `ne`/`neq`, `lt`, `lte`, `gt`, `gte`, `in`, `nin`, `between` (`a,b`), `is` (`NULL`/`NOT NULL`), `isnull`, `notnull`, `like`/`ilike` (case-insensitive, `%v%`), `nlike`, `startswith`, `endswith`, `contains` (user `%`/`_` escaped). |
| `?<col>->path.<op>=<v>` | JSON column filter. Declare `col->path.op` or `col->*.op`. Compiles to `->>` (Postgres), `JSON_EXTRACT` (MySQL), `json_extract` (SQLite), `JSON_VALUE` (MSSQL). |
| `?filter=<json>` | Nested boolean groups: `{"or":[{"status.eq":"open"},{"and":[{"qty.gt":5},{"name.like":"a"}]}]}`. Max depth 5, max 50 leaves. Columns must appear in `get.parameters` with any operator. |
| `?fields=a,b` | Client projection, intersected with `get.columns`; primary key always included. |
| `?search=term` | ILIKE on text columns only; numeric columns use `=` when the term is numeric. |
| `?sort=a,-b` | Multi-column sort (allow-listed). |
| `?page=&limit=` | Offset paging (`LIMIT_DEFAULT` / `LIMIT_MAX`). |
| `?after=<cursor>` | Keyset paging. The response header `X-Next-Cursor` carries the cursor for the next page (only when the page is full). The primary key completes every sort order, so rows with equal or empty sort values are neither skipped nor repeated. `page` is ignored when `after` is set. Sort on real columns, not aliases. |
| Values | Bound by the type of the column: on a text column `0012` and `true` are text. |
| `?count=true` | Adds a `COUNT(*)` total (ignores the cursor). |

### 25.3 Column validation rules

Keys live directly on the column object and are checked on `POST`, `PUT`, `PATCH` and detail items. Violations return `400 Invalid field '<col>': <reason>`.

```json
{ "name": "status", "type_data": "varchar(20)", "enum": ["DRAFT", "APPROVED"], "message": "Status tidak dikenal" },
{ "name": "qty",    "type_data": "int", "min": 0, "max": 1000 },
{ "name": "code",   "type_data": "varchar(10)", "pattern": "^[A-Z]{3}-[0-9]+$", "min_length": 5, "max_length": 10 },
{ "name": "email",  "type_data": "varchar(100)", "email": true },
{ "name": "site",   "type_data": "text", "url": true }
```

Related behaviour changes:

* `POST`: a `NOT NULL` column with a `default`, `auto_increment` or `function` is no longer required, and absent columns are omitted from the `INSERT` so database defaults apply. `*` in `post.columns` still forces a field.
* `PUT`/`PATCH`: JSON `null` clears a nullable column; on a `NOT NULL` column it returns 400. An empty form string still means "skip".
* Booleans: JSON `true`/`false` (and `1/0`, `yes/no`) bind natively on `bool`/`boolean` and as `0/1` on `bit`/`tinyint(1)`.
* `PUT` on a missing or soft-deleted id returns `404`.

### 25.4 Field-level authorization (`allowed_fields`)

`rules.json` → `allows[].allowed_fields` is now enforced. For `POST`/`PUT`/`PATCH` any body key outside the list (except `id`) returns `403`. For `GET` the response objects are trimmed to the list; such responses bypass the shared cache. Filtering or sorting by a column outside the list returns `403`, and `?search=` leaves it out, because the matching rows would reveal its value. An empty list means no restriction.

### 25.5 Optimistic locking

If an entity has an integer column named `version`, every `PUT`/`PATCH` increments it and the `UPDATE` is guarded with `AND version = <current>`. Send `If-Match: <version>` (or `version` in the body) to assert the version you read; a mismatch or a concurrent write returns `409 Conflict`. `DELETE` accepts `If-Match` or `?version=` in the same way.

Without a version the last writer wins. `"put": { "require_version": true }` refuses such a request with `428` (`version_required`); recommended for documents that several people edit.

### 25.5b Safe retries (`Idempotency-Key`)

Send `Idempotency-Key: <unique text>` (up to 200 characters) with `POST /<route>`. Repeating the request with the same key returns the first response and creates nothing. The same key with a different body returns `422`. Keys belong to one user and one route, and are kept for `IDEMPOTENCY_TTL_HOURS` (default 24) in `flx_idempotency`. A failed request does not use up its key. Queued creates always carry a key, so a job delivered twice is applied once.

### 25.6 Write queue & cache semantics

* `202 Accepted` is returned only after the job is durably added to a Redis Stream (`XADD`). `WRITE_QUEUE_FAST_ACK` is deprecated and ignored.
* Workers read through a consumer group (`XREADGROUP`) and `XACK` after execution; entries left pending by a crashed process are claimed by another worker after `WRITE_CLAIM_IDLE_MS`. What cannot be applied is set aside: see [Queues on Redis Streams](#queues-on-redis-streams).
* Read-cache operations against Redis are bounded by `REDIS_CACHE_TIMEOUT_MS` (default 100 ms) and the connection reconnects automatically.
* L1 cache capacity is a byte budget (`L1_CACHE_MAX_BYTES`, default 256 MB) and is invalidated per route on writes, together with the routes that read the table: `details[]`, joins, conditions and reports. A database view or a procedure is not followed; name the routes a `patch` procedure changes in `patch.touches`.
* Exports: `EXPORT_LIMIT_DEFAULT`, `EXPORT_LIMIT_MAX`, `EXPORT_CONCURRENCY` (excess requests get `503` + `Retry-After`).

### 25.7 Schema migration (`migrate`)

`generate/table` creates tables but never changes them. `migrate` compares every entity with `auto_generate: true` with the database:

```bash
flx-nocode-api migrate                               # show the plan, change nothing
flx-nocode-api migrate --apply                       # new tables, columns and indexes
flx-nocode-api migrate --apply --allow-destructive   # also type changes, NOT NULL and dropped columns
```

* `POST /admin/migrate` does the same on a running server (admin). It only plans unless `dry_run=false`; `allow_destructive=true` is the second switch. After changing entity files, call `POST /admin/reload` first.
* One replica migrates at a time; the others wait. A statement may take `MIGRATE_TIMEOUT_SECS`. On PostgreSQL it gives up after 15 s if it cannot get the lock on a table, rather than hold up all writes.
* At startup the tables are compared too: see `SCHEMA_DRIFT`.
* Changes that can lose data or fail on existing rows are listed as pending until they are allowed. Read their SQL and take a backup first.
* A new `NOT NULL` column without a default is added as nullable. Fill it, then apply the remaining step.
* SQLite cannot alter a column and does not enforce its type; such differences are not reported there. The type of a primary key is never changed.
* Every applied statement is recorded in `flx_migrations` with time, actor and result. Execution stops at the first failure. Most databases cannot roll back DDL, so earlier statements stay applied.

### 25.8 Errors

Every error, whoever answers it, has this shape:

```json
{ "success": false, "code": "duplicate", "message": "Duplicate value: …", "total_data": 0, "data": null, "request_id": "01J…" }
```

Decide on `code`; `message` is for people and may change. `request_id` finds the details in the server log. The MCP endpoint answers with JSON-RPC errors instead.

| Status | `code` |
|--------|--------|
| 400 | `validation_failed` (a rule of the entity), `bad_request` |
| 401 | `unauthenticated` (log in again), `access_denied` (the token is valid but no rule allows this) |
| 403 | `forbidden` |
| 404 / 405 | `not_found` / `method_not_allowed` |
| 409 | `duplicate`, `version_conflict` (read again and retry) |
| 428 | `version_required` (`put.require_version`) |
| 413 | `payload_too_large` |
| 422 | `reference_invalid`, `idempotency_mismatch`, `unprocessable` |
| 424 | `not_configured` |
| 429 | `rate_limited` |
| 500 | `database_error`, `internal` |
| 503 | `database_busy`, `unavailable` (retry after `Retry-After`) |

---

## 26. Contributing & license

**Contributing**

1. Fork and branch (`feat/<name>`).
2. Make focused commits; keep example configs valid.
3. Run `cargo build` / `cargo test`.
4. Open a PR with a clear description and test notes.

**License** — see [LICENSE](LICENSE) (and [LICENSE-AGPL](LICENSE-AGPL)).

**Credits** — Flexurio Engineering Team. Built with Rust + Actix Web.

---

<div align="center">

### TL;DR

1. Configure `.env` (`DB_TYPE`, URL, `SECRET_KEY`, `ENCRYPT_KEY`, `LOC_CONFIG`).
2. List routes in `routes.json`; add `entity/<route>.json` schemas.
3. Run the binary. 4. *(Optional)* `POST /generate/table/<route>`. 5. `GET /validate/<route>`.
6. Log in, then call the REST endpoints with `Authorization: Bearer <token>`.

Happy building. 🚀

</div>
