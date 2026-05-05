# CLscrape: Distributed Craigslist Monitoring & Alerting Platform

- **Role:** Lead Software Architect
- **Status:** Proprietary / Closed Source
- **Platform:** Linux / macOS (server-deployed, scheduler-driven)

---

## System Overview

CLscrape is a multi-tenant Craigslist monitoring system that performs scheduled, unattended sweeps of every US Craigslist region — roughly 300 cities across all 50 states — looking for new posts matching client-defined query expressions. Matched listings are deduplicated against a MySQL store, packaged into responsive HTML email digests with cached, resized thumbnails, and delivered to client distribution lists on a per-client cron schedule. The platform was built to operate reliably against an aggressively rate-limited target site, behind rotating residential proxies, with a strict per-run wall-clock budget and zero manual intervention.

---

## Tech Stack

| Category | Technologies |
|----------|--------------|
| **Core Language** | Python 3.x |
| **HTTP & Scraping** | `requests`, `urllib3` (pooled adapters + retry strategy), `BeautifulSoup4`, `craigslistscraper` |
| **Proxy Infrastructure** | BrightData SmartProxy (residential rotating IPs), `dnspython` for fallback resolution |
| **Concurrency** | `concurrent.futures.ThreadPoolExecutor`, `threading`, producer/consumer queues |
| **Data Layer** | MySQL with `mysql-connector-python` connection pooling; in-process dedup set; MD5-keyed disk cache |
| **Email Templating** | MJML (Node.js CLI, invoked via subprocess), `Pillow` for image normalization |
| **Configuration** | `PyYAML` (hierarchical client/common merge), `python-dotenv` |
| **Scheduling** | APScheduler (cron triggers, coalescing, misfire grace, subprocess timeout) |
| **Logging & Observability** | Loguru (structured, midnight-rotated, color-coded) |
| **Delivery** | `smtplib` (multi-tenant SMTP), `ftplib` (concurrent batched upload) |

---

## Key Challenges Solved

### Proxy Rate-Limit Resilience with Multi-Tier Failover
Craigslist aggressively throttles automated traffic, and even residential proxy pools intermittently surface IPs that are already blocked. A naive retry loop wastes the entire run window on a single bad IP. The platform layers several independent defenses:
- **Dual proxy entry points** — primary uses the proxy provider's hostname; a parallel fallback uses a pre-resolved IP, eliminating DNS-related failures and giving the system a second routing path when one stalls.
- **TTL-based IP blacklist** — bad IPs are quarantined in an in-memory set, automatically evicted by a daemon thread after a 15-minute cool-down so the proxy pool can recover without permanent avoidance.
- **Per-city proxy alternation** with detection of consecutive same-IP assignments, forcing fresh rotation when the upstream pool stops cycling.
- **Circuit breaker** — three consecutive city failures triggers a 10-second pause rather than continued hammering, then resumes on first success.
- **Moderate exponential backoff** (`2 × 1.5^attempt + jitter`) — short enough to retry inside the run budget, long enough to actually let rate limits reset, with jitter to prevent thundering-herd retries across workers.

### Adaptive Concurrency for Heterogeneous Workloads
Each city returns anywhere from zero to fifty matching ads, and a fixed concurrency model is wrong in both directions: spawning a thread pool for two ads is pure overhead, while sequential fetches across fifty ads blow the wall-clock budget. The scraper inspects each city's result count and dispatches dynamically:
- **Threshold-based strategy selection** — under five ads runs sequentially with per-post retry; over five spins up a bounded `ThreadPoolExecutor` (max 3 workers) with staggered submission to avoid thundering-herd connection bursts.
- **Mixed-proxy worker pools** — a fraction of parallel workers are deliberately routed through the fallback proxy to spread load across both upstream paths.
- **Two-phase recovery** — failures from a parallel batch are not abandoned; they are re-attempted serially with freshly rotated proxies, capped to prevent retry amplification.
- **Hard runtime ceiling** — a 75-minute wall-clock guard halts the sweep gracefully rather than letting a slow run cascade into the next scheduled job.

### Multi-Layer Caching for Hot-Path Optimization
The scraper touches every city on every run. Three independent caches collapse what would otherwise be an O(n) external dependency on each layer down to O(1) hot-path lookups:
- **DNS cache** with a 5-minute TTL and dual resolution (`socket.gethostbyname` first, `dnspython` with hardcoded reliable nameservers as fallback) — collapses ~300 proxy DNS lookups per run into a handful.
- **In-process post-ID set** preloaded from the database at startup, making per-post deduplication an O(1) set membership test instead of a per-ad SQL round trip; the database remains the persistent source of truth, with cache misses lazily populating both layers.
- **MD5-keyed image disk cache** with persisted JSON metadata, ensuring the same Craigslist thumbnail is never re-downloaded across reports even when it appears in unrelated client digests.
- **Thread-safe mutation** throughout — every cache uses fine-grained locks so that parallel workers can read and update without corrupting shared state.

### Concurrent Image Pipeline with Cache Coherence
Generating a single report can require fetching, resizing, and FTP-uploading 100+ thumbnails. A naive sequential pipeline takes minutes; naive full parallelism exhausts FTP sessions and risks OOM from in-memory buffering. The solution is a producer/consumer pipeline with explicit backpressure:
- **8-worker download/resize stage** feeds a bounded queue; **3 upload workers** consume in batches of up to 5, overlapping I/O on both ends and keeping memory footprint bounded.
- **Periodic FTP session refresh** — connections are recycled every four upload batches to head off server-side idle timeouts mid-run.
- **Per-file retry with reconnection** on transient FTP failures, with graceful placeholder substitution if a Craigslist image cannot be retrieved at all (so the report still ships).
- **Pillow-based normalization** — every image is resized to a consistent 200px max width with aspect ratio preserved, then renamed to strip Craigslist's dimension suffixes so cached versions match across runs.

### Multi-Tenant Configuration with Hierarchical Override
The platform serves multiple clients from a single deployment, each with distinct query terms, recipient lists, friendly names, and timezone preferences — but with shared SMTP, FTP, proxy, and admin defaults. Configuration is intentionally declarative:
- **Two-level YAML schema** — a `common` block defines defaults; each client block can override any field. A merge function walks both layers, including nested dicts (e.g., `email_params`), so a client can override a single recipient field without restating the entire SMTP block.
- **Defaulted optional fields** — missing `client_friendly`, `query_terms`, or `timezone` resolve to sensible fallbacks rather than crashing the run.
- **Fatal-error rerouting** — error reports flagged `_fatal` are automatically redirected from the client distribution list to the admin contact, so failure notifications never accidentally leak to end users.
- **Schedule-driven dispatch** — a separate scheduler YAML defines cron triggers per (client, action) pair, with offset-date support (e.g., `hours: -24` for "yesterday's posts"), coalescing for missed runs, and a 5-minute misfire grace window.

### Restart-Safe, Observable Operations
The scraper is designed to be killed and restarted at any time without losing state or producing duplicates:
- **Stateless scraping core** — proxy rotation, IP blacklisting, DNS caching, and session pooling all live in process memory and are deliberately discarded on restart, preventing stale state from poisoning a new run.
- **Authoritative database dedup** — the post-ID cache rebuilds from MySQL on every startup, so a crashed mid-run never causes duplicate inserts.
- **Idempotent report timestamps** — `last_report` updates use `INSERT ... ON DUPLICATE KEY UPDATE`, so re-running a report job is safe.
- **Per-run structured logs** with midnight rotation, success-rate metrics per state, and explicit warnings when blacklists grow or success rates degrade — the operator can diagnose a stalled run from the log alone, without correlating across systems.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                  CLI & SCHEDULING LAYER                             │
│  ┌─────────────┐  ┌─────────────────┐  ┌───────────────────────┐    │
│  │  CLI Entry  │  │   APScheduler   │  │  YAML Config Loader   │    │
│  │  (argparse) │  │ (cron triggers) │  │   + Hierarchical      │    │
│  │             │  │  + subprocess   │  │     Merge Engine      │    │
│  │             │  │     timeout     │  │                       │    │
│  └─────────────┘  └─────────────────┘  └───────────────────────┘    │
└─────────────────────────────────┬───────────────────────────────────┘
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     SCRAPING & ROUTING LAYER                        │
│  ┌──────────────────┐  ┌────────────────────┐  ┌────────────────┐   │
│  │  Proxy Manager   │  │  Session Pool      │  │  DNS Cache     │   │
│  │  • Dual entry    │  │  • Thread-safe     │  │  • TTL evict   │   │
│  │  • IP blacklist  │  │  • Per-thread      │  │  • Dual lookup │   │
│  │  • Rotation      │  │    attachment      │  │                │   │
│  │  • Circuit break │  │  • atexit cleanup  │  │                │   │
│  └──────────────────┘  └────────────────────┘  └────────────────┘   │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │              Adaptive Concurrency Dispatcher                 │   │
│  │  ┌──────────────────────┐  ┌──────────────────────────────┐  │   │
│  │  │  Sequential Fetcher  │  │   Parallel Fetcher (≤3)      │  │   │
│  │  │  (≤5 ads / city)     │  │   • Staggered submit         │  │   │
│  │  │                      │  │   • Mixed-proxy workers      │  │   │
│  │  │                      │  │   • Sequential retry phase   │  │   │
│  │  └──────────────────────┘  └──────────────────────────────┘  │   │
│  └──────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────┬───────────────────────────────────┘
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                       PERSISTENCE LAYER                             │
│  ┌────────────────────┐  ┌─────────────────┐  ┌─────────────────┐   │
│  │  In-Process Dedup  │  │  MySQL Pool     │  │  Last-Report    │   │
│  │  (O(1) post-ID set)│  │  (preloaded     │  │  Timestamps     │   │
│  │                    │  │   on startup)   │  │  (per-client)   │   │
│  └────────────────────┘  └─────────────────┘  └─────────────────┘   │
└─────────────────────────────────┬───────────────────────────────────┘
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  REPORT GENERATION LAYER                            │
│  ┌────────────────────┐  ┌─────────────────────────────────────┐    │
│  │  Date-Filtered     │  │   MJML Builder                      │    │
│  │  Post Query        │─▶│   • State index + grouped listings  │    │
│  │  (since last run)  │  │   • Query term highlighting         │    │
│  │                    │  │   • Node CLI subprocess → HTML      │    │
│  └────────────────────┘  └──────────────────┬──────────────────┘    │
│  ┌──────────────────────────────────────────▼───────────────────┐   │
│  │              Image Pipeline (Producer / Consumer)            │   │
│  │  ┌──────────────┐    ┌──────────┐    ┌─────────────────┐     │   │
│  │  │  Download +  │───▶│  Bounded │───▶│  FTP Upload x3  │     │   │
│  │  │  Resize x8   │    │   Queue  │    │  (batched x5,   │     │   │
│  │  │  + MD5 Cache │    │          │    │   periodic      │     │   │
│  │  │              │    │          │    │   reconnect)    │     │   │
│  │  └──────────────┘    └──────────┘    └─────────────────┘     │   │
│  └──────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────┬───────────────────────────────────┘
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                       DELIVERY & OBSERVABILITY                      │
│  ┌──────────────────┐  ┌─────────────────┐  ┌────────────────────┐  │
│  │  Multi-Tenant    │  │  Loguru         │  │  Per-State Success │  │
│  │  SMTP            │  │  (rotated,      │  │  Rate Telemetry    │  │
│  │  • Inline / attach│  │   structured)  │  │  + Blacklist Stats │  │
│  │  • Fatal-route   │  │                 │  │                    │  │
│  └──────────────────┘  └─────────────────┘  └────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

### Data Flow

1. **Trigger**: APScheduler fires a cron job and spawns the CLI as a subprocess with a hard wall-clock timeout, isolating each run from the scheduler process.
2. **Configuration Resolution**: The hierarchical YAML merger composes the effective per-client config — query terms, recipients, SMTP, FTP, timezone — falling back through client-specific → common → built-in defaults.
3. **Search Bootstrap**: The dedup set is preloaded from MySQL, the proxy DNS is warmed into the cache, file descriptor limits are raised, and session/proxy pools are initialized.
4. **City Sweep**: Cities are walked state by state. For each city the proxy manager hands out a routed session, the scraper attempts up to three retries with backoff, and the adaptive dispatcher chooses sequential or parallel post fetching based on result count.
5. **Persistence**: Each fetched post is checked against the in-process dedup set (O(1)); cache misses fall back to a database existence check; new posts are inserted with HTML entities unescaped and the dedup cache updated.
6. **Report Generation**: A separate run path (or the same job with `-r`) queries posts since the last report timestamp, generates MJML, invokes the Node MJML CLI to produce responsive HTML, and orchestrates the concurrent image download/upload pipeline.
7. **Delivery**: The compiled HTML is dispatched via the per-client SMTP configuration, with fatal-error reports automatically rerouted to the admin contact rather than the client distribution list.
8. **Bookkeeping**: The `last_report` timestamp is upserted, sessions and connections are flushed via `atexit` handlers, and structured logs are rotated at midnight.

---

## Design Principles

- **Stateless Where It Counts**: All transient operational state (proxy rotation, IP blacklist, DNS cache, session pool) lives in process memory and is intentionally discarded on restart. The database is the only durable store, so a crashed run is always safe to resume.
- **Bounded Everything**: Every concurrent stage is bounded — worker counts, queue depth, retry attempts, run duration, FTP batch size. Backpressure is explicit, not emergent.
- **Fail-Soft on Peripherals**: Image download failures degrade to a placeholder; FTP timeouts trigger reconnection rather than abort; SMTP failures log and return without raising. The core dataset is preserved even when delivery surfaces fail.
- **Observable by Default**: Structured Loguru output, per-state success-rate telemetry, and explicit warnings on blacklist growth let an operator diagnose a degraded run from the log alone — no metrics platform required.
- **Configuration as a First-Class Citizen**: Multi-tenancy, scheduling, query definitions, and delivery routing are all expressed declaratively in YAML. Onboarding a new client is a config diff, not a code change.
- **Respect the Target**: Backoff schedules, jitter, circuit breaking, and inter-city pacing are tuned to avoid antagonizing the upstream rate limiter — the scraper is designed to coexist with Craigslist's defenses, not to defeat them.

---

*Note: This repository serves as an architectural overview. The source code is proprietary and not publicly available.*
