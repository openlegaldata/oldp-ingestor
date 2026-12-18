# Politeness and rate limiting

The RIS API enforces a rate limit of **600 requests per minute** per client IP.
The ingestor implements several mechanisms to stay well within this limit and
behave as a good API citizen.

## Request pacing

Every HTTP request is preceded by a configurable delay (default **0.2 seconds**,
i.e. max ~300 req/min — 50 % of the rate limit).  This can be overridden via
`--request-delay`:

```bash
# Slower pacing for shared environments
oldp-ingestor cases --provider ris --request-delay 0.5
```

## User-Agent

Every outbound request — both to upstream providers and to the OLDP API —
carries a `User-Agent` that identifies *your* deployment, not a generic
`oldp-ingestor` string. You **must** provide a name and a contact (URL or
email) for any subcommand that touches the network (`info`, `laws`, `cases`,
`replay`); the ingestor refuses to start otherwise.

```bash
oldp-ingestor \
  --user-agent-name acme-research-bot \
  --user-agent-contact https://acme.example/bot \
  cases --provider ris

# or via environment (recommended for cron / .env files):
export OLDP_USER_AGENT_NAME=acme-research-bot
export OLDP_USER_AGENT_CONTACT=ops@acme.example   # email also accepted
```

The header is assembled as:

```
<name> (<contact>; via oldp-ingestor/<pkg-version>[+<git-short-sha>])
```

For example:

```
acme-research-bot (https://acme.example/bot; via oldp-ingestor/0.1.4+a1b2c3d)
```

The contact must be a `http(s)://` URL or contain an `@` and a dotted host;
junk strings are rejected at startup so providers always get a way to reach
you about traffic. `status` and `analyze-courts` don't hit the network and
don't require either value.

## Retry with backoff

When the API returns `429 Too Many Requests` or `503 Service Unavailable`, or
when a `ConnectionError` occurs, the ingestor retries up to **5 times** with
exponential backoff:

| Attempt | Default delay |
|---------|---------------|
| 1       | 1 s           |
| 2       | 2 s           |
| 3       | 4 s           |
| 4       | 8 s           |
| 5       | 16 s          |

If the response includes a `Retry-After` header, its value is used instead of
the exponential backoff (with a minimum of 1 second).

## Error handling

- **Rate-limited responses** (429, 503) are retried automatically.
- **Connection errors** are retried with the same backoff.
- **Other HTTP errors** (4xx, 5xx) are raised immediately — the provider or CLI
  handles them (skip and log).
- **Failed HTML fetches** for individual cases cause the case to be skipped, not
  the entire run. RIS case law counts each one as a source error, so a run in
  which every text download fails ends `partial` instead of `ok` with 0 cases.
- **Failed detail fetches** cause the case to be ingested without an abstract.

## Circuit breaker

When a host fails `--max-consecutive-failures` calls in a row (default 5;
each call already retried 5 times), the client raises `BlockedHostError`.
From then on, every request to that host fails at once with
`BlockedHostError`, without being sent, for the rest of the process. This
holds even when a provider catches the first error to skip one document:
a host that stopped answering (e.g. a block on the source's side) gets no
further retries from this run. Other hosts are unaffected. A provider that
catches `requests.RequestException` per document must re-raise
`BlockedHostError` so the run ends (`rii` does). The run then reports
`status: error`, and the result file still counts the cases it posted
before the abort.

## Per-document retry tracking

Some upstreams hand us individual documents that are permanently corrupt
(truncated XML, missing PDFs, deleted-but-still-listed entries). Without state,
every cron run re-discovers the same broken doc, fails to parse it, logs a
warning, and tries again next run forever — masking "gone" as recurring noise
and wasting upstream requests.

The `FailureTracker` (`providers/failure_tracker.py`) persists a per-provider
JSON file mapping a stable `doc_id` (e.g. BY's document ID, EU's CELEX,
NRW's case URL) to attempt count + last error. After `max_retries` consecutive
failures, the tracker's `should_skip(doc_id)` returns `True` and the provider
short-circuits before re-fetching. A successful parse of the same doc in any
later run clears the entry (so a transient upstream regression auto-heals).

### Enable

```bash
oldp-ingestor --state-dir /var/lib/oldp/state cases --provider by
# or env vars:
export OLDP_STATE_DIR=/var/lib/oldp/state
export OLDP_MAX_DOC_RETRIES=5  # default
```

When `--state-dir` is unset (the default), the tracker is a no-op — providers
behave exactly as before.

### What is and isn't counted

Network errors, HTTP 5xx, and known-transient signals (EUR-Lex `202 Accepted`,
WAF challenge pages) are **not** counted toward the retry budget. Only structural
failures — XML/HTML parse errors, missing required fields, content shorter than
the minimum threshold — increment the counter, because those are the failure
modes that won't fix themselves on the next run.

### State files

```
<state-dir>/
  failures_by.json
  failures_rii.json
  failures_eu.json
  ...
```

Each file is a flat JSON object keyed by `doc_id`. Wiping a file resets all
retry counters for that provider.

### Wired-in providers

`by`, `rii`, `nrw`, `ns`, `eu`, `sn-ovg`, `sn-verfgh`. Other providers inherit
the no-op default and can be wired in with the same three-call pattern:
`should_skip()` before fetch, `record_failure()` on permanent parse error,
`record_success()` on successful parse.

## Skipping documents OLDP already has

A provider with a long lookback lists the same decisions on every run. When
the listing carries the text, that is cheap: the existing case comes back as
409. When each decision needs its own download (a PDF), every run fetches the
whole window again. A portal that rate-limits bursts then answers part of it
with 403.

The `DeliveredSet` (`providers/delivered.py`) records, per provider, the
`source_url` of every case the API created (201) or already had (409). The CLI
writes the records, so a case whose post failed is not recorded and is tried
again next run. A provider opts in with `TRACK_DELIVERED = True` and checks
`self.delivered.is_known(url)` before downloading. It uses the same `--state-dir`
(`OLDP_STATE_DIR`) as the `FailureTracker`, which writes
`<state-dir>/delivered_<provider>.json`. Without a state dir it is a no-op.

Wired in: `sn-ovg` (one PDF per decision), `juris-*` (one Playwright
page load per decision) and `rii` (one ZIP per decision). Deleting the file makes the next run fetch the
whole window once and record it again.

### Counting what a provider skips

A document a provider skips itself never reaches the CLI, so it is not in
`created` or `skipped`. The run reports such documents separately in the
result file, in the `scripts/ingest.sh` history line and in the summary log:

| Field | Meaning | Counted by |
|---|---|---|
| `skipped` | posted, OLDP answered 409 | CLI |
| `skipped_known` | not fetched, already in OLDP | `DeliveredSet.is_known()` |
| `skipped_failing` | not fetched, failed to parse on `--max-doc-retries` runs | `FailureTracker.should_skip()` |

Both counters count each document once per run. `scripts/anomaly-detect.py`
treats all of them as found, so a run that only re-saw known documents is a
quiet day, not a `ZERO` anomaly. Before this (0.1.20 to 0.1.21) every juris
day without new decisions raised `ZERO`. `skipped_known` and
`skipped_failing` stay out of `skipped` on purpose: `ingest.sh` (and
wrapper scripts built on its result file) compare `created + skipped` with
`INGEST_LIMIT` to tell whether the run hit `--limit`, and the provider-side
skips don't count toward the limit.

A provider that skips documents some other way must count them the same
way, or its quiet days alert.

## Cron operation

For production use, wrap the ingestor in a cron-friendly script that tracks
the last successful run date:

```bash
# See dev-deployment/ingest-ris-cases.sh
0 3 * * * /path/to/dev-deployment/ingest-ris-cases.sh >> /var/log/ingest-cases.log 2>&1
```

This ensures only **new decisions** are fetched on each run (typically a handful
per day), keeping request volume minimal.
