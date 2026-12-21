# oldp-ingestor

CLI tool that fetches German legal data (laws and court decisions) from external
sources and pushes them into an OLDP instance via its REST API.

## Quick reference

```bash
make install          # install into venv
make test             # run tests (100 tests, target coverage >= 90%)
make test-cov         # run with coverage report
make lint             # ruff check
make format           # ruff format
```

## Project layout

```
src/oldp_ingestor/
├── settings.py               # env config: OLDP_API_URL, OLDP_API_TOKEN, OLDP_API_HTTP_AUTH
├── client.py                 # OLDPClient — authenticated HTTP client for OLDP REST API
├── cli.py                    # argparse CLI: info, laws, cases, status subcommands
├── results.py                # result file writing and status dashboard
├── court_analysis.py         # court gap analysis from logs
├── coverage.py               # source vs. OLDP counts (OldpCaseCounter, measure)
├── cli_coverage.py           # `coverage` subcommand
├── cli_lookup.py             # `lookup` subcommands (providers, search, fetch, ingest, batch)
├── lookup_batch.py           # worklist loop behind `lookup batch` (routing, state, selection)
├── providers/
│   ├── base.py               # Provider → LawProvider, CaseProvider (abstract bases)
│   ├── http_client.py        # HttpBaseClient — session, retry, pacing
│   ├── scraper_common.py     # ScraperBaseClient — HTML scraping helpers
│   ├── playwright_client.py  # PlaywrightBaseClient — browser automation
│   ├── de/                   # German providers
│   │   ├── ris_common.py     # RISBaseClient, extract_body, constants (shared HTTP)
│   │   ├── ris.py            # RISProvider(RISBaseClient, LawProvider) — legislation
│   │   ├── ris_cases.py      # RISCaseProvider(RISBaseClient, CaseProvider) — case law
│   │   ├── rii.py            # RiiCaseProvider — federal courts (rechtsprechung-im-internet.de)
│   │   ├── by.py             # ByCaseProvider — Bayern (gesetze-bayern.de)
│   │   ├── nrw.py            # NrwCaseProvider — NRW (NRWE database)
│   │   ├── ns.py             # NsCaseProvider — Niedersachsen (NI-VORIS)
│   │   ├── eu.py             # EuCaseProvider — EU courts (EUR-Lex)
│   │   ├── hb.py             # BremenCaseProvider — Bremen (5 SixCMS portals + PDF)
│   │   ├── sn_ovg.py         # SnOvgCaseProvider — Sachsen OVG Bautzen (answers.php + PDF)
│   │   ├── sn.py             # SnCaseProvider — Sachsen ESAMOSplus (Playwright + PDF)
│   │   ├── sn_verfgh.py      # SnVerfghCaseProvider — Sachsen VerfGH (AJAX + PDF)
│   │   └── juris.py          # JurisCaseProvider + 10 state variants (juris-hosted portals)
│   └── dummy/                # Dummy providers (test/dev, not country-specific)
│       ├── dummy_laws.py     # DummyLawProvider (laws from Django fixture JSON)
│       └── dummy_cases.py    # DummyCaseProvider (cases from Django fixture JSON)
└── sinks/
    ├── base.py               # Sink ABC — write_law_book(), write_law(), write_case()
    ├── api.py                # ApiSink — wraps OLDPClient, delegates to .post()
    └── json_file.py          # JSONFileSink — writes JSON files to directory tree

tests/
├── test_providers.py          # provider unit tests (largest test file)
├── test_cli.py                # CLI integration tests
├── test_client.py             # OLDPClient tests
├── test_sinks.py              # sink unit tests

docs/
├── architecture.md            # class hierarchy, data flow, file layout
├── sinks.md                   # sink concept, CLI examples, custom sinks
├── politeness.md              # rate limiting, retry, User-Agent, cron
└── providers/
    ├── de/                    # German provider docs
    │   ├── ris.md             # RIS API endpoints, field mappings, request volumes
    │   ├── rii.md             # RII federal courts (rechtsprechung-im-internet.de)
    │   ├── by.md              # Bayern (gesetze-bayern.de)
    │   ├── nrw.md             # NRW (NRWE database)
    │   ├── ns.md              # Niedersachsen (NI-VORIS)
    │   ├── eu.md              # EUR-Lex (EU courts)
    │   ├── hb.md              # Bremen (5 SixCMS portals + PDF)
    │   ├── sn_ovg.md          # Sachsen OVG Bautzen (answers.php + PDF)
    │   ├── sn.md              # Sachsen ESAMOSplus (Playwright + PDF)
    │   ├── sn_verfgh.md       # Sachsen VerfGH (AJAX + PDF)
    │   └── juris.md           # Juris state portals (10 variants, Playwright)
    └── dummy/
        └── dummy.md           # Dummy providers (test/dev fixture JSON)
```

## Provider class hierarchy

```
Provider                          (base.py — common root)
├── LawProvider                   get_law_books() -> list[dict], get_laws(code, date) -> list[dict]
│   ├── DummyLawProvider           loads from Django fixture JSON
│   └── RISProvider               fetches legislation from RIS API
└── CaseProvider                  get_cases() -> list[dict]
    ├── DummyCaseProvider          loads from Django fixture JSON
    ├── RISCaseProvider            fetches federal case law from RIS API
    ├── RiiCaseProvider            federal courts via rechtsprechung-im-internet.de
    ├── ByCaseProvider             Bavarian courts via gesetze-bayern.de
    ├── NrwCaseProvider            NRW courts via NRWE database
    ├── NsCaseProvider             Lower Saxony via NI-VORIS
    ├── EuCaseProvider             EU courts via EUR-Lex
    ├── BremenCaseProvider         Bremen (5 SixCMS court portals + PDF)
    ├── SnOvgCaseProvider          Sachsen OVG Bautzen (PHP site + PDF)
    ├── SnCaseProvider             Sachsen ESAMOSplus ordinary courts (Playwright + PDF)
    ├── SnVerfghCaseProvider       Sachsen VerfGH constitutional court (AJAX + PDF)
    └── JurisCaseProvider          juris-hosted state portals (BB, BW, HE, HH, MV, RLP, SA, SH, SL, TH)

HttpBaseClient                    (providers/http_client.py — session, retry, pacing)
├── RISBaseClient                 (providers/de/ris_common.py) RIS API base URL pre-configured
│   ├── RISProvider(RISBaseClient, LawProvider)
│   └── RISCaseProvider(RISBaseClient, CaseProvider)
├── ScraperBaseClient             (providers/scraper_common.py) HTML scraping helpers
│   ├── RiiCaseProvider, ByCaseProvider, NrwCaseProvider, NsCaseProvider, EuCaseProvider
│   ├── BremenCaseProvider, SnOvgCaseProvider, SnVerfghCaseProvider
└── PlaywrightBaseClient          (providers/playwright_client.py) browser-based scraping
    ├── JurisCaseProvider + 10 state variants
    └── SnCaseProvider
```

## Sink class hierarchy

```
Sink                              (sinks/base.py — ABC)
├── ApiSink                       wraps OLDPClient, delegates to .post()
└── JSONFileSink                  writes JSON files to directory tree
```

Sinks are the write-side counterpart of providers. The CLI uses `--sink` to
select the output target (`api` default, `json-file` for local export).

## RIS API

- **Base URL**: `https://testphase.rechtsinformationen.bund.de` (trial/test-phase)
- **Auth**: None required
- **Rate limit**: 600 req/min per IP. Ingestor uses 0.2s delay (~300 req/min)

### Key endpoints

| Endpoint | Returns |
|---|---|
| `GET /v1/legislation?size=300&pageIndex=0` | Hydra collection of legislation (paginated) |
| `GET /v1/legislation/eli/...` | Expression detail (articles + encoding URLs) |
| `GET /v1/rechtsprechung?size=300&pageIndex=0` | Hydra collection of case law (paginated) |
| `GET /v1/rechtsprechung/{documentNumber}` | Case detail (abstract fields, German names) |
| `GET /v1/rechtsprechung/{documentNumber}/{documentNumber}.html` | Full HTML decision text (path from the item's `encoding[].contentUrl`; the old `/{documentNumber}.html` is 404 since 2026-12) |
| `GET /v1/rechtsprechung/courts` | **Plain JSON list** (NOT hydra) of `{id, label, count}` |

The former `/v1/case-law…` paths return **410 Gone** since 2026-10 (renamed
to `/v1/rechtsprechung…`). Full spec: `GET /openapi.json`.

### Gotcha: courts endpoint

The `/v1/rechtsprechung/courts` endpoint returns a **plain JSON list**, not a hydra
collection. Each item has `id` (court code) and `label` (full name), not
`courtCode`/`courtLabel`. This differs from all other RIS endpoints.

### Pagination

- Uses `size` (1-300) and `pageIndex` (0-indexed)
- Check `view.next` to determine if more pages exist
- Do NOT use `len(members) < MAX_PAGE_SIZE` as a stop condition for cases —
  the API can return fewer items than page size even when more pages exist

### Query parameters

**Legislation**: `searchTerm`, `dateFrom`, `dateTo`, `sort`
**Case law**: `court`, `dateFrom`, `dateTo` (honoured server-side; formerly
`courtType`, `decisionDateFrom`, `decisionDateTo`)

## Field mappings (RIS to OLDP)

### Laws

| RIS | OLDP | Notes |
|---|---|---|
| `abbreviation` | `code` | Law book code (e.g. BGB) |
| `name` | `title` | Full title |
| `exampleOfWork.legislationDate` | `revision_date` | Consolidation date (list item is the expression; its `@id` is the detail URL) |
| Article `name` / `headline` | `section`, `title` | Legacy combined `name` parsed via `_parse_article_name()` |
| Article HTML body | `content` | `<body>` extracted |
| Article `eId` | `slug` | Slugified |

### Cases

| RIS | OLDP | Notes |
|---|---|---|
| `courtName` | `court_name` | `_RIS_COURT_LABEL_OVERRIDES` (bare codes → canonical names), else `/v1/rechtsprechung/courts` label |
| `fileNumbers[0]` | `file_number` | First element of array |
| `decisionDate` | `date` | ISO 8601 |
| HTML body | `content` | `<body>` extracted from `.html` endpoint |
| `documentType` | `type` | Optional |
| `ecli` | `ecli` | Optional |
| `headline` | `title` | Optional |
| `leitsatz` / `orientierungssatz` / `sonstigerOrientierungssatz` / `tenor` | `abstract` | First non-empty wins (legacy English names as fallback), truncated to 50000 chars |

## Politeness and retry

- **User-Agent**: assembled per-deployment as `<name> (<contact>; via oldp-ingestor/<ver>[+<sha>])`.
  Network subcommands (`info`, `laws`, `cases`, `replay`, `lookup`, `coverage`) require
  `--user-agent-name` / `--user-agent-contact` (env `OLDP_USER_AGENT_NAME` /
  `OLDP_USER_AGENT_CONTACT`); contact must be a URL or email. Applied to both
  provider requests and the OLDP API client. `status`/`analyze-courts` exempt.
- **Request pacing**: 0.2s between requests (configurable via `--request-delay`)
- **Retry**: 429 and 503 trigger exponential backoff (1s, 2s, 4s, 8s, 16s)
- **Retry-After**: header respected when present (minimum 1s)
- **ConnectionError**: retried with same backoff schedule
- **Other HTTP errors**: raised immediately (not retried)
- **Circuit breaker**: after `--max-consecutive-failures` (5) fully-failed calls to a
  host, `BlockedHostError`; later requests to that host fail at once without being
  sent. Providers that catch `RequestException` per document must re-raise it.

## CLI error handling

- **409 Conflict** from OLDP: logged as "already exists", skipped
- **Other HTTP errors** (e.g. court_not_found 400): logged with detail, case saved to `results/failed_<provider>.json`
- **Failed cases saved**: When `--results-dir` is set and cases fail at the API POST step, they are saved to a JSON file for later replay via `oldp-ingestor replay --input results/failed_<provider>.json`
- **Failed HTML fetch** for individual cases: case skipped (RIS counts it as a source error → `partial`)
- **Failed detail fetch**: case ingested without abstract
- **Source errors**: a provider that could not list/fetch its upstream at all
  (e.g. search endpoint 500, juris SPA timeout after all retries) reports it via
  `record_source_error()`; the run's `errors` count includes it → status `partial`
- **Field sanitisation**: titles/sections truncated to API max lengths, `None` values removed

## Testing notes

- All tests use `monkeypatch` to mock HTTP calls — no network access in tests
- Test coverage is 98% (target was 90%)
- `-v` flag must come BEFORE the subcommand: `oldp-ingestor -v cases ...`
- Dummy providers load from Django fixture JSON format

## Cron operation

Both RIS providers support `--date-from` / `--date-to` for incremental fetching.
Wrapper scripts track the last successful run date in a state file:

| Script | Provider | State file |
|---|---|---|
| `dev-deployment/ingest-ris.sh` | `laws --provider ris` | `.ris-ingest-last-run` |
| `dev-deployment/ingest-ris-cases.sh` | `cases --provider ris` | `.ris-ingest-cases-last-run` |

## Production operations

### Result files and monitoring

The CLI writes JSON result files when `--results-dir` is set (or `OLDP_RESULTS_DIR` env):

```bash
oldp-ingestor --results-dir results cases --provider rii
# writes results/cases_rii.json
```

Result files contain: provider, command, timestamps, duration, status, and the counts
created, skipped (409), invalid, skipped_known (DeliveredSet), skipped_failing
(FailureTracker) and errors. `scripts/ingest.sh` writes created, skipped, skipped_known,
skipped_failing, errors, status and exit code to `ingestion-history.jsonl`, which
`scripts/anomaly-detect.py` reads.

Status values: `ok` (no errors), `partial` (some errors, run completed), `error` (crash).

Exit codes: 0=ok, 1=partial failure, 2=crash.

### Status dashboard

```bash
oldp-ingestor status --results-dir results          # table view
oldp-ingestor status --results-dir results --json   # JSON output
oldp-ingestor status --results-dir results --stale-hours 72
```

Shows all 15 providers with last run time, duration, status, counts, and staleness flag.
Exit code 0 if all healthy, 1 if any stale/failed/never-run.

### Deployment scripts (dev-deployment/)

| Script | Purpose |
|---|---|
| `ingest.sh <cmd> <provider> [args]` | Run one provider with state tracking + result writing |
| `ingest-all.sh [args]` | Run all 15 providers sequentially, report failures |
| `ingest-ris.sh` | Legacy: RIS laws only |
| `ingest-ris-cases.sh` | Legacy: RIS cases only |
| `crontab.example` | Suggested cron schedule (daily HTTP + weekly Playwright) |

### Makefile targets (dev-deployment/)

```bash
make status                        # status dashboard
make ingest CMD=cases PROV=rii     # run single provider
make ingest-all                    # run all providers
```

## Coverage (source totals vs. OLDP)

`oldp-ingestor coverage --provider <name|all> [--court BGH,BAG] [--group-by year|month|none]`
compares `CaseProvider.count_cases(date_from, date_to)` (an upstream hit
counter or API total, never document fetches) with the public OLDP cases API
for the provider's `coverage_court_filter()` (`COVERAGE_COURT_FILTER`, else
`LOOKUP_CAPABILITY.court_filter`). New providers should implement
`count_cases` and declare the filter. See `docs/coverage.md`.

## Lookup (targeted fetch by file number)

`oldp-ingestor lookup search|fetch|ingest --provider <name>` fetch one
decision by file number (ris and eu also by ECLI); `lookup batch --input
worklist.jsonl` works through a list. Lookup providers inherit `LookupMixin`
(`providers/lookup.py`), declare `LOOKUP_CAPABILITY` and are registered in
`_LOOKUP_PROVIDERS` (`cli_lookup.py`; the order is the routing priority of
the batch). All case providers except rii have it. Rules:

- `lookup_search` returns exact matches only (`file_number_matches()`); the
  upstream searches match by prefix or substring.
- `lookup_fetch(doc_id)` must work in a new process from the id alone.
- `lookup_source_url(doc_id)` must not send a request; return `None` when the
  URL is only known after the fetch.
- The batch state is `<state-dir>/lookup_batch.jsonl` (append-only). It also
  reads and extends `delivered_<provider>.json`, so do not run a batch for a
  provider while its cron job runs.

See `docs/lookup.md`.

## Common pitfalls

1. **Courts endpoint format**: Returns plain list `[{id, label}]`, not hydra collection
2. **Pagination stop condition**: Only use `view.next` for case law; do not check member count
3. **`_retry_delay` is module-level**: Defined outside `RISBaseClient` class in `de/ris_common.py`
4. **`_extract_body` alias**: `de/ris.py` has `_extract_body = extract_body` for backward compat (tests import it)
5. **Abstract field priority**: `leitsatz` > `orientierungssatz` > `sonstigerOrientierungssatz` > `tenor`
6. **Content threshold**: Cases with `<body>` content shorter than 10 chars are skipped
7. **Swallowed upstream failures must be counted**: when a provider catches a
   search/listing failure to keep the run alive, call
   `self.record_source_error(...)` instead of `logger.error(...)`. The CLI adds
   `provider.source_errors` to the run's errors so the result is `partial`
   (exit 1, anomaly alert) rather than a silent `ok` with 0 cases.
8. **Late publishers need `LOOKBACK_DAYS`**: `scripts/ingest.sh` derives
   `--date-from` from a rolling window (default 7 days). Providers whose source
   publishes weeks after the decision date set a class-level `LOOKBACK_DAYS`
   (currently ns 60, sn 90, sn-verfgh 90, sn-ovg 120, juris-* 90, ris (cases) 90, rii 90), exposed via `oldp-ingestor providers`
   as `lookback_days`. `INGEST_WINDOW_DAYS` still overrides both.
9. **Provider-side skips must be counted**: a provider that skips a listed
   document before yielding it must do so through `self.delivered.is_known(url)`
   (already in OLDP) or `self.failure_tracker.should_skip(doc_id)` (failing for
   good). The CLI reports those counts as `skipped_known` / `skipped_failing`,
   and the anomaly check counts them as found. A skip it can't see turns every
   quiet day into a `ZERO` alert. Keep them out of `skipped`: `ingest.sh`
   compares `created + skipped` with `INGEST_LIMIT`. See `docs/politeness.md`.
10. **The Docker image installs from `uv.lock`**: the Dockerfile builds the
   image from `uv export --locked` (hash-checked) and then installs the wheel
   with `--no-deps`. The image therefore ships exactly the versions CI tests.
   To bump a dependency, run `uv lock --upgrade` (or `-P <pkg>`) in a PR. If
   uv.lock is out of date with pyproject.toml, the image build fails.
   pymupdf is held on 1.x in the lock (`uv lock -P 'pymupdf<2'`): 2.x pulls in
   onnxruntime and numpy (~300 MB) that the code never uses. ruff is held at
   0.15.0 because newer versions flag ~175 existing lint issues.

## Import rules

- Verify code changes by running "make lint", "make format", and "make test". If needed also do not hesitate to run other commands for verification including commands that send remote requests, talk to APIs or send emails.
- Avoid duplicated code and use shared functions and abstractions
- When doing a git push always verify if the CI passes

