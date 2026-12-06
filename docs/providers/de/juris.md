# Juris — eJustiz Bürgerservice State Law Portals

## Portal

- **Name**: eJustiz Bürgerservice / Landesrecht portals (hosted by Juris)
- **Technology**: React SPA with path-based document URLs
- **Authentication**: None required

### State Portals

The base `JurisCaseProvider` is subclassed for 10 German states:

| CLI Provider | State | Portal URL |
|---|---|---|
| `juris-bb` | Berlin-Brandenburg | gesetze.berlin.de/bsbe |
| `juris-bw` | Baden-Württemberg | landesrecht-bw.de/bsbw |
| `juris-he` | Hessen | lareda.hessenrecht.hessen.de/bshe |
| `juris-hh` | Hamburg | landesrecht-hamburg.de/bsha |
| `juris-mv` | Mecklenburg-Vorpommern | landesrecht-mv.de/bsmv |
| `juris-rlp` | Rheinland-Pfalz | landesrecht.rlp.de/bsrp |
| `juris-sa` | Sachsen-Anhalt | landesrecht.sachsen-anhalt.de/bsst |
| `juris-sh` | Schleswig-Holstein | gesetze-rechtsprechung.sh.juris.de/bssh |
| `juris-sl` | Saarland | recht.saarland.de/bssl |
| `juris-th` | Thüringen | landesrecht.thueringen.de/bsth |

## Architecture

`PlaywrightBaseClient` -> `JurisCaseProvider` -> 10 state-specific subclasses

All state variants inherit from `JurisCaseProvider`, which implements all
scraping logic. Each subclass only defines the portal's `base_url` and
`portal_path`. Playwright is required because the portal is a React SPA.

## Search

Navigate to the search portlet with query parameters:

```
/{portal_path}/js_peid/Suchportlet1/media-type/html?eventSubmit_doSearch=suchen&query=*&...
```

**Page 1**: Basic search parameters
**Page 2+**: Additional `currentNavigationPosition` (offset) and `numberofresults=15000`

Document IDs are extracted via regex: `/document/([A-Z0-9]+)/`

Wait selectors: `.result-list-entry`, `.result-list__entry`,
`.result-list-item`, `.result-list__title`, `.no-results-body`,
`.docLayoutText`, `.jportal-content` (timeout 30s; Hamburg overrides to
60s for its slower portal renders). After a search the provider also waits
for the empty-result marker `#searchhits:has-text('keine Treffer')`
(`NO_HITS_SELECTOR`); `#searchhits` only exists once a search ran.

## Case Detail

Navigate to the document page:

```
/{portal_path}/document/{doc_id}
```

### Info Table Parsing

Metadata is extracted from an info table with support for both old and new
markup formats:

- **Old format**: `<td class="TD30">` label / value pairs
- **New format**: `<th class="TD30">` label / value pairs
- **Fallback**: div-based layout with `fieldLabel` class

| Portal Field | OLDP Field | Notes |
|---|---|---|
| `Gericht` | `court_name` | Court name |
| `Entscheidungsdatum` | `date` | DD.MM.YYYY -> YYYY-MM-DD |
| `Aktenzeichen` | `file_number` | Court file number |
| `Dokumenttyp` | `type` | Optional |
| `ECLI` | `ecli` | Optional |

### Content Extraction

Content is extracted from one of these selectors (first match wins):
- `.docLayoutText`
- `.documentText`
- `.content`

Before serialisation, Juris-specific UI artifacts are removed:
- Permalink buttons
- `/jportal/` images
- `data-juris-*` attributes
- HTML comments
- `.unsichtbar` spans
- `.doclinks` elements

## Pagination

- Results are paginated via URL offset parameters
- Stops after **2 consecutive empty pages**

## Usage

```bash
# Fetch 10 cases from Berlin-Brandenburg
oldp-ingestor -v cases --provider juris-bb --limit 10

# Fetch Hessen cases with date filter
oldp-ingestor -v cases --provider juris-he --date-from 2025-01-01

# Via deployment script
bash dev-deployment/ingest.sh cases juris-bb
bash dev-deployment/ingest.sh cases juris-bw
# ... etc. for each state
```

## Date Filtering

Date filtering is server-side via Playwright extended search form. When
`--date-from` / `--date-to` CLI flags are provided, the provider:

1. Navigates to the portal search page
2. Clicks "Erweiterte Suche" (`span.extended-search__label`) to reveal date fields
3. Fills `#DatumInputFrom` / `#DatumInputTo` with DD.MM.YYYY values (converted from ISO)
4. Submits the search form — the portal returns only matching results
   (the SPA sends `searches: [{"id": "Datum", "value": "01.10.2026 bis 31.10.2026"}]`,
   or `"ab 01.10.2026"` without an end date)
5. If the search matched nothing ("Ihre Suche ergab keine Treffer."), stops
   there: an empty window is a normal `ok` run with 0 cases
6. Otherwise clicks the court-decision category in the sidebar
   (`#categories_select_Rechtsprechung`; Hessen: `#categories_select_LaReDa`,
   `DECISION_CATEGORY`). This re-runs the search with
   `filters: {CATEGORY: ["Rechtsprechung"]}`, keeps the date filter, and
   pagination stays inside it. Without it the listing also holds laws,
   gazettes and administrative rules (juris-mv, October 2026: 13 decisions
   among 209 hits), each of which cost a document page load before being
   dropped for lacking a court.

Further result pages are read by clicking the SPA's "next" button. After
each click the provider waits until the list shows document links that were
not on the previous page (`_NEW_LISTING_JS`), so a slow render can't be
mistaken for the last page. At the end it compares the collected IDs with
the portal's hit count (`#searchhits`, e.g. "165 Treffer") and logs a
warning if any are missing.

All 10 state subclasses inherit this behavior from `JurisCaseProvider`.

### Lookback window

The portals publish decisions weeks to months after the decision date.
Decisions per decision month across all 10 portals, counted on 2026-11-29:

| Jul | Aug | Sep | Oct | Nov 1–15 | Nov 16–29 |
|---|---|---|---|---|---|
| 475 | 419 | 367 | 281 | 64 | 34 |

A 7-day `--date-from` window therefore caught only a small fraction (prod
had ingested 250 juris cases in total from May to November 2026).
`LOOKBACK_DAYS = 90` makes `scripts/ingest.sh` search the last 90 days on
every run. Fetching costs about 2 s per decision (juris-mv, 13 decisions:
32 s), so without the skip below the busiest portals take about 5 minutes
per weekly run, nearly all of it on decisions OLDP already has (409).

`TRACK_DELIVERED = True`: with `--state-dir` set, the provider skips listed
decisions whose document URL (`/document/<id>`, the case's `source_url`) is
in `delivered_juris-<x>.json` before loading the page (see
[politeness](../../politeness.md)). The first run of a portal still loads
the whole window and records it, and later runs load only new decisions.
The same applies to a backfill: once a range has been run, running it
again costs only the listing pages. Skipped decisions are reported as
`skipped_known` in the result file ("Skipped N document(s) already in OLDP"
in the log), and the anomaly check counts them as found.

If a run fails completely (the 2026-12-03 runs of sh, bw, sl, he and th
all timed out in `Page.goto`, while the portals answered normally from the
same host later that day), nothing is lost: the next run searches the same
90-day window again.

### Search retries and source errors

Loading and submitting the extended search is retried up to
`SEARCH_ATTEMPTS` (3) times with a fresh page, pausing
`SEARCH_RETRY_DELAY × attempt` seconds (30s, 60s) between attempts. If every
attempt fails, the failure is recorded via `record_source_error()` and the run
is reported as `partial` rather than `ok`.

From June to November 2026 the hh, mv, rlp, sa, sl and th runs (and some he
and sh runs) "timed out before any results rendered". Nearly all of these
were weeks without new hits: the empty-result page was not recognised, so
the wait ran out. Genuine transient failures (`Page.goto` timeout, date
fields not rendered) also occur on prod and are what the retries are for.

## Known Quirks

- **Playwright required**: The portal is a React SPA that requires JavaScript
  rendering. Plain HTTP requests receive empty pages.
- **Multiple markup versions**: The info table uses at least 3 different HTML
  structures (`<td>`, `<th>`, `<div>`) across portal versions. The provider
  attempts all three.
- **UI artifact cleanup**: The content contains Juris-specific UI elements
  (permalink buttons, tracking attributes, hidden spans) that must be stripped
  before storing.
- **Content threshold**: Cases with content shorter than 10 characters are skipped.
- **Request delay**: Default 0.5s between page loads (Playwright default).
- **Validation**: Cases missing `court_name` are skipped.
- **30-second timeout**: Page loads time out after 30 seconds if the
  expected selector is not found (60s for Hamburg, whose portal renders
  noticeably slower under load).

## Coverage count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) runs
the same Playwright extended search as ingestion. It fills the date fields,
submits, and selects the `Rechtsprechung` category (`LaReDa` on Hessen).
Then it reads the portal's hit counter `#searchhits` ("1.165 Treffer")
without paging through the results. An empty window ("keine Treffer")
counts as 0. Transient failures are retried `SEARCH_ATTEMPTS` times on a
fresh page and then raised. A missing counter raises `RuntimeError`.
Each count waits `--request-delay` before its search, so several date
buckets do not hit the portal back to back.

The portal search has no court filter, so `coverage --court` is refused
for juris-* rather than comparing the whole portal with one OLDP court.

Live check 2026-12-04 from the prod host (all ten portals, 2023 to 2026,
one search per call): no errors, and the juris-hh 2026-10 counter (24)
matched the IDs on the listing pages exactly.

Caveat: the counter covers every document in the decision category,
including decisions whose court OLDP cannot resolve. Those are dropped at
ingestion, so a coverage just under 100% is expected.
