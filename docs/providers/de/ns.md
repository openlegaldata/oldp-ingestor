# NS — Niedersachsen (Lower Saxony) Case Provider

## Portal

- **URL**: https://voris.wolterskluwer-online.de
- **Name**: Niedersaechsisches Vorschrifteninformationssystem (NI-VORIS)
- **Technology**: Wolters Kluwer platform, Drupal 11 (server-rendered HTML)
- **Authentication**: None required for public case law

## Architecture

`ScraperBaseClient` -> `NsCaseProvider` (HTTP-based, no Playwright needed)

## Search

GET `/search` with query parameters:

| Parameter | Value |
|---|---|
| `query` | `*` (all results) |
| `publicationtype` | `publicationform-ats-filter!ATS_Rechtsprechung` |
| `page` | 0-indexed page number |

Returns 12 results per page with document links in `/browse/document/<UUID>` format.

## Field Mappings

Metadata is in `<section class="wkde-bibliography"><dl>` with `<dt>/<dd>` pairs:

| Portal Field (`<dt>`) | OLDP Field | Notes |
|---|---|---|
| `Gericht` | `court_name` | e.g. "OVG Niedersachsen" |
| `Datum` | `date` | DD.MM.YYYY -> YYYY-MM-DD via `parse_german_date()` |
| `Aktenzeichen` | `file_number` | e.g. "1 LA 2/26" |
| `Entscheidungsform` | `type` | e.g. "Beschluss", "Urteil" |
| `ECLI` | `ecli` | Skipped if `[keine Angabe]` (wrapped in `<span class="wkde-empty">`) |

Content is extracted from `<section class="wkde-document-body">`.

## Pagination

- 0-indexed (`page=0`, `page=1`, ...)
- 12 results per page (fixed by portal)
- Stops after 2 consecutive empty pages (same pattern as NRW)

## Date Filtering

Date filtering is server-side via GET query parameters:

- `date` — start date (YYYY-MM-DD)
- `end_date_range` — end date (YYYY-MM-DD)

Results are also sorted by `sort_order=date_asc`. The server returns only
results matching the requested date range.

### Lookback window and early stop

VORIS publishes decisions roughly 1–3 weeks after the decision date, so the
provider sets `LOOKBACK_DAYS = 60` (picked up by `scripts/ingest.sh`). With
the old 7-day window every listed decision was already older than
`--date-from`: prod fetched ~2,400 documents a day and kept none (last case
created 2026-11-03).

Because the search is sorted `date_desc`, the provider stops paginating once
`NS_STALE_PAGES_STOP` (2) consecutive pages contained only decisions older
than `--date-from`, instead of walking all ~200 pages.

## Usage

```bash
oldp-ingestor -v cases --provider ns --limit 10
```

## Known Quirks

- **Cloudflare 403 on detail URLs**: `voris.wolterskluwer-online.de`
  fronts every `/browse/document/<uuid>` with Cloudflare bot management.
  Specific UUIDs are persistently 403-blocked from individual egress
  IPs regardless of User-Agent or header fingerprint (verified
  2026-06-04 with a full Chrome-fingerprint probe — still 403 while
  `/search` returns 200). HTTP 4xx responses are now fed into the
  failure tracker so a stuck UUID drops out of the retry budget instead
  of producing repeat warnings every run. HTTP 5xx and network errors
  stay transient.
- **Pagination cap**: the portal caps pagination at `page=200` and
  returns 404 (not an empty result page) past that boundary. The
  provider treats a 4xx on the search endpoint as end-of-pagination
  and logs at INFO instead of WARNING.

## Coverage count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) reads the
"Rechtsprechung" facet of the search sidebar
(`aria-label="Rechtsprechung Filter N Ergebnisse bei diesem Filter"`), which
reflects the active date filter. No decisions are fetched; one request per
range (two for ranges of one or two days).

Date parameter quirks (verified 2026-12-03 against the date-sorted listing):

- `date` and `end_date_range` only filter when **both** are set.
- `date=S` is an inclusive start, but `end_date_range=E` also includes
  decisions dated E+1. The provider therefore sends `end_date_range=to-1`.
- `end_date_range <= date` answers 404, as does an empty result
  ("Es wurden keine passenden Dokumente gefunden."). A 404 is read as 0 only
  when its body carries that message; any other 404 raises, so an outage
  is not mistaken for an empty range.
  Ranges of one or two days are computed as the difference of two cumulative
  counts (`date=1900-01-01`, `end_date_range=day-1`).
- Open ends use `1900-01-01` / `2099-12-31`; no dates sends no date parameters.

Example: all case law 46,875; 2024: 1,091 (OLDP state 11: 1,008). The facet
counts every Rechtsprechung document, including ones whose detail page is
Cloudflare-blocked for the ingestor.
