# NRW — NRWE Rechtsprechungsdatenbank (North Rhine-Westphalia)

## Portal

- **URL**: https://nrwesuche.justiz.nrw.de
- **Name**: NRWE Rechtsprechungsdatenbank
- **Technology**: PHP, server-rendered HTML, POST-based search
- **Authentication**: None required

## Architecture

`ScraperBaseClient` -> `NrwCaseProvider`

The provider uses POST-based form search with session cookies, then scrapes
individual case HTML pages for metadata and content.

## Search

POST to `/index.php` with form data:

| Parameter | Value |
|---|---|
| `gerichtstyp` | Court type filter (optional) |
| `von` | Date from (optional) |
| `bis` | Date to (optional) |
| `q` | Search query (default `*`) |
| `method` | `stem` |
| `sortieren_nach` | Sort field |

Returns 100 results per page. Case URLs are extracted from `.einErgebnis a`
CSS selector.

## Field Mappings

Metadata is extracted from the case detail page (div/text structure):

| Portal Field | OLDP Field | Notes |
|---|---|---|
| `Gericht:` | `court_name` | e.g. "OLG Düsseldorf" |
| `Datum:` | `date` | DD.MM.YYYY -> YYYY-MM-DD |
| `Aktenzeichen:` | `file_number` | Court file number |
| `ECLI:` | `ecli` | Optional |
| `Entscheidungsart:` | `type` | Optional (e.g. Urteil, Beschluss) |

Content is extracted from `p.absatzLinks` parent's inner HTML. Tenor is
prepended to the content. Section headlines are marked with `<h2>` tags via
regex processing.

**Tenor-only decisions**: some OVG NRW asylum rejections publish only the
operative part with no Gründe / body section (the page has no
`p.absatzLinks` paragraph). The provider treats those as valid cases and
uses the Tenor as content, preserving what NRW actually publishes
instead of dropping them with a "Could not find content" warning
(observed prod 2026-06-02..06-04 on `1_A_367_26_A_Beschluss_*`).

## Pagination

- 100 results per page
- Maximum 1600 pages
- Session-based with cookies

## Usage

```bash
# Fetch 10 NRW court cases
oldp-ingestor -v cases --provider nrw --limit 10

# Filter by date
oldp-ingestor -v cases --provider nrw --date-from 2025-01-01

# Via deployment script
bash dev-deployment/ingest.sh cases nrw
```

## Date Filtering

Date filtering is server-side via POST extended search. When `--date-from` /
`--date-to` CLI flags are provided, the search is submitted with
`advanced_search=true` and the following POST parameters:

- `von` — start date (DD.MM.YYYY, converted from ISO)
- `bis` — end date (DD.MM.YYYY, converted from ISO)

The server returns only results matching the requested date range.

## Known Quirks

- **Validation**: Cases missing `court_name` or `file_number` are skipped.
- **Section headlines**: The provider uses regex to detect and wrap section
  headlines (like "Tenor", "Tatbestand", "Entscheidungsgründe") in `<h2>`
  tags for better structure.
- **Content assembly**: The Tenor section is extracted separately and prepended
  to the main content body.

## Coverage count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) submits
the search form once with `qSize=1` and reads the hit counter
`<div id="anzahlGefunden">Es wurden <strong>N</strong> Dokumente ... gefunden.</div>`.
No result pages or decisions are fetched; `--court-type` (`gerichtstyp`) applies.

- A date range is sent as advanced search (`advanced_search=true`, `von`/`bis`
  as `DD.MM.YYYY`, both inclusive, decision date). NRWE ignores `von`/`bis`
  unless **both** are set (either one alone yields no hits), so an open end is
  filled with `01.01.1900` / `31.12.2099`. No dates at all submits the plain
  search (all documents).
- Verified 2026-12-03: all documents 214,406 (= 1900–2024: 203,809 +
  2025–2099: 10,597); 2024: 6,195 (OLDP state 12: 5,617).
