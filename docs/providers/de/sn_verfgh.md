# SN-VerfGH — Verfassungsgerichtshof des Freistaates Sachsen

## Portal

- **URL**: https://www.justiz.sachsen.de/esaver
- **Name**: Entscheidungssammlung des Verfassungsgerichtshofes des Freistaates Sachsen
- **Technology**: AJAX POST returning HTML fragment, PDF content
- **Authentication**: None required

## Architecture

`ScraperBaseClient` -> `SnVerfghCaseProvider`

The provider POSTs a search request that returns an HTML fragment via AJAX,
parses case metadata from `<h4>` headings using multiple regex patterns, and
extracts case content from linked PDFs via pymupdf.

## Search

POST to `/answers.php` with form data:

| Parameter | Value |
|---|---|
| `funkt` | `search` |
| Date range | ISO format dates (optional) |

All results are returned in a single response (no pagination). Results are in
`//table[@id='tEntschList']//tr` rows.

## Metadata Parsing

Case metadata is extracted from `<h4>` elements within each table row. Multiple
legacy heading formats are supported:

```
SächsVerfGH, TYPE vom DD. MONTH YYYY - FILE
TYPE des SächsVerfGH vom DD. MONTH YYYY - FILE
TYPE vom DD. MONTH YYYY - FILE
```

German month names (Januar, Februar, März, April, Mai, Juni, Juli, August,
September, Oktober, November, Dezember) are converted to numeric months.

## Field Mappings

| Source | OLDP Field | Notes |
|---|---|---|
| Hardcoded | `court_name` | "Verfassungsgerichtshof des Freistaates Sachsen" |
| `<h4>` regex | `date` | DD. MONTH YYYY -> YYYY-MM-DD |
| `<h4>` regex | `file_number` | Court file number |
| `<h4>` regex | `type` | Case type (e.g. Urteil, Beschluss) |
| `//p[@id^="lst_"]` | `abstract` | Leitsatz paragraph, or other `<p>` without links/bold |
| PDF link | `content` | Extracted via pymupdf, wrapped as `<p>` per page |

PDF links are found via XPath: `//a[contains(@href, ".pdf")]`.

## Usage

```bash
# Fetch 10 Sachsen VerfGH cases
oldp-ingestor -v cases --provider sn-verfgh --limit 10

# Filter by date
oldp-ingestor -v cases --provider sn-verfgh --date-from 2025-01-01

# Via deployment script
bash dev-deployment/ingest.sh cases sn-verfgh
```

## Coverage count

`count_cases()` sends one `answers.php` search (open sides default to
1990-01-01 / 2099-12-31) and counts the parsed result rows, including rows
without a PDF. If the answer holds neither a result list nor the "keine
Einträge" message, it raises `ValueError` so that a changed page does not read
as 0. OLDP side: `{"slugs": ["verfgsn"]}`. Live check 2026-12: 2024 source 125
vs. OLDP 78. The whole archive holds 3266.

## Date Filtering

Date filtering is server-side via AJAX search date parameters. The POST to
`/answers.php` includes:

- `datumvon` — start date (YYYY-MM-DD, defaults to `1990-01-01`)
- `datumbis` — end date (YYYY-MM-DD, defaults to `2099-12-31`)

The server returns only decisions within the requested date range.

### Lookback window

The VerfGH publishes decisions weeks to months after the decision date. The
provider sets `LOOKBACK_DAYS = 90`; with the default 7-day window the daily
run found 0 decisions from July to November 2026 although 23 decisions from
that period were online.

## Known Quirks

- **No pagination**: All results are returned in a single AJAX response.
- **Multiple H4 formats**: The portal uses at least 3 different heading formats
  across its history. The provider tries all regex patterns in sequence.
- **German month names**: Dates use German month names that must be mapped to
  numeric values (e.g. "März" -> "03").
- **PDF-only content**: All case content is in PDF files. The provider uses
  pymupdf to extract text.
- **Content threshold**: Cases with content shorter than 10 characters are skipped.
- **Limit applied early**: The `--limit` flag is applied to the entry list
  before fetching detail/PDF content, saving unnecessary HTTP requests.

## Lookup by file number

`lookup search --provider sn-verfgh --file-number "Vf. 18-IV-25"` posts the
search form with `akz` and open dates. Things to know:

- Only the first file number of a decision is searched by the portal. A
  decision listed as `Vf. 1-IV-26/(HS)/Vf. 40-IV-26 (e.A.)` is found under
  `Vf. 1-IV-26`, not under `Vf. 40-IV-26`.
- Brackets and slashes in `akz` are answered with 403. The lookup therefore
  reduces the input to its first `Vf. <n>-<roman>-<yy>` number (spelling
  variants such as `Vf.18-IV-25` are accepted) and refuses anything else as
  not a file number of this court.
- `akz` matches as a substring (`Vf. 1-IV-2` lists many); the result list is
  filtered to the exact number.

The document id is `<first file number>::<decision date>`
(`Vf. 1-IV-26::2026-08-27`). The PDF path is only known from the result
list, so `lookup fetch` in a new process repeats the search, and the
`source_url` is not known before that.
