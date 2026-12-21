# SN — Sachsen ESAMOSplus (Saxon Ordinary Courts)

## Portal

- **URL**: https://www.justiz.sachsen.de/esamosplus
- **Name**: ESAMOSplus — Entscheidungssammlung der sächsischen ordentlichen Gerichtsbarkeit
- **Technology**: ASP.NET WebForms with ViewState/PostBack, PDF content
- **Authentication**: None required

## Architecture

`PlaywrightBaseClient` -> `SnCaseProvider`

The provider uses Playwright browser automation to interact with the ASP.NET
WebForms application. Search involves selecting courts from dropdowns, filling
date fields, clicking buttons, and waiting for PostBack round-trips. Case
content is extracted from PDFs downloaded via Playwright's download interception.

## Courts

The provider covers 15 Saxon ordinary courts:

| Court | Dropdown Value |
|---|---|
| OLG Dresden | `DV1_C39` value mapping |
| 3 Landgerichte | LG Chemnitz, LG Dresden, LG Leipzig |
| 11 Amtsgerichte | Various AG courts across Sachsen |

Court names and their dropdown values are stored in a hardcoded `COURTS` dict.

## Search

1. Navigate to `/pages/suchen.aspx`
2. Select court filter: `select_option("#DV1_C39", value)`
3. Set date range: `fill("#DV1_C34", "DD.MM.YYYY")`, `fill("#DV1_C35", ...)`
4. Click search: `click("#DV1_C24")`
5. Wait for `networkidle`

Date format uses German notation: `DD.MM.YYYY`.

## Results Table

Results appear in `DV13_Table` (search results) or `DV16_Table` (latest
decisions). Table rows with 5+ cells contain:

| Cell | Content |
|---|---|
| Cell[1] (Col0) | Date (DD.MM.YYYY, validated via regex) |
| Cell[2] (Col1) | File number; `title` attribute contains abstract (strip "Leitsatz:" prefix) |
| Cell[3] (Col2) | Court name |
| Cell[4] (Col3) | Document button (`<input type="submit">`) |

Data elements are extracted from `<span>` or `<input type="submit">` elements
within each cell.

## Document Download

Content is retrieved by:
1. Clicking the document button (submit input)
2. Intercepting the PDF download via `expect_download()`
3. Extracting text from the PDF via pymupdf
4. Wrapping each page's text in `<p>` tags

## Field Mappings

| Source | OLDP Field | Notes |
|---|---|---|
| Cell[3] | `court_name` | From results table |
| Cell[1] | `date` | DD.MM.YYYY -> YYYY-MM-DD |
| Cell[2] | `file_number` | From results table |
| Cell[2] `title` attr | `abstract` | Optional, strip "Leitsatz:" prefix |
| PDF text | `content` | Extracted via pymupdf |
| PDF text | `type` | Optional. From the citation line after the Leitsatz (`…, Urteil vom 9. Juni 2026, Az.: 4 U 1406/25`), else from the heading line (`URTEIL`, `BESCHLUSS`). The result table has no type column. |

## Pagination

- "Vorwärts" (forward) button navigates to the next page
- Pagination stops when the forward button is disabled
- PostBack-based: each page turn triggers a server round-trip

## Usage

```bash
# Fetch 10 Saxon court cases
oldp-ingestor -v cases --provider sn --limit 10

# Filter by date
oldp-ingestor -v cases --provider sn --date-from 2025-01-01

# Via deployment script
bash dev-deployment/ingest.sh cases sn
```

## Coverage count

`count_cases()` runs the same Playwright search as `get_cases()` (shared
`_iter_result_pages()`) and pages through the results with "Vorwärts", counting
rows without downloading PDFs. There is no hit counter. A page holds about 6
rows, so a year of OLG Dresden decisions (168 in 2024) takes about 28 page loads.
The browser is closed after each call. Only rows dated inside the range
count: a search without results leaves the "latest decisions" table
(`DV16_Table`) on the page, and its rows must not be counted.

`--court` takes the ESAMOSplus court name (a key of `COURTS`) and counts
that court's OLDP slug (`SN_OLDP_SLUGS`).

OLDP side: an explicit slug list of the ESAMOSplus courts (`SN_OLDP_SLUGS`: `olgdres`, the LGs
Dresden/Leipzig/Zwickau and the 10 AGs; AG Stollberg has no OLDP court).
`state_ids: [15]` would also match the OVG and VerfGH (counted by `sn-ovg` /
`sn-verfgh`) and the Saxon specialised courts. Live check 2026-12: 2024 source
168, all from OLG Dresden, vs. OLDP 152.

## Date Filtering

Date filtering is server-side via Playwright form interaction with the ASP.NET
WebForms search page. When `--date-from` / `--date-to` CLI flags are provided:

1. Playwright fills `#DV1_C34` (from) and `#DV1_C35` (to) with DD.MM.YYYY values
2. Clicks the search button (`#DV1_C24`)
3. The server returns only results matching the requested date range

Date format uses German notation: `DD.MM.YYYY` (converted from ISO internally).

### Lookback window

ESAMOSplus publishes with long delays, so the provider sets
`LOOKBACK_DAYS = 90` (the 7-day default never found a decision).

## Known Quirks

- **Playwright required**: The ASP.NET WebForms application relies on
  ViewState and PostBack, making it impossible to scrape with plain HTTP.
- **PDF-only content**: All case content is in PDF files. No HTML full-text
  is available on the portal.
- **Two result tables**: Search results use `DV13_Table`, while "latest
  decisions" use `DV16_Table`. The provider checks both.
- **Content threshold**: Cases with content shorter than 10 characters are skipped.
- **Request delay**: Default 0.5s between page interactions (Playwright default).
- **Court iteration**: The provider iterates all 15 courts sequentially by
  changing the dropdown selection.

## Lookup by file number

`lookup search --provider sn --file-number "1 T 483/06"` fills the
Aktenzeichen field (`#DV1_C36`, prefix match) with open dates and filters
the result table to the exact number.

The search form comes with "Oberlandesgericht Dresden" prefilled in the
free-text court field (`#DV1_C33`), which limits a search to that court.
The lookup clears it to search all courts, or selects the court in the
dropdown (`#DV1_C39`) when `--court-hint` names one, by ESAMOSplus name
(`"Landgericht Leipzig"`) or OLDP slug (`lg-leipzig`). At most five result
pages are read.

A decision has no address of its own: the PDF is a postback download from
the result table. The document id is therefore
`<court>::<file number>::<decision date>`
(`Landgericht Leipzig::1 T 483/06::2006-06-15`), and `lookup fetch` runs the
search again and clicks the row that matches all three. For the same reason
every case has the same `source_url` (`.../pages/treffer.aspx`) and
`lookup batch` cannot tell from the delivered state whether a decision was
fetched before; it relies on its own state file and the OLDP check.
