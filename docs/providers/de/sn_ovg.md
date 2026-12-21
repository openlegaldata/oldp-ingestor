# SN-OVG — Sächsisches Oberverwaltungsgericht Bautzen

## Portal

- **URL**: https://www.justiz.sachsen.de/ovgentschweb/
- **Name**: Entscheidungen des Sächsischen Oberverwaltungsgerichts
- **Technology**: sachsen.de page with a jQuery search form. The search answers with an HTML fragment, and the text is in PDFs.
- **Authentication**: None required

The portal was relaunched in November 2026. The old `searchlist.phtml` / `document.phtml` pages return 404, and the search behind them had answered HTTP 500 since 2026-10-23.

## Architecture

`ScraperBaseClient` -> `SnOvgCaseProvider`

The provider sends one search POST, parses the result list, and downloads each decision's PDF. The text is extracted with pymupdf.

## Search

```
POST /answers.php
```

The form data is what the page's `js/ovgentsa.js` sends:

| Parameter | Value |
|---|---|
| `funkt` | `search` |
| `datumvon` / `datumbis` | ISO dates (`2026-09-01`), honoured server-side at day level |
| `verfart`, `feldnorm`, `feldgrund`, `akz`, `stichwort`, `ecli`, `entschart` | empty |

All matches come back on one page, in `table#tEntschList`, newest first. With no match, the answer says "Es wurden keine Einträge gefunden!". Any other answer without the table counts as a source error, so a changed page is not mistaken for an empty week.

Each result cell:

```html
<h4>4 B 203/26, Beschluss vom 22.09.2026 (Sparkassenrecht)</h4>
<p><b>Amtlicher Leitsatz</b> <small id="ls_5">(anzeigen)</small></p>
<p id="lst_5" class="ls_v">Begehrt ein Unternehmen …</p>
<p><a href="./documents/26B203.B01.pdf">vollständiger Text</a></p>
```

## Field Mappings

| Source | OLDP Field | Notes |
|---|---|---|
| (constant) | `court_name` | `Sächsisches Oberverwaltungsgericht` |
| `<h4>` before `, <Typ> vom` | `file_number` | Joined cases keep the list ("4 A 1/25, 4 A 2/25") |
| `<h4>` `<Typ>` | `type` | Beschluss, Urteil |
| `<h4>` `vom DD.MM.YYYY` | `date` | -> YYYY-MM-DD |
| `<p id="lst_N">` | `abstract` | Official Leitsatz, optional |
| PDF (`./documents/<id>.pdf`) | `content`, `source_url` | Text via pymupdf, wrapped as `<p>` per page |

The subject area in brackets (e.g. "Waffenrecht") is parsed but not sent. A row without a PDF is skipped. The PDF file stem (`26B203.B01`) is the id for the failure tracker. An empty or unreadable PDF counts as a permanent failure, and a network error is retried on the next run.

## Lookback

`LOOKBACK_DAYS = 120`. The portal publishes two to three months after the decision date. On 2026-12-01 the newest listed decision was dated 2026-10-01, and August and September were still below the usual 25–35 a month.

`TRACK_DELIVERED = True`: with `--state-dir` set, rows whose PDF URL OLDP already has (from `delivered_sn-ovg.json`, see [politeness](../../politeness.md)) are skipped before download. Without it each run downloads the ~100 PDFs of the window again. The portal answers bursts with 403: in the 2026-12-03 backfill, 183 of 584 PDFs failed at the default 0.2 s delay and loaded fine minutes later. A 403 counts as transient, so the PDF is retried on the next run.

## Coverage count

`count_cases()` sends one `answers.php` search for the range and counts the
result rows. Rows without a PDF count too, although `get_cases()` skips them.
The page's "Es wurden N Einträge gefunden!" matches the row count. An open
range side is sent as an empty field. OLDP side: `{"slugs": ["ovgsn"]}`.
Live check 2026-12: 2024 source 315 vs. OLDP 0, because OLDP has no OVG
decisions dated 2024.

## Usage

```bash
# Fetch 10 Sachsen OVG cases
oldp-ingestor -v cases --provider sn-ovg --limit 10

# Filter by date
oldp-ingestor -v cases --provider sn-ovg --date-from 2026-09-01 --date-to 2026-11-30

# Local check without writing to OLDP
oldp-ingestor --sink json-file --output-dir /tmp/sn-ovg cases --provider sn-ovg --date-from 2026-09-15 --limit 3
```

## Lookup by file number

`lookup search --provider sn-ovg --file-number "6 D 4/26"` posts the search
form with `akz` and open dates. `akz` matches as a substring and needs the
usual spacing (`6D4/26` finds nothing); the result list is filtered to the
exact number. A decision joining several files (`4 A 1/25, 4 A 2/25`) is
found under each of them.

The PDFs carry no metadata, so the document id is
`<file number as listed>::<PDF name>` (`6 D 4/26::26D4.B01`). `lookup fetch`
in a new process repeats the search with the first file number and takes the
row with that PDF. The `source_url` is the PDF URL and follows from the id.
