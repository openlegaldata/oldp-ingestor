# RII — Rechtsprechung im Internet (Federal Courts)

## Portal

- **URL**: https://www.rechtsprechung-im-internet.de
- **Name**: Rechtsprechung im Internet (RII)
- **Technology**: Server-rendered HTML with ZIP/XML document archives
- **Authentication**: None required
- **Courts**: BVerfG, BGH, BVerwG, BFH, BAG, BSG, BPatG (7 federal courts)

## Architecture

`ScraperBaseClient` -> `RiiCaseProvider`

The provider scrapes search result pages for document IDs, then downloads
per-document ZIP archives containing XML with structured metadata and content.

## Search

GET requests to the portal with URL-based pagination. Document IDs are extracted
from search result links via regex (`doc.id=XXX`).

## Document Retrieval

Each document is a ZIP archive downloaded from:

```
/jportal/docs/bsjrs/{doc_id}.zip
```

The ZIP contains an XML file with the full decision. The XML is parsed via lxml
with XPath queries against `//dokument/*` tags.

Before downloading, the provider skips ZIPs OLDP already has
(`TRACK_DELIVERED = True`: the ZIP URL is the case's `source_url`, recorded
in `delivered_rii.json` when `--state-dir` is set; see
[politeness](../../politeness.md)). Without it, every run downloads every
ZIP of the 90-day window again (several hundred requests for a run that
creates a handful of cases). The first run with an empty file still
downloads the whole window and records it.

Cases are yielded one at a time, so the CLI posts each case as soon as its
ZIP is parsed. A run that stops early keeps everything it posted.

If the portal stops answering, the circuit breaker trips
(`BlockedHostError`) and the run ends instead of moving on to the next ZIP.
On 2026-12-16 a run that kept going after the trip sent ~35 more connection
attempts over 30 minutes to a host that was already blocking it.

## Field Mappings

| XML Field | OLDP Field | Notes |
|---|---|---|
| `gertyp` + `gerort` | `court_name` | Concatenated, e.g. "BGH" |
| `entsch-datum` | `date` | YYYYMMDD -> YYYY-MM-DD |
| `aktenzeichen` | `file_number` | Court file number |
| `doktyp` | `type` | Optional (e.g. Urteil, Beschluss) |
| `ecli` | `ecli` | Optional |
| `leitsatz` | `abstract` | Optional (guiding principle) |

Content is assembled from multiple XML sections:

| XML Tag | Content |
|---|---|
| `tenor` | Operative part |
| `tatbestand` | Facts |
| `entscheidungsgruende` | Reasoning |
| `gruende` | Grounds (alternative) |
| `abwmeinung` | Dissenting opinion |
| `sonstlt` | Other long text |

## Pagination

- URL-based page navigation through search results
- Stops after **2 consecutive empty pages**

## Usage

```bash
# Fetch 10 federal court cases
oldp-ingestor -v cases --provider rii --limit 10

# Via deployment script
bash dev-deployment/ingest.sh cases rii
```

## Date Filtering

With `--date-from` / `--date-to`, the provider sends an HTTP GET to the
`Suchportlet2` search with `dateFrom` / `dateTo` (DD.MM.YYYY, converted from
ISO). The jPortal backend honours them. Results are sorted oldest-first and
paginated 26 per page until two empty pages. No Playwright is needed.

When no dates are set, it falls back to the HTTP-only per-court listing.

**Cron window:** `RiiCaseProvider.LOOKBACK_DAYS = 90`. The courts are the same
as RIS cases, with the same publication lag of weeks to months after the
decision date. With the 7-day default a run found 0–2 decisions (November
2026, while ~70 dated November were listed). See [ris.md](ris.md).

## Coverage Count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) issues the
same Suchportlet2 date search as the ingestion (`dateFrom`/`dateTo`, one GET)
and reads the hit counter `Treffer 0 bis 24 von 5.742` (German thousands
separator). The "0 Treffer / keine ... Dokumente" page yields 0; any other
page without a counter raises.

Caveats:

- The portal never reports more than **15.000** hits. Ranges at that cap are
  bisected by date (open ends: `1950-01-01` / today) and the parts summed, so
  a full-history count takes ~10 requests.
- The search spans all federal courts, so there is no per-court count:
  `count_cases` raises with `--court` (use `ris` for per-court numbers). OLDP side: `court_types` BGH, BFH, BVerwG, BAG,
  BSG, BPatG, BVerfG.
- Counts every listed document, including ones the ingestor later skips
  (non-public or empty content).

Live check (2026-12-03): 2024 → RII 5,742 vs. OLDP 5,314; March 2024 → 490 vs.
461; all dates → 85,323 vs. 56,406.

## Known Quirks

- **Access filtering**: Non-public documents (`accessRights != "public"`) are
  skipped silently.
- **Empty content**: Cases with no content sections are skipped.
- **ZIP format**: Each ZIP contains exactly one XML file; the provider extracts
  the first entry.

## Lookup

RII has no `lookup` support. The same federal decisions are in the RIS API
(`--provider ris`), which answers a file-number or ECLI query in one request;
the RII search would need a browser session for the same result.
