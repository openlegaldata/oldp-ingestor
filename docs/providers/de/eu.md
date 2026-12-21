# EUR-Lex Provider

Fetches case law from the European Court of Justice via EUR-Lex.

## Authentication

No authentication required. The provider uses the public CELLAR SPARQL endpoint
for ECLI search, and public EUR-Lex pages for case details and content.

The `EURLEX_USER` / `EURLEX_PASSWORD` settings exist for CLI compatibility but
are not used by the current implementation.

## Data Pipeline

The provider uses a two-step pipeline:

1. **SPARQL search** — GET to `https://publications.europa.eu/webapi/rdf/sparql`
   with a SPARQL query. Returns paginated ECLI identifiers with dates and CELEX numbers.
   Results are deduplicated by ECLI (SPARQL can return `_RES` suffix CELEX variants).
2. **HTML content** — GET `https://eur-lex.europa.eu/legal-content/DE/TXT/HTML/?uri=CELEX:{celex}`
   to extract the full decision text. Falls back to CELLAR
   (`https://publications.europa.eu/resource/celex/{celex}`) if EUR-Lex is unavailable
   (e.g. WAF blocking). Metadata (date, file_number, type) is derived from SPARQL + CELEX.

## SPARQL Query

The CELLAR SPARQL endpoint is queried for ECLI identifiers using the CDM ontology:

```sparql
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
SELECT DISTINCT ?ecli ?date ?celex
WHERE {
  ?work cdm:case-law_ecli ?ecli .
  ?work cdm:work_date_document ?date .
  ?work cdm:resource_legal_id_celex ?celex .
  FILTER(?date >= "2024-01-01"^^xsd:date)
  FILTER(?date <= "2024-12-31"^^xsd:date)
}
ORDER BY DESC(?date)
LIMIT 100
OFFSET 0
```

Date filters are added only when `--date-from` / `--date-to` are provided.
Pagination uses `LIMIT` / `OFFSET` with a page size of 100.

## Field Mappings (EUR-Lex to OLDP)

| EUR-Lex | OLDP | Notes |
|---------|------|-------|
| ECLI (from SPARQL) | `ecli` | e.g. `ECLI:EU:C:2024:123` |
| `WORK_DATE_DOCUMENT/VALUE` | `date` | YYYY-MM-DD |
| `EXPRESSION_TITLE/VALUE` (DEU) | `title` | First part before `#` |
| CELEX (from SPARQL) | `file_number` | `62025CC0309` -> `C-309/25`, see below |
| `RESOURCE_LEGAL_ID_CELEX/VALUE` | `type` | Via CELEX type mapping |
| HTML `<body>` content | `content` | Links processed |
| ECLI court code | `court_name` | C=Europäischer Gerichtshof, T=Gericht der EU, F=EuGöD |

## CELEX Type Mapping

CELEX numbers in sector 6 (case law) map to German case type names:

| Code | Type |
|------|------|
| CJ, TJ, FJ | Urteil |
| CO, TO, FO, CX | Beschluss |
| CC, TC | Schlussantrag des Generalanwalts |
| CD | Entscheidung |
| CV | Gutachten |
| CS | Pfändung |
| CT, TT, FT | Drittwiderspruch |
| CP | Stellungnahme |

## Usage

```bash
# Fetch 10 cases
oldp-ingestor -v cases --provider eu --limit 10

# Incremental fetch by date range
oldp-ingestor -v cases --provider eu --date-from 2024-01-01 --date-to 2024-12-31

# Via deployment script
bash dev-deployment/ingest.sh cases eu
```

## Date Filtering

Date filtering is server-side via SPARQL `FILTER` clauses on the `?date`
variable. When `--date-from` / `--date-to` CLI flags are provided, the SPARQL
query includes:

```sparql
FILTER(?date >= "2025-01-01"^^xsd:date)
FILTER(?date <= "2025-12-31"^^xsd:date)
```

The CELLAR endpoint returns only ECLIs matching the requested date range.
Content is fetched from EUR-Lex (`eur-lex.europa.eu/legal-content/`) as the
primary source, with CELLAR (`publications.europa.eu/resource/celex/`) as
fallback in case EUR-Lex deploys WAF blocking again.

## Known Quirks

- **File number from CELEX**: the case number comes from the CELEX id:
  `6` + year the case was lodged + type + 4-digit number, e.g. `62025CC0309`
  -> `C-309/25`, `61999TJ0123` -> `T-123/99`. Court of Justice cases before
  1989 and opinion procedures (type `CV`, Gutachten) have no prefix
  (`61985CJ0309` -> `309/85`, `62015CV0001` -> `1/15`). A CELEX without a case
  number is skipped and counted as a failure.
  - The ECLI's last part is *not* the case number. It is a running number of
    the court's decisions in the year of the decision: `ECLI:EU:C:2026:1032`
    is the opinion in C-309/25. Up to v0.1.16 the provider built the file
    number from it ("C-1032/26"); OLDP's existing cases were corrected
    afterwards.
  - For joined cases the CELEX names only the lead case
    (`C-412/17` for "C-412/17, C-474/17"), and the appeal suffix (`C-660/17 P`)
    is not in the CELEX. The German title has both, but for new decisions
    EUR-Lex fills it in only later, so it cannot be used at ingest time.
- **Unicode dash**: EUR-Lex uses Unicode non-breaking hyphen (U+2011) in file numbers.
  The provider replaces these with ASCII dashes.
- **Title splitting**: Titles contain `#`-separated parts. Only the first part is used.
- **Content threshold**: Cases with `<body>` content shorter than 10 characters are skipped.
- **XML declarations in HTML**: Some EUR-Lex HTML pages include `<?xml encoding=...?>`
  declarations that break `lxml.html.fromstring()`. The provider strips these before parsing.
- **CELEX `_RES` suffix**: SPARQL can return duplicate ECLIs with `_RES` suffix CELEX
  variants (e.g. `62024CJ0008` and `62024CJ0008_RES`). The `_RES` variant always 404s.
  The provider deduplicates by ECLI (preferring non-`_RES`) and strips `_RES` before
  constructing content URLs.
- **WAF resilience**: If EUR-Lex re-enables its AWS WAF (detected by `aws-waf-token` in
  response body), the provider automatically falls back to the CELLAR endpoint.
- **Expected 404s**: many CELEX numbers returned by SPARQL have no HTML
  rendering on either EUR-Lex or CELLAR (recent judgments still
  indexing, `_EXT` variants, etc.). The 404 path is treated as a
  permanent failure for the failure-tracker but logged at INFO instead
  of WARNING — every "missing" CELEX otherwise produced two paired
  warnings (one for EUR-Lex, one for CELLAR fallback) per run with no
  actionable signal (prod 2026-05-28..06-04: ~30 warnings/week of
  exclusively-expected 404s). HTTP 5xx / 202 / WAF challenges keep
  their original log levels.

## Coverage count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) runs the
listing SPARQL query (same triple patterns and `?date` filters, shared via
`_sparql_query()`) as a single `SELECT (COUNT(DISTINCT ?ecli) AS ?n)` against
CELLAR — matching the ingest's ECLI deduplication. The OLDP side uses
`COVERAGE_COURT_FILTER = {"state_ids": [19]}` (Europäische Union).

Caveats: the count covers every ECLI-bearing sector-6 work in CELLAR (judgments,
orders, AG opinions, ...) by `work_date_document`; the ingest skips documents
without a German HTML rendition or a parseable CELEX case number, and
`get_cases` caps a run at 10,000 ECLIs. Verified 2026-12-03: 2024 → 1,687
ECLIs (OLDP: 103); all dates → 47,048.

## Lookup by case number or ECLI

`lookup search --provider eu --file-number "C-131/12"` turns the case number
into a CELEX pattern and filters the SPARQL query with it: `C-131/12` →
`^62012C[A-Z]0131`, `T-123/15` → `^62015T[A-Z]0123`, `F-…` likewise; a number
without a letter (`309/85`, the form used before 1989) is taken as a Court of
Justice case. A suffix (`C-660/17 P`) is ignored. `--ecli` filters on the
exact ECLI instead. Both are checked against a strict pattern before they go
into the query.

One case number usually yields several documents: the judgment or order and
the Advocate General's opinion. They are returned oldest first with their
type; the document id is the CELEX id (`62012CJ0131`). `lookup fetch` asks
SPARQL for ECLI and date if the search did not run in the same process and
then fetches the German text like the regular run. The `source_url` is the
EUR-Lex URL for the CELEX id.
