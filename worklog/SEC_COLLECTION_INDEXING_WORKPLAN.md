# SEC EDGAR, ownership, and fund collection/indexing workplan

Date: 2026-12-08  
Status: proposed implementation; no production code or database changes made.  
Input: [Stock fundamentals source capability inventory](STOCK_FUNDAMENTALS_SOURCE_CAPABILITIES.md).

## Outcome and scope

Partial support exists today: SEC filing text can enter the Bean pipeline, receive embeddings and entity extraction, and produce an SEC-specific digest. The repository does not yet implement the inventory's structured financial facts, insider transactions, institutional positions, or fund datasets.

Two deliverables are needed:

1. Searchable disclosure documents, with filing metadata, section evidence, embeddings, and summaries.
2. Structured source records and query indexes, with exact numerical values, typed identifiers, filing lineage, periods, amendments, and point-in-time visibility.

The main work is collection, deterministic parsing, identity resolution, and persistence. Changes to `workers/analyzerorch.py` support the first deliverable; its LLM output should not become the authoritative numerical database.

This plan covers EDGAR submissions and financial facts, Forms 3/4/5, 13F, N-PORT, N-MFP, and N-CEN. Schedule 13D/G is a separate extension required for the inventory's beneficial-ownership feature. Standardized statements and derived metrics follow raw ingestion. Licensed prices, analyst estimates, API endpoint implementation, and international coverage outside SEC filings are outside this implementation scope.

## Existing implementation and gaps

| Component | Current behavior | Required work |
|---|---|---|
| `datacollectors/apicollectors.py::SECFilingCollector` | Reads RSS entries, downloads the GUID as a ZIP, selects the first HTML member, converts it to Markdown | Discover actual filing documents; retain original payloads; support JSON/XML/tabular datasets; select primary document from metadata |
| `factory/feeds.yaml` | Configures three SEC XBRL RSS URLs | Add explicit dataset/backfill configuration; RSS alone is not complete historical discovery |
| `workers/collectororch.py` | Dispatches `sec_edgar` and routes documents through `_triage` into the existing cache/scrape flow | Reuse document triage; add a bounded structured-record persistence path and independently recoverable progress |
| `examples/sec_edgar_snapshot.py` | Read-only example of ticker resolution, submissions, and Company Facts with paced requests | Useful endpoint reference; not a production collector or durable ingestion implementation |
| `workers/analyzerorch.py::Embedder` | Embeds `CONTENT`, classifies, writes URL-keyed updates | Preserve verified filing identity; optionally embed separate filing sections |
| `nlp/embedders.py::EmbedderBase` | Splits long text internally and averages chunk vectors into one document vector | Explicit section records are needed for independently retrievable passages |
| `workers/analyzerorch.py::Extractor` | Runs general NER over content | Use source identifiers for entity joins; NER remains discovery/enrichment |
| `workers/analyzerorch.py::Digestor` | Selects `SECFilingExtraction` for `SEC_FILING`; input is content only | Include verified metadata and section context; route form-specific summaries where useful |
| `nlp/models.py::SECFilingExtraction` | Has form/accession/CIK and financial/ownership summary fields, largely strings/lists of strings | Keep narrative extraction; introduce typed deterministic records separately |
| `nlp/analysts.py` | Truncates digest input to the model context budget | Section processing and explicit completeness tracking for long filings |
| `workers/cacheops.py::_clean_updates` | Removes false-valued top-level fields | Structured records must preserve zero and false; use a separate serializer or narrowly scoped correction if reused |
| `run.py`, `factory/setup.py` | Register beans/publishers/chatters/composites; Bean identity is URL | Register additional work types only if using processing-cache queues; persist long-lived SEC evidence outside cache cleanup |
| `workers/porterorch.py`, `pybeansack/models.py::Bean` | Porter constructs Bean objects without dedicated SEC provenance/fact fields | Explicitly persist SEC metadata and structured outputs; do not rely on unrecognized model fields surviving |
| `tests/test_collectors.py::test_sec_filing_collector` | Live integration smoke test; assertions run only if items are returned | Add deterministic parser, temporal, persistence, and recovery fixtures |

## Source coverage and collection strategy

Use bulk downloads for backfills and periodic reconciliation. Use submissions/index discovery and original filings for incremental updates where earlier availability is needed. Bulk dataset and individual filing records must converge on the same canonical keys.

| Source | Backfill | Incremental | Output and special handling |
|---|---|---|---|
| Identity/submissions | Ticker directory, submissions ZIP, historical submission JSON files, archive indexes | Refresh scoped CIKs and discover new accessions | Filer identity, form, accession, accepted/filed/report dates, primary document and exhibits; ticker is an alias |
| Financial facts | Company Facts ZIP; Financial Statement and Notes datasets; original XBRL/inline XBRL | Refresh affected issuers after new financial filings | Standard facts first; custom tags/dimensions require original filings or appropriate notes tables |
| Forms 3/4/5 | Quarterly insider ZIPs | Ownership XML from new filings | Reporter, issuer, holdings, derivative/non-derivative transactions, footnotes, amendments |
| 13F | Quarterly 13F ZIPs | Cover page and information-table XML | Manager positions, shares/value, put/call, discretion/voting, other-manager references and amendments; distinguish notices from holdings reports |
| N-PORT | Quarterly public dataset ZIPs | Publicly disseminated filing XML | Registrant, fund/series, holdings, identifiers, instrument details; keep only public information and its visibility time |
| N-MFP | Monthly dataset ZIPs | Public filing XML if needed | Money-market fund/series, portfolio instruments, balances and relevant units; schema-version dispatch |
| N-CEN | Quarterly dataset ZIPs | Public filing XML if bulk coverage is missing | Annual census and fund metadata; not a portfolio holdings feed |
| Schedule 13D/G | Historical filings/indexes | New filings and amendments | Beneficial-owner stakes; separate from manager/fund positions |

Publication cadence is different from reporting period. Insider, 13F, N-PORT and N-CEN downloads are quarterly; N-MFP downloads are monthly. Detect posted artifacts rather than assuming a calendar job means a dataset is available. SEC currently notes that N-CEN bulk data omits schema-version 3.1 filings; retain a coverage reason and use original filings where supported.

## Proposed data contract

Persist original observations before normalizing them. Use decimal strings at JSON boundaries and PostgreSQL `numeric` for monetary/share values. Retain both the original reported value/unit and any converted value/unit. Empty, zero, false, and undisclosed are different states.

```python
# Illustrative contract; names and interfaces are proposed.
record = {
    "dataset": "13f",
    "accession": "<SEC accession>",
    "source_row_key": "<dataset-specific row identity>",
    "schema_version": "<source schema>",
    "report_date": "YYYY-MM-DD",
    "accepted_at": "<UTC timestamp>",
    "available_at": "<verified public availability timestamp>",
    "retrieved_at": "<UTC timestamp>",
    "source_url": "<original filing or dataset URL>",
    "payload_sha256": "<hash>",
    "shares": "0",  # exact decimal; do not discard
    "match_status": "unresolved_identity",
}
```

`available_at` expresses public visibility, not the economic period. Keep acceptance, dissemination/publication, retrieval, and report dates separately. When precise historical availability cannot be established, store its uncertainty and apply a conservative query policy rather than claiming exact historical visibility.

### Minimal durable tables

| Table/group | Purpose and key |
|---|---|
| `sec_ingest_run`, `sec_ingest_artifact` | Dataset/version, URL, hash, cursor, parser version, status, row counts and error; detect republished ZIPs |
| `sec_source_record` | Immutable raw payload reference and source row evidence; dedupe source key plus payload hash |
| `sec_filing`, `sec_filing_document` | Accession identity, filer, dates, form, document role, URL/hash and amendment evidence |
| `sec_party`, `sec_party_identifier` | Issuer, manager, person, registrant and fund identities; typed dated CIK/LEI/series/class identifiers |
| `sec_security`, `sec_security_identifier`, `sec_identity_match` | Dated CUSIP/ISIN/FIGI and share-class relationships; unresolved candidates retained |
| `sec_raw_fact` | Taxonomy/tag, context, dimensions, unit, period, exact value and filing/document evidence |
| `sec_insider_holding`, `sec_insider_transaction` | Distinct holdings and transactions; filing plus source table/row/sequence keys |
| `sec_institutional_position` | 13F manager positions; preserve source line distinctions instead of merging on CUSIP alone |
| `sec_fund`, `sec_fund_metadata`, `sec_fund_position` | Registrant/series/class identity, dated metadata, N-PORT/N-MFP positions and dataset-specific details |
| `sec_beneficial_stake` | Optional 13D/G observations with ownership basis and evidence |
| `sec_document_section` | Filing/document/section identity, heading, location, text hash, retrieval projection and embedding reference |
| `sec_coverage_status` | Dataset/entity/period coverage, unsupported schema, unresolved identity and freshness |

Normalized financial facts, versioned metric definitions, preferred-value selection and lineage are a later layer over `sec_raw_fact`. Keep issuer-wide facts separate from share-class-specific facts. Do not require OpenFIGI/GLEIF before raw ingestion: store SEC-native identity first and quarantine unresolved cross-source joins.

## Implementation sequence

All new paths below are proposals. Existing paths are intended integration points, not authorization to modify them as part of this documentation task.

1. `datacollectors/sec/client.py`, `datacollectors/sec/models.py` — transport and contracts
   - Add an identifying User-Agent, SEC-wide paced requests, bounded concurrency, timeouts, retry/backoff, streamed ZIP downloads, hashes and payload storage abstraction. Coordinate the rate budget across processes sharing egress when applicable. Retry transient failures without retrying invalid data indefinitely.
   - Declare typed source records and parser outcomes, including unsupported schemas and partial records.
   - Sample: `client = SECClient(user_agent=contact, requests_per_second=5)`
   - **Pro:** reusable transport and consistent evidence for every parser.
   - **Con:** distributed pacing and raw-object storage location need deployment decisions.

2. `datacollectors/sec/edgar.py` — filing discovery and financial parsing
   - Traverse recent and older submissions; normalize padded CIKs and accessions; locate primary documents, exhibits and structured instances. Save original bytes before HTML conversion.
   - Parse Company Facts into exact observations. Add original XBRL/inline XBRL and notes support in a second pass for custom/dimensioned facts. A mature XBRL parser is preferable to ad hoc HTML number extraction; dependency choice needs a fixture evaluation.
   - Sample: `facts = parse_companyfacts(payload, source_record_id=record_id)`
   - **Pro:** useful financial coverage can ship before complete document parsing.
   - **Con:** Company Facts cannot satisfy the full segment/KPI contract.

3. `datacollectors/sec/ownership.py`, `datacollectors/sec/funds.py` — dataset parsers
   - Dispatch by dataset and schema version; stream bulk rows, join their related tables by documented keys, and retain row/footnote evidence. Use bounded staging for large cross-table joins.
   - Retain derivative terms and transaction codes, share/principal unit distinctions, valuation scale, fund series/class IDs, and instrument type. Avoid reducing every instrument to common-stock shares.
   - Interpret amendments per form. A replacement/restatement and an additive amendment cannot share a generic “latest filing wins” rule. Keep originals and materialize the effective view separately.
   - Sample: `records = PARSERS[(dataset, schema_version)].parse(artifact)`
   - **Pro:** accurate form-specific records and replayable ingestion.
   - **Con:** historical schema differences and amendment semantics require separate fixtures.

4. `factory/migrate_sec.sql`, `datacollectors/sec/store.py` — durable storage
   - Create the minimal SEC tables, uniqueness constraints and typed indexes. Commit bounded batches with idempotent upserts of immutable observations; never replace old evidence with revised values.
   - Store parse failures and unsupported rows with artifact/row context. Mark an artifact complete only after its expected records and coverage accounting are committed.
   - Sample: `store.commit_batch(records, checkpoint=cursor)`
   - **Pro:** recovery and parser replays do not depend on temporary Bean cache retention.
   - **Con:** database and raw-payload retention require capacity planning.

5. `workers/collectororch.py`, `factory/feeds.yaml` — collection integration
   - Add explicit SEC dataset jobs with scope, date range and backfill/incremental mode. Reuse `_triage` for complete document projections; route typed rows through the SEC store.
   - Track structured ingestion and document projection independently. On replay, missing document work must remain retryable after structured rows succeed, and vice versa. Avoid duplicate scraping of already downloaded SEC content.
   - Keep job batches bounded; do not load a complete holdings archive into one list or enqueue one GPU task per holding.
   - Sample: `await persist_records(records); await self._triage(document_items)`
   - **Pro:** preserves the existing collector flow with explicit dataset handling.
   - **Con:** source configuration needs structured job entries rather than assuming every entry is a feed URL.

6. `workers/analyzerorch.py`, `nlp/models.py` — document analysis
   - Preserve the existing `SEC_FILING` route for narrative filings. Render verified form, filer, report period, accession and public availability alongside section content; these fields remain authoritative outside the LLM output.
   - For financial filings, project business, MD&A, risk, statement/notes and material exhibit sections. For ownership/funds, generate bounded evidence-backed summaries by filing/fund; keep all numerical rows in structured storage.
   - Retain section vectors when passage retrieval is required. Whole-document mean vectors can remain useful for document discovery, but they do not identify a supporting passage.
   - Add explicit analysis completeness/version markers. Use deterministic identities and parser versions to invalidate only affected projections when content or parsing changes.
   - Sample: `inputs = [render_section(s, filing_metadata) for s in sections]`
   - **Pro:** better retrieval and summaries while retaining source evidence.
   - **Con:** sections need stable keys, aggregation rules and storage; Bean URL alone cannot identify multiple sections unless an explicit section URI scheme is adopted.

7. `workers/porterorch.py`, `pybeansack/models.py`, `pycupboard/models.py` — output integration
   - Persist SEC metadata explicitly in the selected document destination and its database schema. Check model construction and serialization end to end; unknown fields must not silently disappear.
   - Define whether section vectors live in dedicated SEC tables/vector indexes or the existing document store. Keep canonical filing URL separate from internal section identity.
   - Keep optional SEC document clustering constrained by provenance-aware policy; semantic proximity does not imply an amendment relationship or identical financial period. Verify downstream consolidation does not merge different disclosure versions into authoritative facts.
   - Sample: `publish_document(document, filing_id=filing.id, section_id=section.id)`
   - **Pro:** collected provenance remains available to search results and citations.
   - **Con:** section retrieval touches the chosen downstream query/storage contract.

8. `tests/test_sec_edgar.py`, `tests/test_sec_ownership.py`, `tests/test_sec_funds.py`, `tests/test_sec_pipeline.py` — acceptance validation
   - Add small local fixtures for each supported schema/form and real cross-table relationships. Test exact decimals, zero/false values, duplicates, footnotes, namespaces, amendment variants and missing identifiers.
   - Exercise interruption/restart, changed artifact hashes, bulk/live convergence, unsupported schema quarantine and source metadata through final persistence. Stub models in pipeline tests; use targeted output-quality checks separately.
   - Sample: `assert holdings(as_of=before_amendment) == original_holdings`
   - **Pro:** verifies the failure modes that can silently corrupt financial answers.
   - **Con:** fixtures and expected interpretations need maintenance as schemas evolve.

## Indexing contract

Structured indexes and semantic indexes serve different queries. Exact financial questions must resolve typed records and provenance; document vectors find explanatory passages.

```sql
-- Illustrative indexes; final columns depend on the migration.
CREATE UNIQUE INDEX ON sec_filing (accession);
CREATE INDEX ON sec_filing (filer_party_id, available_at DESC);
CREATE INDEX ON sec_raw_fact (issuer_id, taxonomy, tag, period_end);
CREATE INDEX ON sec_institutional_position (security_id, report_date);
CREATE INDEX ON sec_institutional_position (manager_party_id, report_date);
CREATE INDEX ON sec_fund_position (fund_id, report_date);
CREATE INDEX ON sec_fund_position (security_id, report_date);
CREATE INDEX ON sec_insider_transaction (issuer_id, transaction_date);
CREATE INDEX ON sec_document_section (filing_id, document_id, section_key);
```

Additional indexes should follow representative queries and measured plans. Partial indexes for resolved identities and form-specific JSONB indexes may be useful later; they are not prerequisites.

Query invariants:

- Filter public visibility by `available_at <= as_of`; a historical report period does not make a later filing historically known.
- Resolve effective amendments without deleting earlier observations. Keep competing facts and selection decisions.
- Keep manager positions, fund positions, insider holdings and beneficial stakes distinct. Do not sum them into total ownership: their populations can overlap.
- Match shares to the right security class and denominator date before calculating ownership percentages. A reported portfolio weight and issuer ownership percentage are separate measures.
- Normalize units only through explicit source/schema rules. Preserve original values and transformation provenance.
- Return unresolved/missing status rather than invented zeroes or name-only security matches.
- Return source accession/document/row or section with every numerical result or cited passage.

## Normalization after raw ingestion

1. `datacollectors/sec/metrics.py` — map taxonomy tags and fiscal contexts to versioned internal definitions.
   - Separate instant and duration facts, quarter and year-to-date values, GAAP/IFRS/non-GAAP, currencies, units and restatements. Derive discrete quarters and TTM only from compatible periods with retained lineage.
   - Sample: `derive_ttm(compatible_quarters, method_version="v1")`
   - **Pro:** produces comparable financial queries with explainable calculations.
   - **Con:** banks, insurers, custom tags and fiscal calendar changes need specialized rules.

2. `datacollectors/sec/identity.py` — resolve reported instruments to dated security identities.
   - Preserve source-reported identifiers and candidate matches. Add external crosswalks only after validating their security/entity scope and reuse rights.
   - Sample: `resolve_security(identifier, effective_date=report_date)`
   - **Pro:** enables reliable issuer/holder joins.
   - **Con:** some instruments remain unresolved; coverage must expose this.

## Delivery milestones and acceptance gates

| Milestone | Deliverable | Acceptance gate |
|---|---|---|
| 1 | Transport, raw artifacts, run/checkpoint records and filing identity | Restart repeats no committed observations; original bytes and hashes are recoverable |
| 2 | Submissions, financial filing documents and Company Facts | Filing metadata and exact facts survive collection through storage; custom/dimensioned coverage is explicitly limited |
| 3 | Forms 3/4/5 and 13F | Bulk/live duplicates converge; holdings/transactions and amendment types remain distinct |
| 4 | N-PORT, N-MFP and N-CEN | Fund series/classes are preserved; unsupported versions/public-data gaps have coverage records |
| 5 | Section embeddings, SEC summaries and downstream metadata | Search returns the supporting filing/section; long-document omissions are visible |
| 6 | Full XBRL/notes coverage, normalized facts and optional 13D/G | Period/unit/basis and historical visibility tests pass; every derived output has lineage |

Milestones 3 and 4 can be developed independently after shared contracts/storage are established. There is no justified calendar estimate yet: original-XBRL parser choice, historical depth, issuer/fund scope and destination schema materially affect effort.

## Decisions needed before implementation

- Historical scope: selected issuers/managers/funds versus complete available bulk history.
- Freshness: periodic bulk refresh only versus earlier ingestion of public individual filings.
- Storage: PostgreSQL destination and raw payload location/retention; existing processing cache is temporary coordination, not the evidence warehouse.
- Retrieval: whole filings initially or independently indexed sections; destination for section vectors.
- First release: raw as-filed records versus normalized statements and calculated metrics.

These choices change implementation size; the collection and parser contracts above support staged delivery without requiring all downstream products first.

## References

Repository references are relative to the project root:

- `datacollectors/apicollectors.py`, `workers/collectororch.py`, `factory/feeds.yaml`
- `workers/analyzerorch.py`, `nlp/models.py`, `nlp/embedders.py`, `nlp/analysts.py`
- `workers/cacheops.py`, `processingcache/pgcache.py`, `run.py`, `factory/setup.py`
- `workers/porterorch.py`, `pybeansack/models.py`, `tests/test_collectors.py`
- `examples/sec_edgar_snapshot.py`

Official SEC documentation consulted for the assessment (2026-12-08; endpoint payloads and full historical schema coverage were not live-tested):

- [EDGAR APIs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces): submissions, Company Facts, standard/entity-wide XBRL limits and bulk files.
- [Accessing EDGAR](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data): declared User-Agent, 10 requests/second maximum, indexes, corrections and removals.
- [Insider datasets](https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets): Forms 3/4/5 and quarterly as-filed extracts.
- [13F datasets](https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets): manager holdings, quarterly extracts and format changes.
- [N-PORT datasets](https://www.sec.gov/data-research/sec-markets-data/form-n-port-data-sets): public fund holdings and quarterly downloads.
- [N-MFP datasets](https://www.sec.gov/data-research/sec-markets-data/dera-form-n-mfp-data-sets): monthly money-market fund extracts and schema changes.
- [N-CEN datasets](https://www.sec.gov/data-research/sec-markets-data/form-n-cen-data-sets): annual census, quarterly extracts and stated schema-3.1 coverage gap.
