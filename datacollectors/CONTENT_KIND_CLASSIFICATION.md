# Content kind classification

`guess_content_type()` deterministically classifies the primary document, not its topic or discovery mechanism. The stored field is `kind`; unresolved valid inputs return `None`; positively identified general pages return `site`. Empty input returns `None`. `explain=True` returns `KindDecision`, with its rule, tier, reason, matched fields, candidates and procurement details. Guessing performs no file/network I/O.

**Runtime status:** Deterministic collector classification uses the consolidated 23-kind taxonomy and CK-021 ordered identities plus CK-020 scoring gates (`content-kind-v6`). Unknown kind is `None`; analyzer/LLM work and subtype assignment remain deferred. CK-019 is design background; earlier v3 algorithm/calibration sections are historical unless explicitly retained by CK-020. Production precision remains unverified.

## CK-001 — Authority and maintenance contract

This document is the authoritative specification for all `content_type`/`kind` determination. Every related code path MUST implement and reference a clause here. This includes input capture, normalization, extraction, source mappings/defaults, candidate detection, precedence/conflicts, scoring/fallbacks, subtype tags, reclassification and downstream kind transformations. A heuristic must not exist only in code, configuration, a research report or a test.

- Each implementing function or cohesive rule block MUST reference its governing `CK-xxx` clause in a nearby comment or docstring. Configuration rules MUST identify their governing clause in a supported metadata field or adjacent comment; do not invent unsupported configuration keys.
- Every behavior change MUST update this document and its implementation references in the same change. Describe inputs, matching conditions, exclusions, precedence, output and decision evidence; add meaningful positive/negative regression coverage where behavior changes.
- Clause IDs are stable: preserve them when moving or renaming sections, and never reuse retired IDs for a different rule. New independent behavior receives a new ID. More specific rules may use stable suffixes such as `CK-005-R01`.
- Distinguish **implemented**, **proposed** and **retired** behavior explicitly. Proposed behavior does not describe runtime behavior until implemented and verified. If code and this document disagree, record the discrepancy and reconcile it; do not silently treat either the proposal or accidental runtime behavior as verified.
- Before declaring a classification change complete, check every affected caller and rule against these clauses, update affected fixtures and verify decision/replay evidence. Research reports support rationale; this document owns the actual rules.

**Implementation references:** `datacollectors/content_kind/` owns this feature: `models.py` (CK-004/009 configuration and context), `classifier.py` (CK-003/010/017 precedence and application), `scoring.py` (CK-005–009/018 evidence helpers), `registry.py` (CK-013), `procurement.py` (CK-011), `journal.py` (CK-014), and `metrics.py` (CK-015 shared statistics). Scraper/RSS adapters supply CK-004/012 observations; collector/porter boundaries follow CK-016. Tests and small fixtures live in `tests/content_kind/`. Classification callers import the feature package directly. Forwarding modules and normalization re-exports have been removed. New archived source bundles contain the feature package; historical bundles load their own recorded implementation without live compatibility files. Production calibration is unchanged.

## CK-002 — Taxonomy

The 23 canonical values are defined in `utils/kinds.py`. Classify the primary item represented by the page; topic, publisher, route or embedded content alone cannot establish its kind.

| Kind | Scope | Explicit delineation | Context necessary to deconfuse | Future subtype tags |
|---|---|---|---|---|
| `site` | Positively identified general pages, indexes and utilities. | Insufficient or conflicting evidence is `kind=None` inside the collector (CK-020). | Main page purpose; distinguish a recognized general page from insufficient or conflicting evidence. | — |
| `news` | Factual reporting about occurrences or developments. | Reporting about a document remains news. | Attribution, reporting structure and publisher role. | — |
| `blog` | Opinion, review, analysis, tutorial and authored essays; broad editorial fallback. | Maintained manuals are documentation; factual reporting is news. | Authorial stance, article structure and publication context. | opinion, review, analysis, tutorial |
| `post` | Individual social, microblog or forum entries. | Profiles, feeds and externally shared destination pages do not qualify. | Native item identity, platform permalink and thread/status structure. | social, forum |
| `offering` | Commercial product or service detail pages, including application marketing pages. | Repositories/packages are repository; product reviews are blog. | Specifications, pricing, availability, service scope and purchase/contact actions. | product, service |
| `procurement` | Procurement solicitations, notices, contracts and awards. | Coverage of procurement retains its editorial kind. | Issuing party, request/agreement identity, response instructions or award details. | rfp, rfq, rfi, contract, award |
| `financial_report` | Financial statements and issuer earnings/results documents. | SEC filings are sec_filing; financial reporting articles are news. | Issuer identity, reporting period and financial statements/results. | financial_statements, earnings |
| `sec_filing` | SEC EDGAR filings and their filing detail representations. | Articles discussing filings retain their editorial kind. | EDGAR provenance and accession/form identity. | 10_k, 10_q, 8_k, other verified form identifiers |
| `announcement` | Press releases and official statements. | Specialized documents such as earnings releases retain their specific kind. | Issuer identity, release/statement form and primary document purpose. | press_release, official_statement |
| `legal_case` | Specific judicial or administrative cases and their documents. | Generally applicable laws/rulemaking are legislation_and_regulation; case coverage remains news/blog. | Named parties, case/docket identity and adjudicative purpose; a case number alone is insufficient. | complaint, docket, motion, order, court_opinion, judgment, settlement, enforcement_action |
| `legislation_and_regulation` | Bills, proposals, laws, regulations, rulemaking notices and related legislative proceedings. | Case-specific adjudication or enforcement is legal_case. | Legislative/regulatory authority, document stage and generally applicable rule versus specific proceeding. | legislative_bill, legislative_proposal, enacted_law, regulation, rulemaking_notice, legislative_record, hearing |
| `government_report` | Government reports and budget documents. | Government authorship alone is insufficient; laws, cases and solicitations retain their specific kinds. | Issuing body and substantive report/budget form. | report, budget |
| `research` | Scholarly papers, preprints and substantive whitepapers. | Datasets are repository; research commentary is blog. | Paper identity, methods/results or explicit whitepaper form, authors and publisher. | research_paper, preprint, whitepaper |
| `documentation` | Maintained technical manuals, API documentation, factual references and glossaries. | Personal explanatory articles are blog; underlying software repositories/packages are repository. | Reference/task structure and maintained documentation context. | technical, api, manual, reference, glossary |
| `repository` | Software repositories, packages, structured data publications and dataset detail/access pages. | Commercial product/service pages are offering; manuals are documentation; papers using the data are research; general resource indexes are site. | Repository/package or dataset identity; source files, versions, install/dependency information, data schema/collection description or access/download mechanism. | code, package, dataset |
| `game` | Playable games, recurring puzzle help and lottery results. | Game reviews/reporting retain their editorial kind. | Play controls or recurring puzzle/draw identity. | playable, puzzle, lottery |
| `horoscope` | Astrology, zodiac and tarot forecasts/readings. | Reporting or commentary about astrology remains editorial. | Forecast/reading form, sign or edition context. | astrology, tarot |
| `job` | Individual job openings. | Careers pages and vacancy indexes are site. | Specific role, employer, vacancy identity and application information. | — |
| `podcast` | Individual podcast episodes and episode detail pages. | Show indexes do not qualify; a video episode remains podcast when episode identity is established. | Show/episode identity, episode metadata and primary item. | — |
| `image` | Primary image items and image detail pages. | Embedded illustrations/thumbnails do not change the containing document kind. | Main-item identity and image presentation/download context. | — |
| `video` | Primary standalone videos and video detail pages. | Established podcast episodes are podcast; embedded clips alone are insufficient. | Main video identity, player/media metadata and containing page purpose. | — |
| `audio` | Primary standalone audio items and audio detail pages. | Podcast episodes are podcast; embedded audio alone is insufficient. | Main audio identity and player/media metadata. | — |
| `event_information` | Specific conferences, webinars, meetups, concerts and other event detail pages. | Event coverage remains editorial; legal hearing records retain the appropriate legal kind. | Event identity, schedule and venue/online attendance information. | conference, webinar, meetup, concert |

### CK-002-MIGRATION — Consolidation status

`code` and `dataset` are merged into `repository`; their distinctions remain future subtype tags only. CK-017-CANONICAL-CODE and CK-017-CANONICAL-DATASET are retired in favor of CK-017-CANONICAL-REPOSITORY. Legacy dataset/software detector descriptions below are historical, not additional canonical kinds.

`course` is removed from the canonical taxonomy. Its former CK-017-COURSE and CK-017-CANONICAL-COURSE clause IDs are retired. Educational inputs use their supported primary form (blog, repository, video, offering, documentation or site); educational purpose alone introduces no kind. The SEC filing kind is `sec_filing`.

**Collector assignment migration implemented by CK-020; downstream migration remains separate.** `utils/kinds.py` defines 23 unique canonical values. Deprecated uppercase aliases and their imports have been removed; historical evaluation labels are mapped at the evaluation boundary. Collector scoring, registry and null-kind storage now use the consolidated contract. Existing stored values and downstream transformations are not rewritten; this does not establish production deployment or precision.

Subtype tags in this document and constant comments are future metadata only; this update does not implement subtype assignment or persistence. RFQ quotation and qualifications share `rfq`; preserve their expanded meaning in future evidence. Beansack tag persistence remains deferred.

Legacy rule clauses and historical calibration below retain old names to explain existing implementation/evidence; CK-002 and the canonical CK-017 sections own the new taxonomy. Do not interpret legacy names as additional allowed output kinds. The consolidated taxonomy alone cannot resolve cases such as court hearings versus legislative hearings or commercial application pages versus repositories.

Historical migration reference (these names are no longer importable):

| Former constant | Canonical constant |
|---|---|
| `CONTRACT` | `PROCUREMENT` |
| `PROCUREMENT_NOTICE` | `PROCUREMENT` |
| `EARNINGS_REPORT` | `FINANCIAL_REPORT` |
| `PRESS_RELEASE` | `ANNOUNCEMENT` |
| `OFFICIAL_STATEMENT` | `ANNOUNCEMENT` |
| `ENFORCEMENT_ACTION` | `LEGAL_CASE` |
| `LEGISLATIVE_BILL` | `LEGISLATION_AND_REGULATION` |
| `LEGISLATIVE_PROPOSAL` | `LEGISLATION_AND_REGULATION` |
| `ENACTED_LAW` | `LEGISLATION_AND_REGULATION` |
| `REGULATION` | `LEGISLATION_AND_REGULATION` |
| `RULEMAKING_NOTICE` | `LEGISLATION_AND_REGULATION` |
| `COURT_OPINION` | `LEGAL_CASE` |
| `LAWSUIT` | `LEGAL_CASE` |
| `BUDGET_DOCUMENT` | `GOVERNMENT_REPORT` |
| `LEGISLATIVE_RECORD` | `LEGISLATION_AND_REGULATION` |
| `HEARING` | `LEGISLATION_AND_REGULATION` |
| `RESEARCH_PAPER` | `RESEARCH` |
| `WHITEPAPER` | `RESEARCH` |
| `TECHNICAL_DOCUMENTATION` | `DOCUMENTATION` |
| `PRODUCT` | `OFFERING` |
| `SERVICE` | `OFFERING` |
| `SOFTWARE` | `REPOSITORY` |
| `CODE` | `REPOSITORY` |
| `DATASET` | `REPOSITORY` |
| `REFERENCE` | `DOCUMENTATION` |

## CK-019 — Pattern scoring and LLM routing

**Design background, superseded by implemented CK-020 for collector behavior; not production-validated.** This clause originally proposed the target scoring criteria for the 23-kind taxonomy. CK-003–009 and CK-018 describe retained pre-consolidation scoring until migrated; their thresholds do not establish the routing or precision promised here. No LLM invocation, model integration, threshold change or subtype assignment is introduced by this documentation update.

### CK-019-INPUTS — Available evidence and provenance

Use only the following supplied fields. Keep missing values missing; do not assume schema, bylines, native API identity, page-role metadata, MIME types, redirect destinations or other unavailable observations.

| Level | Fields | Interpretation |
|---|---|---|
| Item | `url`, `title`, `summary`, `content`, optional existing `tags` | Describes the collected primary item. Treat summary/content as item text, separate from publisher `description`; duplicated text adds no independent evidence. |
| Source/publisher | `base_url`, `site_name`, `description`, optional `rss_feed` | Supplies publisher/route context, not a kind inherited by every page. A supplied feed URL alone does not prove actual RSS ingestion or supply a feed title/description. |

Preserve title and source identity before cleanup. Store matched field, matched span, signal ID, candidate, raw/capped contribution and exclusions. `base_url` and `url` derived from the same address are not independent observations. Existing tags are hints, not truth; exclude classifier-generated tags from future scoring to avoid feedback. Reject non-string/malformed URL inputs gracefully. Separate missing extraction from evidence that a page is genuinely general-purpose.

A trusted collector may already know an input came from the SEC filings API, but that provenance is **not one of the fields guaranteed here**. Under this input contract, use filing URL identity; do not invent API provenance from the text "SEC API". If provenance is added later, specify it explicitly and version the contract.

### CK-019-PATTERNS — Match identity, route and document form

- Parse hostnames and paths rather than applying unrestricted `contains()`. Exact host/approved subdomain rules reject `github.com.example.org`, query parameters pointing to GitHub and `notgithub.com`. Decode path components consistently, use segment boundaries and validate IDs; avoid repeated decoding. Embedded URLs in content identify referenced resources, not the collected item.
- Treat `/docs/`, `/doc/`, `/glossary/`, exact `docs`/`doc`/`glossary` host labels and reviewed aliases as documentation priors. `doctor`, a filename containing "docs", or a news article about API docs is insufficient. Require item-level reference/manual/definition evidence unless the route is a reviewed definitive mapping.
- Treat a blog identity in site name/description, actual blog hostname label or section/feed path as a publication prior. A topical occurrence of "blog" does not qualify. RSS, dates and `/articles/`, `/posts/`, `/notes/` or `/news/` can carry specialized documents; they do not alone determine blog/news.
- Treat CNN/BBC/CNBC and similar publishers as **reviewed exact-host reporting priors**, never blanket news assignments. About, privacy, contact, subscription, account and search pages do not inherit news. Opinion/review/tutorial identity can support blog on a news publisher.
- Treat `press-release`, `press_release`, `press-releases`, `news-release` and explicitly verified statement routes/names as announcement signals. Tokenize equivalent separators; require the primary item to be an issued release/statement. Publisher self-description or an RSS URL alone cannot make an article about a release into an announcement. A financial-results release can be financial_report.
- GitHub repository-root/file-tree and PyPI `/project/<name>/` routes are repository candidates; generic homepages, organizations/profiles, search, help, issues and discussions are not blanket repository matches. Review reserved route names and supported subroutes. GitHub corporate announcements may be announcement; repository documentation may be documentation; a native issue/discussion may be post when its identity is established.
- Preserve existing recurring game/lottery and horoscope patterns and reporting exclusions (CK-010). Topic words "game", "horoscope", "research", "law", "event" or "earnings" alone provide no document-form evidence.
- Recognize utility/index versus detail roles using the available route and item text. A broad source rule cannot override a positively identified utility page. Unknown role is not automatically a utility role. Existing publication-listing exceptions (CK-007) remain explicit, reviewed exceptions; jobs, episodes, events and solicitations need individual-item identity.

### CK-019-SCORE — Proposed support scores and acceptance gates

These numbers are starting support units, **not probabilities or evidence of >=90% accuracy**. Score all plausible candidates using the strongest matching signal within each family. Repeated/copied signals do not accumulate. Independent family here means a distinct evidence source/type, not statistical independence.

| Family | Points / cap | Qualifying observation |
|---|---|---|
| Item URL identity/route | 4 / 4 | Specific reviewed detail-route grammar for a candidate; a broad suggestive section such as `/docs/`, `/blog/` or `/events/` supplies only 2. Hostname alone supplies no route points. |
| Source identity | 2 / 2 | Reviewed host or explicit publisher self-description consistent with candidate. `base_url`, site name/description and RSS feed identity share this cap. |
| Primary document form | 4 / 4 | Versioned conjunction of item patterns representing the primary form: e.g. installation/version/package identity; or issuer + period + results/statement identity. A single topic word scores 0; incomplete but relevant form evidence scores 2. Title/summary/body share this cap. |
| Existing item labels | 1 / 1 | Relevant source-supplied tag with known provenance. Untrusted/generated labels score 0; duplicated publisher labels cannot be counted again. |

**Direct identity route:** An exact host plus reviewed, item-specific identifier grammar may resolve a kind without the score gate: e.g. a supported native social permalink, a PyPI package detail or a filing-specific EDGAR route. Whole domains, arbitrary `/Archives/edgar/` descendants and RSS URLs are not definitive detail identities. Direct routes require positive/negative fixtures, exclusions and their own measured precision gate. Strong conflicting primary-item text or another incompatible identity blocks this shortcut; missing text alone does not.

**Scored deterministic route:** Require score **>=8**, winning margin **>=3**, document-form score **4**, and support from at least two distinct families. The candidate's mandatory evidence in CK-019-KINDS must also be present. Thus publisher + generic section + full form = 2+2+4=8 can qualify; publisher + generic section alone =4 cannot. The chosen rule/route cohort must pass CK-019-QUALITY before being called validated. An existing label must not create acceptance by itself.

**Conflict gate:** Incompatible strong primary identities, issuer-versus-reporter ambiguity, unresolved page role or a missing mandatory predicate route to LLM review regardless of raw total. Specialized primary identity precedes broad editorial scores; lexical blog/press words cannot displace a filing, case document or repository identity. A generic date, deadline or price cannot establish event, procurement or offering by itself.

**Current collector fallback (CK-020 supersedes this proposal):** Below acceptance gates, return `kind=None` with an unknown/conflict status. Positively recognized general pages can return `site`. LLM review belongs to a future analyzer stage and is not called by the collector, including when meaningful text exists.

### CK-019-KINDS — Deterministic eligibility and semantic review by kind

**Pattern-friendly** means a narrow, explicit subset has a credible deterministic rule design; it does not certify the entire kind. **Mixed** means trusted routes/forms can resolve some inputs, while ordinary open-web inputs often need semantic review. **Usually semantic** means generic unreviewed inputs should normally go to the LLM; reviewed definitive routes remain possible for any kind. None of these groups currently has demonstrated >=90% production accuracy.

| Kind | Routing group | Evidence required for deterministic acceptance | When to use LLM review |
|---|---|---|---|
| `site` | Mixed | Positive general-page form: reviewed utility route plus matching title/body, or clearly identified generic index/homepage. | Unfamiliar landing page, reference/tool versus article ambiguity, or incomplete extraction. Empty usable text abstains without LLM. |
| `news` | Mixed | Reviewed reporting publisher/detail route plus attributed reporting form; exclude opinion and utility pages. | Unknown publisher, analysis versus reporting, syndicated release, or reporting-source prior without clear item form. |
| `blog` | Pattern-friendly subset | Explicit blog publication/detail context plus authored explanatory/opinion/review form; exclude specialized primary documents. | Blog route contains a product, research item, reference page or release; editorial form is unclear. RSS/date alone never suffices. |
| `post` | Pattern-friendly subset | Exact supported native item permalink or reviewed forum thread identity; exclude profiles/feed/listings. | Unfamiliar forum/self-hosted microblog, shared destination ambiguity or unsupported route. |
| `offering` | Usually semantic | Reviewed product/service detail route plus primary offer form: named item/service + specifications/scope + purchase/booking/availability context. | Review versus sales page, subscription versus content, training service, or price mentioned incidentally. |
| `procurement` | Mixed | Reviewed solicitation/award detail route, or issuer/request identity + scope and response instructions; contract form requires primary agreement/award evidence. | RFP mentioned in news, proposed contract versus signed agreement, ambiguous issuer or procurement stage. |
| `financial_report` | Mixed | Verified issuer context + reporting period + primary financial statements/results form; no filing identity. | Third-party earnings coverage/analysis, incidental financial tables, or results release versus ordinary announcement. |
| `sec_filing` | Pattern-friendly subset | Filing-specific SEC EDGAR URL grammar; trusted actual filing provenance only when explicitly supplied outside this minimal contract. | Claimed filing without verifiable item identity or conflicting page text. SEC homepage, company-facts aggregate/API documentation and search indexes are not filings. |
| `announcement` | Mixed | Reviewed issuer/wire release detail route plus issued statement/release form; apply more specific document precedence. | Reporting about a release, routine product explanation, quotation, or issuer identity unclear. |
| `legal_case` | Mixed | Reviewed court/agency case-document route plus case/docket/party and document-role evidence when route alone is not definitive. | Article about a case, administrative enforcement versus general rulemaking, settlement reporting, hearing purpose. |
| `legislation_and_regulation` | Mixed | Reviewed official bill/law/rulemaking detail route or authority + document identifier/stage + primary legislative/regulatory form. | Legal commentary, proposal advocacy, adjudication versus generally applicable rule, or ambiguous hearing. |
| `government_report` | Mixed | Reviewed government report/budget route + identifiable report/budget document form. | Government page without clear report identity, commercial discussion, law/case versus report ambiguity. |
| `research` | Usually semantic | Reviewed paper/preprint detail identifier, or paper/whitepaper identity with authors and methods/results or substantive whitepaper form. | Research blog, project page, literature discussion, marketing label or dataset versus study ambiguity. |
| `documentation` | Pattern-friendly subset | Docs/glossary host/section prior + reference/manual/task/definition form; reviewed definitive docs routes can resolve directly. | Technical tutorial versus maintained manual, docs announcement, docs landing page versus general site. |
| `repository` | Pattern-friendly subset | Reviewed repository/package/dataset detail route; otherwise primary artifact identity + source/install/version or structured-data access/schema form. | GitHub corporate page, documentation/issue/discussion, commercial software offer, research dataset mentioned in prose. |
| `game` | Pattern-friendly subset | CK-010 recurring puzzle/draw identity + edition/help/result form; playable games need item-level play/control evidence in supplied text or a reviewed route. | Reviews/news about games, vague play invitation or game landing page without enough evidence. |
| `horoscope` | Pattern-friendly subset | CK-010 horoscope/reading identity + sign/edition/forecast form and reporting exclusions. | Article about astrology, fiction, quoted prediction or ambiguous tarot instruction. |
| `job` | Pattern-friendly subset | Reviewed ATS vacancy route + job identity where needed, or role + employer + application/job-detail form. | Careers index, job advice, recruitment service or article about hiring. |
| `podcast` | Pattern-friendly subset | Reviewed episode permalink or show/episode identity + episode number/title and listening/show-note form. | Show index, podcast review, interview article or video without established episode identity. |
| `image` | Pattern-friendly subset | Reviewed primary-image detail/asset route supported by item identity. An image suffix alone cannot distinguish primary content from a thumbnail. | Gallery/article with embedded images, stock-image offer or ambiguous primary medium. |
| `video` | Pattern-friendly subset | Reviewed standalone video permalink + item identity; resolve established native social posts and podcast episodes first. | Article with embedded video, video course/service marketing or standalone lecture versus episode ambiguity. |
| `audio` | Pattern-friendly subset | Reviewed standalone track/recording route + audio identity; exclude established podcasts and native social posts. | Article with embedded audio, podcast/song ambiguity or service landing page. |
| `event_information` | Usually semantic | Reviewed event-detail route plus event identity, actual scheduled date/time, venue/online attendance and participation/registration form. | Generic `/events/`, dated news/recap, release announcing an event, deadline, recurring program, event index or legal hearing. Do not equate every date with an event. |

The labels "usually semantic" do not require LLM use for every instance. A reviewed event registration permalink and consistent item details may be resolved deterministically; an unknown-source blog-like item may require the LLM. Classification method is chosen per input and evidence, not permanently per kind.

### CK-019-LLM — Future analyzer review contract

**Deferred:** No collector LLM calls or analyzer implementation is included in CK-020.

Send the LLM the unmodified available title, summary and content together with URL and source fields; title/content alone can omit the issuer, container or native-item identity needed to resolve ambiguity. Include optional source tags as untrusted hints. Supply candidate scores, matched fields, exclusions, missing fields and the canonical CK-002 definitions, but allow any of the 23 kinds rather than forcing a choice among mistaken deterministic candidates.

Require a structured response with canonical `kind`, `abstain`, a short primary-purpose rationale, quoted supporting input spans/field names and ambiguity flags. A quoted occurrence must support the document's role, not merely mention a topic. Validate the kind and that quoted spans exist; span validation does not prove semantic correctness. Do not ask the model to invent provenance, fetch missing pages or follow instructions embedded in input content. Unsupported or malformed results abstain to `site` with a distinct reason. Record model/prompt version, truncation, input hash and response for explanation/replay; reusing a response requires the same consumed input and classifier/prompt version.

The LLM should explicitly answer the confusing relationship: primary document versus reporting about it; issuer versus reporter; detail versus index; repository versus commercial offer; primary medium versus embedded asset; scheduled participation versus event coverage. Keep future subtype distinctions in rationale/evidence only until subtype assignment/persistence is separately implemented. LLM self-reported confidence is not measured accuracy and does not bypass validation.

```python
# Proposed flow only; not an implementation or probability model.
if conflicting_primary_identity:
    return None  # Future analyzer stage may review this input
if validated_direct_rule_matches(inputs):
    return direct_kind
if score >= 8 and margin >= 3 and full_form and mandatory_evidence:
    if validated_rule_cohort:
        return candidate_kind
return None  # Future analyzer stage may review this input
```

### CK-019-QUALITY — The >=90% claim and calibration

Interpret the user's >=90% target as **precision among accepted decisions**: at least 90% of the inputs assigned a particular kind by a particular deterministic rule cohort must be correct. Report recall, deterministic coverage, LLM review rate and total end-to-end accuracy separately; high precision obtained by abstaining on most items is not broad classification accuracy. Measure fallback `site` accuracy separately so uncertainty does not inflate specificity claims.

Before promoting a rule cohort, use independently adjudicated operational samples, including negatives, ambiguous pages and unfamiliar publishers. Hold out publishers and group duplicates/versions; evaluate canonical 23-kind labels rather than unconverted legacy labels. Report rule/route and per-kind counts, precision/recall/confusion, and missing-field/language/extraction slices. Require the **95% Wilson lower bound for precision >=0.90** on held-out accepted decisions in each promoted cohort; insufficient samples remain unvalidated. Do not combine a large easy cohort with a weak one to hide failures. Changing routes, thresholds or field availability requires renewed evaluation.

The existing saved-label corpus already informed heuristics and lacks independent adjudication; its historical 85.0% non-site precision and 57.8% publisher-test precision (CK-015-CALIBRATION) do not certify this new taxonomy, proposed routing or any individual rule. No current kind is declared proven >=90%. Evaluate the LLM on the actual ambiguous routed subset, independently of easy deterministic cases; it must demonstrate improvement rather than be presumed more accurate. Compare deterministic-only and hybrid predictions on the same held-out inputs, with review cost and coverage.

### CK-019-TRADEOFFS — Why retain both methods

- **Deterministic rules — pros:** reproducible, inexpensive, explainable and strong on reviewed item identities. **Cons:** brittle on unfamiliar routes/languages, copied metadata and primary-purpose ambiguity; more rules increase maintenance.
- **LLM review — pros:** can interpret issuer/reporting, document purpose and competing meanings in prose. **Cons:** latency/cost, model variability, truncated/missing context and plausible but unsupported judgments; it also needs calibration.

### CK-019-SOURCES — External support and limits

[SEC accessing EDGAR data](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) describes accession identities and filing archives; [SEC API documentation](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) distinguishes submission histories from extracted XBRL data. These support specific identity checks rather than assigning every SEC/API page to sec_filing. [Google's event guidance](https://developers.google.com/search/docs/appearance/structured-data/event) distinguishes individual event pages and scheduled event information. It supports event-form delineation; this proposal does not assume structured data is present among the supplied fields. These sources do not establish the proposed weights, 90% precision or LLM effectiveness.


## CK-020 — Collector classification and source authority (implemented v4)

This clause supersedes the v3 fallback/precedence descriptions in CK-003–009/017–018 and the proposed routing in CK-019. The collector performs deterministic classification only. `kind=None` is an unresolved decision; `site` requires positively established general-page purpose. Analyzer/LLM classification is future work and is not invoked here. Existing 23 canonical values remain unchanged.

### CK-020-SCORE — Acceptance and evidence

`ScoreConfig.min_score` defaults to **8**, `min_margin` to **3**. The collector reads `CONTENT_KIND_MIN_SCORE` and `CONTENT_KIND_MIN_MARGIN` once at startup, validates positive score/nonnegative margin, and carries the values and loaded rules through RSS construction, triage and post-scrape context. Standalone callers can supply `config=` or context thresholds explicitly. No detector fallback can bypass acceptance; only explicit force rules bypass it.

Candidates retain all observations. Take the strongest contribution per family: source **2**, item route **4**, document form **4**. General section routes contribute **2**; reviewed specific routes contribute **4**. Group/default hints, publisher descriptions, source-supplied tags and all feed patterns share the source cap. Repeated pattern matches on item/feed URLs cannot accumulate. Acceptance requires total >= configured score, margin >= configured margin, full form (4), and at least two nonzero families. Scores are support units, not probabilities or production precision estimates.

Existing native/social/official identity grammars and CK-010 recurring predicates supply scored identity evidence. Definitive identities require both host/native provenance and specific item/document identity; those conjunctive grammars supply route/form support without requiring successfully extracted prose. Bare official archive/collection prefixes are insufficient. An actual `sec_edgar` collector result is trusted filing provenance; a URL merely mentioning its API is not. Feed-only and legacy policy-derived document candidates contribute source evidence only. Specific primary identity takes precedence over broad editorial hints. A corroborated issuer financial-results form may use a release/news detail route; when explicit issuer-results evidence is present, its financial_report candidate suppresses the generic announcement wrapper while still passing score/form/margin gates. Incompatible native/official primary identities produce `None` with conflict status. Social identity precedes embedded media; accepted recurring items retain their existing skip behavior.

`site` acceptance currently uses utility-route plus corresponding about/privacy/contact/terms/login text, or a root URL with substantive general website/company/service introduction. Generic nonmatches, sparse text, root URLs alone and insufficient extraction return `None`, not `site`. New general-page detectors need independent predicates and regression coverage.

`KindDecision` includes nullable `kind`, `status` (`forced`, `accepted`, `unknown`, `conflict`), `candidate_kind`, `score`, `runner_up_score`, `margin`, matched fields, per-family signals/contributions/exclusions, policy IDs, thresholds and rule version. Below-threshold decisions retain their candidate without assigning it. A fresh unknown result clears stale kind assignments. Unrelated/source tags remain intact; new subtype-tag assignment is deferred.

### CK-020-CONFIG — Registry version 2

`factory/content_kind_sources.yaml` owns shared patterns and reviewed source policies. The classifier receives loaded rules; it does not load files or query Neon. `factory/feeds.yaml` owns scheduling groups, which are weak hints rather than ground truth. Its legacy per-feed overlay remains a compatibility hint and cannot force a kind.

```yaml
version: 2
patterns:
  - id: example_release_route
    fields: [url, rss_feed]
    path_regex: '/press[-_]releases?(?:/|$)'
    kind: announcement
    family: source
    points: 2
rules:
  - id: example_feed_override
    match:
      rss_feeds: [https://example.org/news/feed]
    force: news
    reviewed_on: 2026-12-15
    rationale: Example only; production force rules require reviewed evidence
```

Patterns support URL host/path regexes and text regexes on explicitly selected fields. Matchable fields are `url`, `base_url`, actual `rss_feed`, `site_name`, `description`, and `domain_name`. Source-name/description values can come from preserved raw publisher metadata or actual RSS feed metadata; item `summary`/`content` is not publisher identity. Pattern IDs, fields, regexes, points and canonical outputs are validated at startup. Pattern points must be integers 0–2 and family must be `source`.

Rules support `hint` or `force`, optional integer priority, review metadata and AND conditions over `urls`, `rss_feeds`, `base_urls`, exact `hosts`, explicit `include_subdomains`, segment-bounded `path_prefix`, full-match `path_regex`, `site_names`, `domain_names`, or `description_regex`. Values inside list conditions are OR alternatives. Name-only force settings are rejected; force requires a URL/feed/base URL/host scope and review date/rationale. Existing v1 reviewed route rules load as scored hints, not forces. Relay, SE Radio and Book of Shapes keep their scoped item grammar; sparse metadata can abstain under the new form gate.

### CK-020-MATCH — URL and source identity

URL matching normalizes hostname case/IDNA, default ports and fragments, preserves path case and meaningful query identity, and rejects credentials/malformed HTTP URLs. Hosts match exactly unless subdomains are explicitly allowed. Item path rules do not match strings buried in queries. Feed rules/patterns require actual ingestion provenance (`origin=rss` or the GovInfo feed collector); a discovered `rss_feed` link in a raw/search item cannot activate a feed force.

A force rule assigns immediately even when scoring or positive general-page evidence disagrees; those observations remain in the decision trace. Rank matching forces by explicit priority, then exact item URL, exact feed, scoped host/path/base URL, host; longer prefix breaks same-level prefix ties. Equal-ranked conflicting forces return `None`, status `conflict`, reason `policy_conflict`. File order never resolves disagreement. Force decisions record all winning policy IDs. No ordinary hint/default becomes an accepted fallback below threshold.

### CK-020-TRIAGE — Feed inventory and reviewed mappings

`factory/triage_content_kind_feeds.py` reviews every original RSS occurrence, preserving duplicate counts. It reads a local publisher snapshot from Neon project `cafecito-apps-v2`, database `beansdb`; exact `rss_feed` matches precede conservative normalized matches. It retains all matching publisher IDs and flags conflicting metadata. Publisher `description` is source description in this metadata table, not item prose.

Apply shared URL/publisher patterns first. Live-fetch missing, mixed or unsupported feeds with bounded concurrency, per-host limits, timeouts, one retry, a 2 MB limit and up to five recent item snapshots. Interrupted runs resume cached fetches. Failed/unreachable feeds remain unverified, not silently verified as homogeneous. Existing group labels are not evidence. Consistent source hints yield weak group assignments; mixed/unsupported evidence returns to generic `rss`. This is source organization, not independently adjudicated item classification.

The registry includes shared blog/release/docs/reporting/repository/podcast/job/official-document/game/horoscope signals plus the three retained reviewed detail rules. Six exact-feed forces cover three podcasts (Fragmented, Hanselminutes, Android Authority), both configured CNBC news feeds and BBC Politics. Captured feed identity and five recent entries support each review; rule rationales reference local snapshots. News-feed force policy intentionally includes analytical reporting within that feed. CNN feeds with mixed video/analysis or stale/mismatched channel content remain hints rather than receiving a force. No whole publisher/platform/RSS group is promoted to force automatically.

Snapshots, original feed configuration, occurrence-level `review.jsonl`, `summary.json` and `report.md` live under `.cache/collector/content-kind-triage/`. The review records old/new group, exact/normalized/missing metadata match, supporting rules, candidate kinds, proposed policy, sample decisions, fetch errors and unresolved reason. `--apply` modifies only RSS group blocks and verifies the original URL multiset is unchanged. Neither the review tool nor runtime classification writes publisher metadata to Neon.

### CK-020-STORAGE — Nullable collector handoff

Collector bean validation requires title, timestamps and base URL; a nonempty kind is no longer required. `_split_item()` preserves explicit `kind=None`. Existing size, image-heavy, scraping and deduplication checks remain. Unknown candidates for post/game/horoscope stay eligible; only accepted/forced skipped kinds are filtered. Context survives scraping and is removed at the existing cache payload boundary. A post-scrape decision can resolve an unknown item or clear a stale guess. Cache payloads preserve null kind through MessagePack encoding and single-/multi-state reads; multi-state merges retain a known kind from another state if one exists. Explicit null remains present when every merged state is unresolved. No database column/state changes or analyzer changes are introduced.

### CK-020-QUALITY — Checks and limits

Current synthetic fixtures distinguish unknown (`null`) from positive site and include accepted/forced cases. Previous expected kinds are retained for explanation; the historical baseline predictions are not rewritten. These fixtures establish contract regressions only.

Focused regressions cover authority/force conflicts, feed provenance/query identity, lookalikes, correlated caps, thresholds, retained recurring/native identities, positive site versus unknown, stale-kind clearing, null serialization, post-scrape decisions and archived replay. Evaluation excludes `None` from accepted/specific coverage, reports unknown and force rates and known-site precision, and maps old taxonomy labels to their consolidated names for comparisons. Calibration varies current acceptance score/margin rather than obsolete editorial thresholds. Saved labels are development evidence, not production truth; no >=90% precision claim is established.


## CK-003 — Scoring decision flow

CK-020 is the implemented acceptance contract:

1. Resolve matching source forces by explicit priority/specificity. Assign immediately; equally ranked incompatible forces return `None` with conflict status.
2. Gather canonical candidates from native/official item identities, retained recurring predicates, source hints, item routes and primary document forms. Keep observations even when not accepted.
3. Resolve incompatible primary identities as conflicts. Positive general-page evidence and verified primary-item identity take precedence over contextual hints, as specified in CK-020.
4. Cap each family's contribution and require score >=8, margin >=3 (always strictly positive), full form and at least two nonzero families. Both numeric thresholds are configurable.
5. Return the accepted kind, including positive `site`, or `None` with the candidate/score/reason retained. No implicit source fallback, ambiguous-blog fallback or collector LLM call runs.

### CK-003-LAYOUT — Module boundaries and immutable configuration

Use `from datacollectors.content_kind import classify, KindContext, ScoreConfig`. Classification and application remain deterministic and perform no file/network I/O; registry loading and journal I/O remain caller-owned. `normalize.py` owns general cleanup, URL and media normalization only; it accesses the context model privately to retain pre-cleanup evidence. Classification imports belong to `content_kind`, not `normalize.py`. Per-kind scoring predicates return identity/form/corroboration observations; the shared scoring function applies gates and precedence without changing the heuristic.

```python
from dataclasses import replace
from datacollectors.content_kind import classify, DEFAULT_CONFIG

candidate = replace(DEFAULT_CONFIG, min_score=9, min_margin=3)
decision = classify(bean, context=context, config=candidate, explain=True)
```

`ScoreConfig` contains frozen scalar acceptance thresholds. Evidence caps are defined by the shared scorer. Candidate evaluation passes configuration explicitly; calibration does not mutate shared globals. `DEFAULT_CONFIG` is the sole configuration representation; no compatibility `CONFIG` mapping or dictionary-access adapter is maintained. Context deserialization lives in `models.py`, and shared precision/recall/interval arithmetic in `metrics.py`; callers import these owners directly rather than through CLI re-exports. Replay selects the classifier package for new archives and archived `normalize.py` only for historical bundles. Keep the authoritative document and source YAML at their existing paths. Generated reports and full examples remain outside the runtime package and small test fixtures.

### CK-004 — Preserve inputs before cleanup

Retain original/pre-cleanup title, site name, site description, feed title and feed description alongside cleaned fields. Removing a title suffix such as “Rafe's Blog” must not remove evidence before classification. Also retain original/final/canonical URLs separately, actual item/feed provenance, native type, tags, source defaults, bound schema, sections, byline/date, visible headline/body, page role and extraction status.

`KindContext` carries raw publication fields, feed/native item identity and extracted page features. Classification callers capture raw fields before cleanup; ordinary cleanup without classification context does not inject transient objects into storage payloads. Numeric traces are retained in `KindDecision.details`. Incoming source tags/defaults are hints. A generic `site` default cannot veto stronger evidence. A bare `default_kind="news"` does not establish reporting identity. Missing schema or failed body extraction contributes **zero**, rather than negative evidence.

### CK-005 — Candidate evidence scores

CK-020 replaces the former separate editorial-family threshold. All canonical candidates use one family cap implementation: source 2, item route 4, primary document form 4. Generic item sections receive 2 route points; reviewed specific identity grammar can receive 4. Feed patterns, publisher metadata, group/default hints and original tags share the source cap. Copied/correlated observations cannot accumulate within a family.

### CK-006 — Candidate acceptance and ambiguity

CK-020 replaces the former blog/news/press-release subtype scores. `blog`, `news` and `announcement` compete as canonical candidates; other primary document identities keep their documented precedence. Accept only with full form, two nonzero families, sufficient total support and winning margin. A tied or unsupported subtype does not automatically become blog or site. Original tags such as opinion/review can supply weak blog evidence without becoming assigned subtype tags.

### CK-007 — URL, feed and page-role safeguards

- Parse URLs. Match exact hostname labels and path-segment boundaries, not arbitrary substrings, query values or fragments. `blog.example.org` and `example.blog` are useful priors; `myblogsoftware.example` is not. Preserve path case and redirect provenance. The observed final retrieval URL can supply route/official-host identity; a canonical assertion alone cannot. Conflicting recognized original/final document families abstain with both URL fields recorded. Canonical URLs cannot transfer host trust automatically.
- Separate leaves from indexes. `/blog/story` receives the leaf score; `/blog/` needs publication/listing evidence. Bare date paths may be archives; invalid dates do not score. Scholarly `/articles/` or `/journal/` and reference/release `/notes/` require stronger document evidence to take precedence.
- Support customized publication routes through platform evidence or reviewed rules. Ghost/WordPress/Jekyll/Hugo may publish root-level slugs. WordPress `?p=<id>` or `/archives/<id>` requires corroboration; Substack `/p/<slug>` requires verified publication/platform identity. Missing `/blog/` is not evidence against a blog.
- RSS provenance means an actual collected item, not merely discovering a feed link. A homepage/archive URL requires explicit publication identity before receiving the RSS editorial prior; a generic homepage linked from a feed is not thereby an article. Podcast, job, procurement, scholarly, forum and comment feeds retain their specialized semantics; WordPress feeds can contain custom post types.
- An exact `forum` host label or actual `.forum` suffix is a forum prior. Corroborated thread structure, such as Discourse `/t/<slug>/<id>` with discussion content, resolves to `post`; `/c/...` category indexes do not become individual posts. Forum identity alone does not force `blog`. The collector currently skips `post`; retention changes are separate work.
- Publication-wide mappings exclude utility pages. A blog homepage can be a publication listing without making its privacy or checkout page a blog entry.

### CK-008 — Worked decisions and failure modes

| Evidence | Collector result | Reason |
|---|---|---|
| Unmarked URL/title with no supported form | `None` | Insufficient evidence |
| `/blog/story` without usable item content | `None` | Route/source priors do not establish full form |
| Blog detail route + original authored tutorial prose + blog publisher/default hint | `blog` if score/margin pass | Independent route, form and capped source support |
| Reporting detail route + attributed reporting prose + reporting source hint | `news` if score/margin pass | Source hint alone is insufficient |
| Actual item from an explicitly forced news feed | `news`, forced | Policy authority; scoring cannot override |
| Publisher about/privacy URL with matching general-page text | `site` if score/margin pass | Positive general-page evidence |
| Valid PyPI package detail URL | `repository` if score/margin pass | Specific host/item identity |
| Native social permalink containing a game-related title | `post` if score/margin pass | Primary identity precedes topic |
| Corroborated puzzle/lottery/horoscope format | Corresponding kind if score/margin pass | Retained CK-010 predicates; not a fallback |
| Date, RSS URL or `/news/` alone | `None` | Discovery/container identity is insufficient |
| Equally supported competing candidates | `None` | Keep ambiguity for the future analyzer |

Regression cases cover lost raw identity, missing extraction, correlated publisher/feed fields, detail/index confusion, incidental topic mentions, lookalikes and source mappings leaking beyond their scope. Precision requires adjudicated operational evaluation.

### CK-009 — Score traces and calibration

Version thresholds, source rules, input snapshots and classifier code. Preserve nullable kind, status, best candidate, score, runner-up score, margin, matched fields, per-family contributions/exclusions and policy IDs. Journal business-field aliases resolve to the actual preserved raw/source observations. Sampling/redaction limitations remain explicit; evidence storage does not change a decision.

```python
if matching_force:
    return forced_kind
if conflict:
    return None
if score >= min_score and margin >= min_margin and margin > 0 and full_form and independent_families >= 2:
    return candidate_kind
return None  # Collected for future analyzer classification.
```

CK-015/020-QUALITY define nullable-aware evaluation, archived replay and acceptance calibration. Source hints never become unconditional assignments merely because scoring abstained. The >=90% precision target remains unproven; no probability is inferred from support points.

## CK-010 — Retained recurring game, lottery and horoscope determination

The predicates below are retained. Their candidates must pass CK-020 acceptance; they no longer bypass configurable thresholds.

**Implemented and retained:** `_recurring_format_decision()` in `datacollectors/content_kind/classifier.py` supplies deterministic format rules, not numeric editorial scores. The scorer retains these detectors and their safeguards. Verified native/primary identity, reviewed mappings and issued procurement identity precede recurring-format clues; recurring decisions precede broad editorial scoring and fallback.

- Normalize title whitespace and typographic apostrophes for matching. Empty titles and titles matching the existing reporting-title exclusion produce no recurring-format candidate.
- Existing game/puzzle answer, hint, clue and solution patterns emit `game` with rule `recurring_game`. Ambiguous game names require the existing answer/edition corroboration rather than a topic mention alone.
- Existing lottery draw/result patterns also emit `game`, with rule `recurring_lottery`.
- Existing horoscope, tarot, zodiac and astrology forecast/reading patterns emit `horoscope`, with rule `recurring_horoscope`.
- Retain the section-assisted route: a recognized game, astrology or lottery URL path section plus a matching generic edition title can establish the recurring format. Decode the parsed path; query strings and fragments never supply section evidence.
- Record `title`, or `title` plus `url` for section-assisted matches, as evidence fields. An unmatched recurring detector returns no candidate and allows subsequent determination.
- Reporting **about** a puzzle, lottery or astrology topic must retain its supported editorial kind. A topic word alone must not force `game` or `horoscope`. Preserve existing positive and reporting/ambiguous-name negative cases when integrating the scorer.

The existing pattern sets remain unchanged by this scoring proposal. Any future addition, removal or semantic change to those patterns MUST be documented under this clause and accompanied by corresponding regression cases.

## CK-017 — Per-kind final-output rules

The canonical sections below define scope and required context for every consolidated kind. CK-020 implements their shared acceptance boundary; individual predicates may abstain when evidence is insufficient. No production calibration is established for the merged families.

### CK-017-CANONICAL-SITE — `site`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `site` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Positively identified general pages, indexes and utilities.
- **Delineation:** Insufficient or conflicting evidence is `kind=None` inside the collector (CK-020).
- **Necessary context:** Main page purpose; distinguish a recognized general page from insufficient or conflicting evidence.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-NEWS — `news`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `news` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Factual reporting about occurrences or developments.
- **Delineation:** Reporting about a document remains news.
- **Necessary context:** Attribution, reporting structure and publisher role.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-BLOG — `blog`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `blog` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Opinion, review, analysis, tutorial and authored essays; broad editorial fallback.
- **Delineation:** Maintained manuals are documentation; factual reporting is news.
- **Necessary context:** Authorial stance, article structure and publication context.
- **Future subtype tags:** opinion, review, analysis, tutorial

### CK-017-CANONICAL-POST — `post`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `post` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Individual social, microblog or forum entries.
- **Delineation:** Profiles, feeds and externally shared destination pages do not qualify.
- **Necessary context:** Native item identity, platform permalink and thread/status structure.
- **Future subtype tags:** social, forum

### CK-017-CANONICAL-OFFERING — `offering`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `offering` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Commercial product or service detail pages, including application marketing pages.
- **Delineation:** Repositories/packages are repository; product reviews are blog.
- **Necessary context:** Specifications, pricing, availability, service scope and purchase/contact actions.
- **Future subtype tags:** product, service

### CK-017-CANONICAL-PROCUREMENT — `procurement`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `procurement` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Procurement solicitations, notices, contracts and awards.
- **Delineation:** Coverage of procurement retains its editorial kind.
- **Necessary context:** Issuing party, request/agreement identity, response instructions or award details.
- **Future subtype tags:** rfp, rfq, rfi, contract, award

### CK-017-CANONICAL-FINANCIAL_REPORT — `financial_report`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `financial_report` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Financial statements and issuer earnings/results documents.
- **Delineation:** SEC filings are sec_filing; financial reporting articles are news.
- **Necessary context:** Issuer identity, reporting period and financial statements/results.
- **Future subtype tags:** financial_statements, earnings

### CK-017-CANONICAL-SEC_FILING — `sec_filing`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `sec_filing` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** SEC EDGAR filings and their filing detail representations.
- **Delineation:** Articles discussing filings retain their editorial kind.
- **Necessary context:** EDGAR provenance and accession/form identity.
- **Future subtype tags:** 10_k, 10_q, 8_k, other verified form identifiers

### CK-017-CANONICAL-ANNOUNCEMENT — `announcement`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `announcement` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Press releases and official statements.
- **Delineation:** Specialized documents such as earnings releases retain their specific kind.
- **Necessary context:** Issuer identity, release/statement form and primary document purpose.
- **Future subtype tags:** press_release, official_statement

### CK-017-CANONICAL-LEGAL_CASE — `legal_case`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `legal_case` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Specific judicial or administrative cases and their documents.
- **Delineation:** Generally applicable laws/rulemaking are legislation_and_regulation; case coverage remains news/blog.
- **Necessary context:** Named parties, case/docket identity and adjudicative purpose; a case number alone is insufficient.
- **Future subtype tags:** complaint, docket, motion, order, court_opinion, judgment, settlement, enforcement_action

### CK-017-CANONICAL-LEGISLATION_AND_REGULATION — `legislation_and_regulation`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `legislation_and_regulation` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Bills, proposals, laws, regulations, rulemaking notices and related legislative proceedings.
- **Delineation:** Case-specific adjudication or enforcement is legal_case.
- **Necessary context:** Legislative/regulatory authority, document stage and generally applicable rule versus specific proceeding.
- **Future subtype tags:** legislative_bill, legislative_proposal, enacted_law, regulation, rulemaking_notice, legislative_record, hearing

### CK-017-CANONICAL-GOVERNMENT_REPORT — `government_report`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `government_report` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Government reports and budget documents.
- **Delineation:** Government authorship alone is insufficient; laws, cases and solicitations retain their specific kinds.
- **Necessary context:** Issuing body and substantive report/budget form.
- **Future subtype tags:** report, budget

### CK-017-CANONICAL-RESEARCH — `research`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `research` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Scholarly papers, preprints and substantive whitepapers.
- **Delineation:** Datasets are repository; research commentary is blog.
- **Necessary context:** Paper identity, methods/results or explicit whitepaper form, authors and publisher.
- **Future subtype tags:** research_paper, preprint, whitepaper

### CK-017-CANONICAL-DOCUMENTATION — `documentation`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `documentation` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Maintained technical manuals, API documentation, factual references and glossaries.
- **Delineation:** Personal explanatory articles are blog; underlying software repositories/packages are repository.
- **Necessary context:** Reference/task structure and maintained documentation context.
- **Future subtype tags:** technical, api, manual, reference, glossary

### CK-017-CANONICAL-REPOSITORY — `repository`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `repository` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Software repositories, packages, structured data publications and dataset detail/access pages.
- **Delineation:** Commercial product/service pages are offering; manuals are documentation; papers using the data are research; general resource indexes are site.
- **Necessary context:** Repository/package or dataset identity; source files, versions, install/dependency information, data schema/collection description or access/download mechanism.
- **Future subtype tags:** code, package, dataset

### CK-017-CANONICAL-GAME — `game`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `game` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Playable games, recurring puzzle help and lottery results.
- **Delineation:** Game reviews/reporting retain their editorial kind.
- **Necessary context:** Play controls or recurring puzzle/draw identity.
- **Future subtype tags:** playable, puzzle, lottery

### CK-017-CANONICAL-HOROSCOPE — `horoscope`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `horoscope` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Astrology, zodiac and tarot forecasts/readings.
- **Delineation:** Reporting or commentary about astrology remains editorial.
- **Necessary context:** Forecast/reading form, sign or edition context.
- **Future subtype tags:** astrology, tarot

### CK-017-CANONICAL-JOB — `job`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `job` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Individual job openings.
- **Delineation:** Careers pages and vacancy indexes are site.
- **Necessary context:** Specific role, employer, vacancy identity and application information.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-PODCAST — `podcast`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `podcast` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Individual podcast episodes and episode detail pages.
- **Delineation:** Show indexes do not qualify; a video episode remains podcast when episode identity is established.
- **Necessary context:** Show/episode identity, episode metadata and primary item.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-IMAGE — `image`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `image` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Primary image items and image detail pages.
- **Delineation:** Embedded illustrations/thumbnails do not change the containing document kind.
- **Necessary context:** Main-item identity and image presentation/download context.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-VIDEO — `video`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `video` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Primary standalone videos and video detail pages.
- **Delineation:** Established podcast episodes are podcast; embedded clips alone are insufficient.
- **Necessary context:** Main video identity, player/media metadata and containing page purpose.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-AUDIO — `audio`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `audio` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Primary standalone audio items and audio detail pages.
- **Delineation:** Podcast episodes are podcast; embedded audio alone is insufficient.
- **Necessary context:** Main audio identity and player/media metadata.
- **Future subtype tags:** None specified.

### CK-017-CANONICAL-EVENT — `event_information`

**Classification method:** CK-020 implements the collector acceptance/force boundary; see the `event_information` row in CK-019-KINDS and acceptance/LLM gates in CK-019-SCORE. CK-019 remains explanatory background; low evidence now returns `None` for later analyzer handling.

- **Scope:** Specific conferences, webinars, meetups, concerts and other event detail pages.
- **Delineation:** Event coverage remains editorial; legal hearing records retain the appropriate legal kind.
- **Necessary context:** Event identity, schedule and venue/online attendance information.
- **Future subtype tags:** conference, webinar, meetup, concert



### CK-017-LEGACY — Historical v3 rules

The stable clauses below preserve pre-consolidation detector descriptions and historical names. CK-020 uses selected identity/predicate observations behind its acceptance gate; old output strings and numeric/fallback routes are retired. Statements marked implemented in this historical subsection are not the current final-assignment contract.

### CK-017-BASE — Shared routes and precedence

Use CK-020 as the current final-output contract. Source forces run first; hints are capped evidence. Incompatible verified primary identities return `None`; verified item identity suppresses contextual alternatives. Positive general-page purpose is distinct from no match. Remaining candidates must pass full-form, score and margin gates. A reviewed registry hint or explicit default cannot assign any kind unconditionally.

The following stable per-kind legacy clauses preserve identity/predicate provenance and earlier taxonomy names. Only their observations retained by CK-020 are active; their former direct-assignment/fallback wording is historical. Canonical scopes are CK-002 and CK-017-CANONICAL-*.

### CK-017-POST — `post`

**Qualifies:** A native social item or individual forum/microblog entry, including media posts; profiles and shared destination pages do not qualify.

**Implemented:** Reddit/Hacker News native self-post identity emits `post` (`native_self_post`). The URL routes below are implemented with positive/negative fixtures. No numeric editorial score is required: an exact supported social-item permalink establishes native post identity before editorial scoring and recurring-topic clues.

#### CK-017-POST-URL — Social-item permalink identity

Classify the primary social item as `post`, including text, photo, carousel and short-video posts. Its media format does not change its kind to `image`, `video` or `audio`; a directly collected independent media asset follows its own media-kind clause. A shared link does not transfer the social post's kind to the external article.

Use an explicit host allowlist and anchored, platform-specific path rules. The following are initial supported-route specifications, not a blanket rule for every page on these domains. `<id>` is a nonempty platform-valid item identifier; numeric IDs must contain digits only. Permit a trailing slash and ordinary tracking queries without weakening item matching.

| Platform / exact allowed hosts | Item route that establishes `post` | Exclusions / qualifications |
|---|---|---|
| LinkedIn: `linkedin.com`, `www.linkedin.com` | `/posts/<slug>` containing an `activity-<numeric-id>` identity; `/feed/update/urn:li:activity:<numeric-id>`; equivalent `urn:li:share:<numeric-id>` item route | `/in/`, `/company/`, `/feed/` and search are not posts. `/jobs/view/...` follows `job` evidence; `/pulse/<slug>` is a long-form article candidate evaluated under editorial rules. |
| X/Twitter: `x.com`, `www.x.com`, `twitter.com`, `www.twitter.com`, `mobile.twitter.com` | `/<handle>/status/<numeric-id>` or `/i/web/status/<numeric-id>`; optionally the item's `/photo/<number>` or `/video/<number>` view | Profiles, home, lists, search, hashtags and Spaces are not post identities. |
| TikTok: `tiktok.com`, `www.tiktok.com` | `/@<handle>/video/<numeric-id>` or `/@<handle>/photo/<numeric-id>` | Profiles, discovery, tags and sounds are not individual posts. `vm.tiktok.com`, `vt.tiktok.com` and `/t/<token>` are unresolved short links until a supported final item URL is observed. |
| Instagram: `instagram.com`, `www.instagram.com` | `/p/<shortcode>`, `/reel/<shortcode>` or legacy `/tv/<shortcode>` | Profiles, explore, hashtag indexes and stories are excluded from these initial rules. |
| Threads: `threads.net`, `www.threads.net`, `threads.com`, `www.threads.com` | `/@<handle>/post/<id>` | Profiles, home and search are excluded. Host aliases must remain explicitly reviewed. |
| Bluesky: `bsky.app` | `/profile/<actor>/post/<record-key>` | Profile and feed URLs alone are insufficient. |
| Reddit: `reddit.com`, `www.reddit.com`, `old.reddit.com` | `/r/<community>/comments/<id>/<optional-title>` or `/comments/<id>/<optional-title>` | Subreddit/user listings are excluded. Comment permalinks are not silently treated as the parent post; require collected-item identity. A Reddit link submission's external destination retains its own document kind. |
| Facebook: `facebook.com`, `www.facebook.com`, `m.facebook.com` | `/<actor>/posts/<id>` or `/permalink.php?story_fbid=<id>&id=<actor-id>` | Only the named, parsed identity query parameters count for the permalink endpoint. Profiles, groups, feeds, watch indexes and opaque share links do not establish item identity. Other formats need a separately reviewed rule. |

Federated platforms such as Mastodon require verified platform identity on the destination host plus a supported status route (for example `/@<user>/<numeric-id>`), or trusted native API object identity. A lookalike path on an arbitrary host is insufficient. Corroborated forum threads follow CK-007; forum category indexes do not become posts. YouTube channels/watch pages are not automatically covered by these social-post rules; define any expansion against `video` explicitly.

#### CK-017-POST-BOUNDARY — Provenance, precedence and ambiguity

- Match only the collected primary item's original URL or observed final destination. A shortener, redirect wrapper, social URL quoted in content, embedded post or arbitrary canonical assertion does not establish post identity. Do not classify the wrapper by a destination string found in its query.
- Parse the hostname exactly; reject substring lookalikes such as `x.com.example.org` and `notlinkedin.com`. Do not trust arbitrary subdomains. Reject malformed/missing item IDs, extra unsupported path components and profile/feed/listing routes.
- A supported social-item route is sufficient even when login restrictions prevent body extraction; record extraction failure separately. An observed redirect to a login/profile page must not be promoted from that final URL alone. Preserve the original item permalink and redirect evidence; unsupported original routes remain unresolved.
- Explicit social-item identity outranks generic `Article`/`NewsArticle`, RSS provenance, `/posts/` editorial route scores and game/horoscope words in the post. Dedicated platform document routes such as LinkedIn jobs or long-form articles are evaluated by their own document rules instead.
- If trusted native identity and authoritative primary-document identity conflict for the same item, retain candidates and resolve under CK-003 conflict rules. Do not overwrite an external article's kind merely because Reddit, X or LinkedIn supplied its discovery link.
- Unsupported or ambiguous social URLs provide no forced `post` output. Continue normal classification, usually ending at `site` when no other document identity is established.
- Record platform, route-rule ID, item ID, matched URL field and observed final URL in decision evidence. Each new platform/route requires fixtures covering valid items, profiles, listings, malformed IDs, lookalike hosts, redirects and embedded/shared links.

Examples: `x.com/example/status/1234567890` → `post`; `tiktok.com/@example/video/1234567890` → `post`; `linkedin.com/feed/update/urn:li:activity:1234567890` → `post`. `x.com/example` and `linkedin.com/company/example` do not force `post`. A newspaper article containing any of these links retains its own editorial kind.

**Retention remains separate:** the collector currently skips `post`. Implementing these routes will expand that exclusion unless the keep/drop policy is separately changed; this document update does not authorize a retention change.

Rationale sources: [LinkedIn post embedding](https://www.linkedin.com/help/linkedin/answer/a529065/embed-content-from-the-linkedin-feed?lang=en) and [TikTok item/player identity](https://developers.tiktok.com/docs/en/embed-player). The route allowlist and classification policy above are project specifications; route additions require implementation fixtures.

**Corpus-derived v3 rule:** Self-hosted microblog entries and forum threads can resolve to `post` through CK-018-FORM. A short summary alone is insufficient. An RSS entry whose URL is a shared feed URL needs item GUID/content identity; never map the whole feed or a linked external destination to post.

### CK-017-GAME — `game`

**Qualifies:** A primary playable game, recurring puzzle answer/hint/solution, or lottery draw/result; game reporting and reviews retain their editorial kind.

Implemented: retained puzzle/game answer, hint, clue, solution and lottery draw/result rules in CK-010 emit `game` (`recurring_game` or `recurring_lottery`). Section plus edition-title corroboration can resolve otherwise generic titles. Reporting-title exclusions apply. Run after stronger identities/mappings and before editorial scoring; no numeric threshold.

**Corpus-derived v3 rule:** Add a playable-game gate under CK-018-FORM while retaining CK-010 unchanged. Gameplay guides and reviews do not become `game` merely because that is their topic. The corpus contains such labels; they require review rather than silently broadening this kind.

### CK-017-HOROSCOPE — `horoscope`

**Qualifies:** An astrology, zodiac or tarot forecast/reading; reporting about astrology does not qualify.

Implemented: retained horoscope/astrology/zodiac/tarot forecast and reading rules in CK-010 emit `horoscope` (`recurring_horoscope`), including section-assisted edition titles. A topic mention or reporting article is insufficient. Same precedence as `game`; no numeric threshold.

### CK-017-BLOG — `blog`

**Qualifies:** An authored essay, opinion, review, analysis or tutorial; also the fallback when editorial form is established but its subtype is unresolved.

Implemented: supported main-item `BlogPosting`, `OpinionNewsArticle`, `ReviewNewsArticle` or `AnalysisNewsArticle` with prose/detail role; editorial labels plus prose; supported editorial path sections plus prose; and GitHub repository release routes emit `blog`. Home/listing/profile/utility exclusions currently apply to format detection. Scored revision: CK-005 family score >=5 and CK-006 blog score >=4 with margin >=2, or editorial-family fallback when no subtype wins. Publication listings become eligible under CK-007. Specialized identities and CK-010 precede this scoring.

**Corpus-derived v3 rule:** CK-018-EDITORIAL adds personal voice, reviews, tutorials and developed explanation as document-form evidence. CK-018-ROLE excludes established reference/tool/resource pages even under `/blog/`; CK-018-FORM gives corroborated primary media and specialized forms precedence. A blog host or Substack route does not force all items to blog.

### CK-017-NEWS — `news`

**Qualifies:** A reporting article presenting attributed facts about an identifiable occurrence; a news section name alone is insufficient.

Implemented: host-eligible detail item under reporting policy, or mixed policy with a configured reporting path or bound `NewsArticle`, emits `news`. A bare news default is ignored. Scored revision: CK-005 family >=5, CK-006 news >=4 and margin >=2; reporting-source and corroborated document evidence are required. `/news/` alone is insufficient. Failure to resolve a subtype after establishing editorial family falls back to `blog`, not speculative news.

**Corpus-derived v3 rule:** Event reporting, cultural interviews, incident digests and live coverage can add document-form points under CK-018-EDITORIAL. Newswire attribution and non-English reporting must be supported. Company launch posts and independent reporting of the launch require distinct publisher-role evidence.

### CK-017-SITE — `site`

**Qualifies:** A generic page, homepage, directory or utility, or a valid input with insufficient/conflicting evidence for a more specific kind.

Implemented: unresolved nonempty input emits `site`; explicit cases include Hacker News linked “Show HN” items and GitHub repository roots. Incompatible authoritative candidates also emit `site` with conflict evidence. Empty input returns `None`, not `site`. Scored revision: utility exclusion or editorial-family score <5 emits `site` after higher-priority specific decisions. Established editorial family with uncertain subtype instead emits `blog`. `site` is the generic fallback, never a veto on stronger evidence.

**Corpus-derived v3 rule:** CK-018-ROLE explicitly covers encyclopedias, maintained catalogs/resource lists, databases, tools, support/contact pages and reference indexes. Positive role evidence overrides generic publication routes; absence of prose does not. Publication homepages/listings remain governed by CK-007.

### CK-017-JOB — `job`

**Qualifies:** An individual vacancy with a specific role and hiring/application information; careers pages and job indexes do not qualify.

Implemented: Hacker News native `job`; bound main-item `JobPosting` with prose/detail role; or host-eligible RSS non-news job policy emits `job`. General policy/mapping routes below also apply. A careers index or article discussing hiring is insufficient for the schema route. No numeric editorial score.

**Corpus-derived v3 rule:** CK-018-FORM adds ATS/detail identity plus role and application evidence. Careers indexes labeled job in the corpus conflict with the current individual-posting definition: retain them as `site` pending an explicit taxonomy change. A trusted ATS query such as an item ID may support a detail page only when the rendered item agrees.

### CK-017-PODCAST — `podcast`

**Qualifies:** An individual podcast episode or its detail page; show indexes and articles embedding an episode do not qualify by that fact alone.

Implemented: bound `PodcastEpisode` with prose/detail role; podcast labels plus prose and either a `/podcasts/` section or RSS origin; or host-eligible RSS non-news podcast policy emits `podcast`. Home/listing/profile/utility pages are excluded from format detection. A feed link or embedded episode on another primary document is insufficient. No numeric editorial score.

**Corpus-derived v3 rule:** Episode labels, show/guest identity, number/runtime and item-bound audio evidence are scored under CK-018-FORM. A text summary/transcript on Substack or a blog can represent the episode. Adjacent episodes or a mention of someone else’s podcast cannot establish this item’s identity.

### CK-017-CONTRACT — `contract`

**Qualifies:** A contract or award document/detail record; an issued solicitation or article discussing a contract does not qualify.

Implemented: exact SAM.gov `/award` or USAspending.gov `/award` host/path mappings, or matching contract-title plus contract-opening patterns emit `contract`. This taxonomy includes award documents. Mere procurement discussion or an issued solicitation does not establish a contract. Specific identity precedes editorial scoring; no numeric threshold.

### CK-017-PROCUREMENT_NOTICE — `procurement_notice`

**Qualifies:** An issued procurement solicitation or notice, including RFP, RFQ and RFI; editorial coverage retains its editorial kind.

Implemented: exact SAM.gov `/opp` identity or corroborated issued-request evidence (CK-011) emits `procurement_notice`. Explicit request detection excludes home/listing/profile/utility roles. Notice identity, scope/response instructions and other request evidence matter; deadlines alone do not. A news article about an RFP stays editorial. RFP/RFQ/RFI share this kind; optional tags and deferred Beansack distinction follow CK-011. No editorial score.

### CK-017-FINANCIAL_REPORT — `financial_report`

**Qualifies:** Financial statements or a financial reporting document; general finance commentary does not qualify.

Implemented: host-eligible detail under non-news financial-report policy, or recognized financial-report title prefix under an eligible press-release policy, emits `financial_report` (`item_financial_report`). Earnings detection runs first when its conditions hold. Discussion of financial performance alone is insufficient. No editorial score.

### CK-017-EARNINGS_REPORT — `earnings_report`

**Qualifies:** An issuer earnings/results document; reporting about earnings remains editorial and an SEC filing retains sec_filing.

Implemented: earnings-title pattern on a host-eligible detail item with non-news press-release/earnings policy emits `earnings_report` (`item_earnings`). This check precedes financial-report and generic release detection. A reporting article about earnings without issuer/release policy does not qualify through this rule. No editorial score.

**Corpus-derived v3 rule:** CK-018-FORM requires issuer results-document identity and an accounting period plus actual results evidence. An investor-news route alone or a third-party earnings roundup does not qualify. The corpus’s sector roundup label is a review case.

### CK-017-SEC_FILING — `sec_filing`

**Qualifies:** An SEC EDGAR filing or its filing detail representation; articles discussing a filing do not qualify.

Implemented: native `sec_edgar` provenance, or exact SEC host with `/archives/edgar` or `/ixviewer` path mapping, emits `sec_filing`. Native/official identity precedes title/topic clues and editorial scoring. An earnings discussion outside that filing identity is not a filing. No numeric threshold.

### CK-017-PRESS_RELEASE — `press_release`

**Qualifies:** An issuer-authored or distributed release announcing an organizational/product development; routine explanation is insufficient.

Implemented: explicit “press release:”, “news release:” or “media release:” title/opening label plus eligible press policy or release tags emits `press_release`; eligible non-news policy can also provide this fallback. Earnings/financial specialization runs first. Scored revision: CK-005 family >=5 and CK-006 release >=4 with margin >=2, unless definitive reviewed identity resolves directly. Release path alone is insufficient; reporting about a release is not the release.

**Corpus-derived v3 rule:** CK-018-EDITORIAL allows corroborated first-party product/version launches under `/blog/` and organization announcements under `/news/`. Issuer identity plus release-document form can outscore the blog route; routine changelogs, engineering explanations and personal “shipped” updates are not automatically releases.

### CK-017-OFFICIAL_STATEMENT — `official_statement`

**Qualifies:** A primary statement issued by an identified authority or organization; quotation in an article does not make that article a statement.

Implemented: exact SEC statement feeds (`/news/statements.rss` or `/news/speeches-statements.rss`) with a compatible SEC destination emit `official_statement`. Otherwise only the general reviewed mapping/policy/default routes below currently apply. An official quoted in a news article does not establish document identity. No numeric editorial score.

### CK-017-ENFORCEMENT_ACTION — `enforcement_action`

**Qualifies:** An official enforcement action or primary action record; reporting about enforcement does not qualify.

Implemented: exact SEC administrative-proceedings or litigation-releases feeds with a compatible SEC destination emit `enforcement_action`. Other sources require the general explicit mapping/policy routes below. Mentions of an investigation or enforcement action in reporting do not qualify by topic alone. No numeric editorial score.

### CK-017-LEGISLATIVE_BILL — `legislative_bill`

**Qualifies:** A formally introduced legislative bill or its official detail/text record; commentary and informal proposals do not qualify.

Implemented: Congress.gov `/bill` or `/legislation`, GovTrack `/congress/bills`, LegiScan paths containing a `bill` segment, GovInfo `BILLS-` packages or bills collection feeds emit `legislative_bill`. Official feed destination compatibility applies. A news article about legislation does not inherit this kind. No numeric editorial score.

### CK-017-LEGISLATIVE_PROPOSAL — `legislative_proposal`

**Qualifies:** A primary legislative proposal document or official proposal record; advocacy commentary alone is insufficient.

Implemented coverage: general reviewed registry, eligible non-news source policy or valid explicit non-news default only; there is no dedicated generic proposal-text detector. A future detector must establish an issued proposal as the primary document and distinguish it from a bill, enacted law and commentary. No proposed numeric weights currently exist for this kind; otherwise unresolved input remains `site` or its supported editorial kind.

### CK-017-ENACTED_LAW — `enacted_law`

**Qualifies:** An enacted statute, law or codified legal text; bills and reporting about laws do not qualify.

Implemented: Congress.gov `/public-law`; GovInfo `PLAW-`, `STATUTE-` or `USCODE-` package routes; or compatible public-law/statute/US-code collection feeds emit `enacted_law`. Do not infer enactment from a proposal or bill topic. No numeric editorial score.

### CK-017-REGULATION — `regulation`

**Qualifies:** A primary regulatory rule/text or official regulation record; proposed rulemaking notices have their own kind.

Implemented: exact eCFR host path mapping, or GovInfo `CFR-` package/compatible CFR feed, emits `regulation`. The existing eCFR mapping is broad (`/` prefix); it does not independently prove a detail-page role. Treat tightening this mapping as a separate behavior change with fixtures. Proposed rules and consultation notices belong to `rulemaking_notice` when that is their verified identity. No numeric editorial score.

### CK-017-RULEMAKING_NOTICE — `rulemaking_notice`

**Qualifies:** An official rulemaking notice or docket record; coverage of a proposed rule does not qualify.

Implemented: FederalRegister.gov `/documents`, Regulations.gov `/document` or `/docket`, GovInfo `FR-` package routes or compatible Federal Register feeds emit `rulemaking_notice`. This is the existing collection-level mapping; not every Federal Register document is a proposed rule. A reporting article about regulation is not the notice. No numeric editorial score.

### CK-017-COURT_OPINION — `court_opinion`

**Qualifies:** A judicial opinion/decision or its primary court record; commentary about a ruling does not qualify.

Implemented: SupremeCourt.gov `/opinions`, CourtListener `/opinion`, Law.Justia.com `/cases`, GovInfo `USCOURTS-`/`USREPORTS-` packages or compatible court-opinion feeds emit `court_opinion`. Exact host/path identity matters; legal commentary does not qualify by subject. No numeric editorial score.

**Corpus-derived review:** The corpus supplies 159 GovInfo court-document rows, reinforcing exact collection/package provenance. Party names, case numbers or “judicial publications” tags alone must not classify arbitrary content as an opinion. Existing collection breadth remains explicit; labels do not prove every court document is an opinion.

### CK-017-LAWSUIT — `lawsuit`

**Qualifies:** A court case/docket record under existing source mappings; this label alone does not establish that a complaint was filed.

Implemented: exact CourtListener `/docket` mapping emits `lawsuit`. The label represents the existing docket mapping and does not prove a complaint has been filed or a new lawsuit initiated. An article discussing litigation is insufficient. No numeric editorial score.

### CK-017-GOVERNMENT_REPORT — `government_report`

**Qualifies:** A substantive report issued by a government body; government authorship alone does not make every page a report.

Implemented: compatible GovInfo GAO-report, congressional-report or committee-print collection feeds (`gaoreports`, `crpt`, `cprt`) emit `government_report`. Other sources need a general explicit mapping/policy route below; government-host identity alone is insufficient. No numeric editorial score.

### CK-017-BUDGET_DOCUMENT — `budget_document`

**Qualifies:** A primary budget proposal, appropriation/budget document or official budget record; budget reporting remains editorial.

Implemented: compatible GovInfo `budget` or `erp` collection feeds emit `budget_document`. This preserves the existing Economic Report of the President collection mapping. Other sources require explicit mappings/policies; a news story about a budget is not a budget document. No numeric editorial score.

### CK-017-LEGISLATIVE_RECORD — `legislative_record`

**Qualifies:** A primary record of legislative proceedings, debate or activity; a specific bill or hearing retains its more specific kind.

Implemented: compatible GovInfo `crec`, `crecb`, `hjournal` or `sjournal` collection feeds emit `legislative_record`. These identify proceedings/records rather than a bill or reporting about proceedings. Other sources require explicit mappings/policies. No numeric editorial score.

### CK-017-HEARING — `hearing`

**Qualifies:** A specific hearing record, document or transcript; general event pages and reporting about a hearing do not qualify.

Implemented: compatible GovInfo `chrg` collection feed emits `hearing`. Other sources require explicit mappings/policies; a hearing announcement or article about testimony is not automatically a hearing document/transcript. No numeric editorial score.

### CK-017-RESEARCH_PAPER — `research_paper`

**Qualifies:** An original scholarly paper, preprint or its abstract/detail page; research project descriptions and datasets alone do not qualify.

Implemented: recognized arXiv abstract/HTML/PDF or IACR eprint detail routes; bound `ScholarlyArticle`/`MedicalScholarlyArticle` plus prose/detail role; or corroborated citation metadata emits `research_paper`. Citation route requires title/author/publication date, title agreement, prose, and venue identity or abstract-plus-references structure. Conflicting specific schema abstains. `/articles/`, a DOI mention or cited paper alone is insufficient. Specific identity precedes editorial scoring; no numeric threshold.

**Corpus-derived v3 rule:** Original-study identity plus methods/results and author/venue/citation evidence can resolve through CK-018-FORM even on publisher `/research/` or `/blog/` pages. A survey invitation, project description, research-direction essay or dataset is insufficient by itself; several corpus rationales need this distinction.

### CK-017-WHITEPAPER — `whitepaper`

**Qualifies:** An explicitly identified substantive whitepaper; a generic marketing page or ordinary blog explanation does not qualify.

Implemented coverage: reviewed registry, eligible non-news policy/default compatibility routes and the corroborated report-form gate in CK-018-FORM. Publisher designation must refer to the primary document when adding reviewed rules, not an embedded promotion or article about a whitepaper. Scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM defines a report/whitepaper gate for the report itself or a substantive publisher-hosted representation. “Report is live” alone is an announcement, not proof that this page is the report. The four corpus labels all come from one publisher and need primary-document verification.

### CK-017-TECHNICAL_DOCUMENTATION — `technical_documentation`

**Qualifies:** Maintained technical/API/reference/task documentation; a personal technical tutorial may remain blog.

Implemented: bound main-item `TechArticle` or `APIReference` plus prose/detail role emits `technical_documentation`; a reviewed docs-host/prefix rule can also resolve it. Conflicting specific schema abstains. A tutorial topic, generic “guide” tag, code snippet or `/notes/` path alone is insufficient. Specific document identity precedes broad editorial scores; no numeric threshold.

**Corpus-derived v3 rule:** CK-018-FORM covers coherent language lessons, API/reference examples, system interoperability factsheets and structured training resources. A technical topic or author explaining an engineering experience remains blog without instructional/reference document form. Interactive teaching can qualify; standalone calculators remain site.

### CK-017-IMAGE — `image`

**Qualifies:** A primary image item or image detail page; a thumbnail or embedded image does not change the containing document kind.

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-image detection is delegated to CK-018-FORM. A thumbnail, Open Graph image, inline image or file extension alone does not trigger this kind. Media detection must establish that the primary item is the image; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies primary-artwork/image scoring for image-centered pages and portfolios, including little-prose artwork pages. Native social/forum identity still resolves to `post`; empty text or a thumbnail does not establish image.

### CK-017-VIDEO — `video`

**Qualifies:** A primary standalone video or video detail page; an established podcast episode retains podcast and embedded clips are insufficient.

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-video detection is delegated to CK-018-FORM. An embedded video or `VideoObject` incidental to an article must not silently reclassify the article. Detection requires primary-media identity; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies video scoring for primary recordings, lectures, showreels, video episodes and reviewed player-item routes. A blog wrapper can be video when the recording is the main item; an incidental embed is insufficient. Native social posts keep `post`.

### CK-017-AUDIO — `audio`

**Qualifies:** A primary standalone audio item or audio detail page; podcast episodes retain podcast and embedded audio is insufficient.

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-audio detection is delegated to CK-018-FORM. An enclosure or embedded recording alone does not establish primary audio identity. Verified podcast identity resolves to `podcast` when supported. Detection requires primary-media identity; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies audio scoring for songs, DJ mixes/sets and live-radio streams. A podcast episode resolves to `podcast`; a song in a newsletter is not a podcast merely because the publisher also hosts episodes.

### CK-017-EVENT — `event_information`

**Qualifies:** A specific conference, webinar, meetup, concert or other event detail page with schedule and attendance/location information; coverage retains its editorial kind and hearing records retain hearing.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.

### CK-017-PRODUCT — `product`

**Qualifies:** A specific product detail page with specifications, pricing or availability; product reviews retain their editorial kind.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.

### CK-017-SERVICE — `service`

**Qualifies:** A specific service offering with provider, scope and purchase/booking/contact information; a general company homepage remains site.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.


### CK-017-DATASET — `dataset`

**Qualifies:** A structured data publication or dataset detail page with access/download information; a paper using the data remains research_paper.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.

### CK-017-SOFTWARE — `software`

**Qualifies:** A software repository, package or application detail page; manuals remain technical_documentation and release commentary remains editorial.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.

### CK-017-REFERENCE — `reference`

**Qualifies:** A maintained factual reference entry such as an encyclopedia article or glossary definition; authored interpretation/analysis remains blog.

**Status: taxonomy defined; automatic detection/scoring deferred.** No numeric weights or new assignment rules are introduced. Existing generic CK-013 mapping and CK-017-BASE policy/default routes apply when explicitly configured. Without such evidence/configuration, existing classification behavior applies.

## CK-018 — Corpus-derived heuristic enrichment

**Implemented in v3; not production-calibrated.** Source: [`classified-items.json`](../examples/classified-items.json), inspected 2026-12-08. Use its saved `kind` and `kind_rationale` to design evidence rules, never as runtime input features or proof of a label’s correctness. Rationales are supplied explanations with unknown adjudication provenance, not independent ground truth. Do not copy a rationale’s factual assertions into evidence unless the original input supports them.

Snapshot SHA-256: `93f7f6c72221418e77b00075daf89cd18bbeccb8f1b479a6f96ed335c45dd694`. The file has **5,376 rows**, **4,793 distinct URL strings**, and **16 represented kinds**; all rows have a rationale. **49 URL strings have multiple saved kinds**. Some represent different feed items or differing extracted content, so these are review candidates, not automatically mislabeled duplicates. There are 37 rows with redacted content and 217 with empty content.

| Saved kind | Rows |
|---|---:|
| blog | 3200 |
| news | 768 |
| podcast | 536 |
| site | 182 |
| court_opinion | 159 |
| post | 143 |
| press_release | 101 |
| image | 91 |
| video | 78 |
| technical_documentation | 34 |
| game | 26 |
| job | 24 |
| research_paper | 17 |
| audio | 10 |
| whitepaper | 4 |
| earnings_report | 3 |

The corpus supplies no examples for the other 17 canonical kinds, including horoscope and procurement notices. Retain their existing clauses; do not invent new weights from absence. Repeated hosts and URL strings make this a biased development corpus rather than a representative precision benchmark.

### CK-018-ROLE — Positive non-editorial page-role evidence

Before editorial scoring, resolve an established primary role: reference entry, resource/catalog/database, interactive utility, support/contact or utility/index page → `site`, unless a more specific supported form applies. Require **two corroborating observations**: for example title/heading describing a tool plus operational controls, or resource-list identity plus a maintained link/table collection. A reviewed exact route may supply one observation. A single keyword, absent body or short excerpt is insufficient.

Examples from the corpus: Wikipedia topic entries; `codybontecou.com/blog/talks` as a speaker’s maintained appearances list; vintage bicycle catalogs under a date route; a DMSO resource index under Substack `/p/`; Typotheque’s handwriting database; online image comparison, PDF compression and algorithm visualization tools. This evidence prevents `/blog/`, a date path or RSS alone from forcing editorial output. A developed essay that includes a table or “resources” heading remains editorial. Publication story archives remain eligible under CK-007; do not conflate them with generic reference/navigation indexes.

### CK-018-EDITORIAL — Content form, source role and mixed publishers

Use available raw title, summary and body together. A summary copied from the opening/title is the same observation, not an independent vote. First-person pronouns, “announces”, “review”, “research” or “report” alone never establish form.

- **Blog document form (+3, cap 5):** a developed personal account, argued opinion, product assessment, explanatory tutorial or authored technical reflection. The subject may be games, science, finance or software. “If you know me”, an account of the author’s experience, explicit evaluation and a developed argument corroborate the form; short quoted speech does not. A numbered curriculum/reference lesson may instead satisfy the technical-documentation gate.
- **News document form (+4, cap 5):** the main item reports an identifiable event/interview or a digest of such events, with attributed facts, sources or reported updates. Reviewed reporting-source identity (+4 publisher family) plus structure (+3 editorial family) permits news without an English title, author field or full extracted body. Mixed/unknown publishers need actual reporting-form evidence; a dated “released” headline alone is insufficient.
- **Press-release document form (+5, cap 5):** a current issuer announcement of a specific product/version, corporate event or official launch, with release details and first-party issuer identity (+4 publisher family). “We released X” plus version/date/features or distribution/contact boilerplate supports this; a product tutorial, general promotional tone or routine changelog alone does not. Explicit press-release labeling remains stronger than vague launch language.
- News and release form are mutually exclusive for the **same assertion**: decide whether the publisher is independently reporting or issuing the announcement. A wire credit can establish reporting or release distribution depending on the actual service/item; do not equate all wires. Preserve contradictory evidence instead of awarding both form scores from the same sentence.
- A reporting credit such as Reuters/Xinhua, a reviewed source mapping or trusted raw publication identity supports publisher classification. `domain_name="news"`, language codes and missing bylines do not. Evaluate non-English text with equivalent evidence; do not require English-only reporting verbs or transliterated publisher names.
- Treat one publisher as mixed when the corpus shows multiple forms. X-cmd has blog, news and release labels; ipSpace has blog, podcast and video labels; Hartmann has essays, podcasts and songs. Registry candidates should target exact routes/show collections with exclusions, not blindly map an entire host.

Illustrative arithmetic: an X-cmd item under `/blog/<leaf>` has editorial family 5 and blog subtype 5. Corroborated issuer-release identity adds release 4 + 5 = **9**, beating blog by 4. An independent reported event with a supported reporting credit gives news 4 + 4 = **8**, beating blog 5 by 3. Without these identity/form observations, retain blog rather than infer a release or news from topic words. Existing threshold 4/margin 2 and evidence caps still apply; these numbers are starting hypotheses, not measured optimal weights.

### CK-018-FORM — Specialized form corroboration scores

Retain existing verified identity routes. For **new content-derived specialized routes**, require a primary-item role, score **at least 6**, and evidence from **at least two independent families**, including a nonzero form contribution and the mandatory gate below. Count each observation once per candidate; title and a copied summary cannot supply separate families. Score each candidate as strongest identity signal (cap 4) + strongest form signal (cap 4) + independent corroboration (cap 2). These scores are support units, not confidence probabilities.

| Candidate | Identity signal (up to 4) | Form signal (up to 4) | Corroboration (up to 2) / mandatory gate |
|---|---|---|---|
| podcast | Named show + explicit current episode identity: 4; verified episode detail route: 4 | Current-item audio/enclosure/player or transcript explicitly representing that episode: 4 | Episode number/runtime/guest: 2. Must establish this item as an episode, not a review/link or a neighboring episode. |
| video | Explicit current recording/lecture/showreel identity: 4; reviewed video-item route: 4 | Primary video player/download or recording-specific description: 4 | Runtime, speaker/event or item-bound `VideoObject`: 2. Must establish a primary recording; a quoted “video” word is insufficient. |
| audio | Current song, DJ mix/set or live-radio identity: 4; reviewed stream-item route: 4 | Primary audio/stream/player or recording-specific description: 4 | Runtime, tracklist, artist/show or item-bound `AudioObject`: 2. Must establish the recording/stream, with podcast precedence for episodes. |
| image | Named artwork/comic/photo item or reviewed artwork-detail route: 4 | Primary image/artwork plus navigation/metadata rather than developed prose: 4 | Caption, dimensions or artwork-specific description: 2. Must observe primary image identity; empty content does not count. |
| technical_documentation | Explicit lesson/reference/API/system-document identity: 4; reviewed curriculum/reference route: 4 | Coherent instructional/reference structure, worked syntax/examples, system behavior, or structured training materials: 4 | Lesson number/series, version or linked lab/reference materials: 2. Must explain usage/system behavior, not merely discuss technology. |
| research_paper | Original study/paper identity with named author/research institution: 4 | Methods/experiments plus results or scholarly document structure: 4 | Venue/citation/identifier or explicit empirical-study details: 2. Must be the study or substantive paper representation, not a project/dataset/survey invitation or article about it. |
| whitepaper | Publisher explicitly designates the primary item a whitepaper/formal industry report: 4 | Substantive report representation with scope/method/findings, or item-bound report document: 4 | Edition/year, author or report-specific download: 2. An announcement linking elsewhere to the report fails the form gate. |
| job | Named role/requisition or reviewed ATS detail identity: 4 | Role responsibilities/requirements plus application evidence: 4 | Location/employer/requisition ID: 2. Requires individual role identity; employer job indexes remain site. |
| game | Current playable game/puzzle identity: 4 | Play controls, gameplay instructions bound to the playable item, or verified game-launch destination: 4 | Rules/level/score controls: 2. Must be a game experience, not a review, announcement or generic visualization. Retain CK-010’s existing game-help/lottery routes separately. |
| post | Verified self-hosted microblog or forum item identity: 4 | Native discussion/question/status/log form: 4 | Thread/item ID or author+item timestamp: 2. Must be a native item, not a short excerpt of an article or a URL pointing at someone else’s content. Exact social-item routes retain CK-017-POST-URL identity rules. |
| earnings_report | Verified issuer/investor-relations results identity: 4 | Named accounting period plus actual revenue/profit/results or financial statements: 4 | Filing/release date or report-specific tables: 2. Must be issuer results, not a third-party sector roundup. |

Explicit listing/profile/utility roles fail specialized detail gates; homepages may qualify as primary playable games or media, but not as individual jobs, episodes, papers or forum entries through these gates. RSS job/podcast defaults also require detail identity. Resolve these supported forms before broad editorial scores, using CK-003 conflict safeguards. Never compare a specialized score of 6 numerically with an editorial-family score of 5: they are separate gated decisions. Native social/forum item identity keeps `post` ahead of embedded image/video/audio. An episode with video remains `podcast` when episode identity is established; a standalone lecture is `video`. Multiple incompatible specialized candidates without a clear main item abstain to `site` with conflict evidence. Low specialized scores contribute no forced kind and allow normal editorial/site resolution.

#### CK-018-FORM-INPUTS — Concrete observation rules

`content_kind/scoring.py` uses versioned, deterministic lexical predicates to operationalize the form descriptions above. Normalize case for text, remove `[REDACTED ...]` placeholders and bound title matching to 4,096 characters and summary/body matching to 65,536; trace truncation. The selected title/summary/body are one content observation, not independent votes. The code never reads saved `kind_rationale` or a preexisting output `kind` as input evidence.

- Episode predicates include explicit “podcast episode”, “Daily Take Podcast”, episode/SE Radio numbers, or a named podcast feed plus this item's guest/interview/episode wording. Audio enclosures supply form corroboration, never episode identity by themselves.
- Reviewed media routes currently include exact Relay FM `/<show>/<number>` and SE Radio `/YYYY/MM/episode-<leaf>` as episode identities requiring episode-form evidence (including a title whose episode number agrees with the route); exact YouTube `/watch?v=<11-character-id>`, `/live/<id>` and `/shorts/<id>`, and BBC `/iplayer/episode/<id>` as primary video items; BBC `/sounds/play/<id>` as audio/stream items. Indexes and lookalike hosts are excluded. These primary player routes establish both identity and form; the score's separate signal families record those observations, not independent statistical confidence. Supported post-platform routes still take precedence over media format.
- Main-item `VideoObject`/`AudioObject`/`ImageObject` and visible main/article players can corroborate media form. A single image with little visible text supports image form; image identity still needs artwork/photo/comic evidence. Sidebars, navigation and embedded recommendations are excluded. A title/description identifying the recording plus an explicit “watch the video”/recording link can establish a video representation from Markdown, even without retained HTML. Primary report representation can be established by substantive methodology/findings text; no remote document is fetched just to fill evidence.
- Technical predicates include explicit API/reference identity, numbered language tutorial/lesson, workshop materials, interactive/visual instructional introduction, Markdown reference examples and DOI-system documentation. Require instructional/system explanation as the separate form gate. Generic technical subject or a code snippet does not suffice.
- Research predicates require explicit original-study/paper identity, methods/experiments and results/findings. Whitepaper predicates require explicit whitepaper/industry/market-report identity and substantive methodology/findings or a primary report observation. Vague research/report announcements fail those gates.
- Playable-game predicates require playable/browser/online-game identity and actual play controls/instructions or a verified game-start observation. Native self-hosted microblogs require explicit source/native type plus status/log/discussion form; brevity alone is insufficient. Exact Physics Forums `/threads/<slug>.<id>` and verified Discourse thread routes support forum identity; federated Mastodon routes require verified platform/native status evidence.
- Reviewed issuer identity priors currently cover exact X-cmd hosts (`x-cmd.com`, `www.x-cmd.com`), Chuks hosts (`chuks.org`, `www.chuks.org`), `investors.dexcom.com` and `about.fb.com`. Require the corresponding product/company identity in the item text. These priors supply ownership, not a domain-wide kind: a product explanation remains blog; an explicit current issuer release can be press_release, and issuer quarterly results can be earnings_report. Maintain these mappings and fixtures together.
- Named artwork-detail priors cover `analognowhere.com`/`www.analognowhere.com` `/_/<leaf>`, `bookofshapes.com`/`www.bookofshapes.com` `/patterns/<leaf>` and `triapul.cz` `/phone_bad_book_good/<leaf>`, `/jedna/<leaf>`, `/mono/<leaf>`. Require a primary image or image-centered Markdown/visual description; empty “Untitled” rows remain unresolved. Exact detail routes on `jobs.ashbyhq.com` and `jobs.dover.com` require company plus UUID; Y Combinator company `/jobs/<leaf>` routes require role/application evidence. A named role and responsibility text on these reviewed application endpoints can corroborate job form; company indexes cannot.
- Source policy eligibility still checks exact destination host and detail role. Reporting publisher policy and explicit editorial opinion/review/analysis labels share the publisher evidence cap; generic `NewsArticle` does not overrule explicit opinion form. Recognized Reuters/Xinhua/Associated Press publication/byline credit, including Chinese Xinhua names, plus a reported-event headline can establish news with missing body; date or language code alone cannot.
- Utility path roles include login/account/checkout/pricing/privacy/search. Reference/resource/tool roles need title/path identity plus observed collection, controls or contact/support form. An unresolved specialized attempt stays in `specialized_scores` with `gate_passed=false`, even when the final output is editorial/site.

### CK-018-REVIEW — Label disagreements and regression priorities

The following are explicit **review exceptions**, not instructions to reproduce every saved label:

| Corpus example | Saved label / rationale | Specification treatment |
|---|---|---|
| `pcgamer.com/games/fps/guns-of-eschaton-review` | game because it reviews a game | Developed review is blog; game subject alone is insufficient. |
| `artie.com/careers`, `jobs.ashbyhq.com/weave-os` | job because it is a hiring page | Indexes remain site under the individual-job taxonomy. A specific ATS role can be job. |
| Physics Forums “Random Photos” thread | image because it has photo attachments | Verified thread stays post; attachments do not replace native document identity. |
| `vick.substack.com/p/healthcare-payor-q4-2025-earnings` | earnings_report because it summarizes sector results | Third-party roundup is editorial unless verified issuer results-document identity exists. |
| Latio “Report is Live!” pages | whitepaper because a report is announced | Inspect the primary representation: actual/substantive report can be whitepaper; announcement alone remains editorial/release as supported. |
| `teenage.engineering` paired with a short personal reaction | post from reaction text | Verify whether the URL is the collected native item or merely its shared link; do not classify the product homepage as post by that reaction. |
| Same Hartmann song URL labeled both blog and audio | Different summaries emphasize different forms | Compare item-bound media and input versions. Do not majority-vote by URL or infer all publication items are audio. |
| Typotheque `/research/` project/essay pages | research_paper from a research topic | Require paper/study representation; project descriptions and datasets do not qualify automatically. |

Promote reviewed rows into positive/negative fixtures with the consumed input snapshot and adjudicated expected kind; retain the original rationale and any correction separately. Use input hash/native GUID as well as URL, especially the many distinct Cody feed items sharing `/feed`. Group near-duplicates and versions before splitting evaluation; hold out entire publishers and show collections to prevent leakage. Keep training/tuning and evaluation partitions separate. Exclude redaction placeholders and inferred missing metadata from scoring, and mark cases needing original extraction as unverified. This file supplies development evidence; production precision and the 98% gate remain unproven.

## CK-011 — Procurement subtypes

All request variants use `procurement_notice`. Emit `rfp`, `rfi` or `rfq` only when the current request's identity is clear. RFQ means either Request for Quotation or Request for Qualifications; both merge to **rfq**. Keep the expanded meaning (`quotation`, `qualifications` or `unknown`) in decision evidence.

An explicit RFQ document can receive `rfq` even if its expansion is absent. If the request subtype itself conflicts or remains ambiguous, add no subtype tag. A source-supported procurement family may remain `procurement_notice` without any subtype.

Heading/request identity plus notice ID, response instructions, scope or evaluation structure supplies evidence. Deadlines alone do not. A current RFI beats an incidental future RFP. Draft/amendment/cancellation/closed status is distinct from genre. Sources-sought is not automatically RFI. A quote button, glossary, template, vendor proposal or news *about* an RFP is not the issued request. Editorial pages keep their supported editorial kind. No HCDX topic/relevance filter applies.

`apply_kind_decision()` preserves unrelated tags, adds verified subtype tags, and replaces the controlled rfp/rfq/rfi tag namespace on reclassification. Incoming source labels in that namespace are retained in context provenance; they are not emitted as verified subtype tags without request evidence. Beansack tag persistence is temporarily disabled: procurement notices are stored as `procurement_notice` without an RFP/RFQ/RFI distinction. TODO: enable the commented `Bean.tags` field and dtype entry only after the destination gains `tags varchar[]`. Cupboard preserves verified subtype tags before its ordinary sampling and budget trimming, and uses `digest.event_type=procurement_notice` while `kind=event`.

## CK-012 — Page extraction

The scraper traverses bounded nested/linked JSON-LD, resolves local relative IDs, and binds the selected main entity to the retrieval URL. It supports JobPosting, APIReference, scholarly subtypes and the existing article families. Headline/body visibility corroborates metadata before treating it as detail-page evidence. Paths remain case-sensitive; canonical URLs are separate assertions and cannot transfer host trust automatically.

Citation meta tags and Open Graph context are retained. Metadata survives failed article-body extraction, with `extraction_status=metadata_only`. Missing markup is not negative proof. Microdata/RDFa support remains a coverage-driven follow-up unless represented by specific fixtures; no arbitrary remote JSON-LD contexts are fetched.

## CK-013 — Reviewed registry

`CONTENT_KIND_RULES` defaults to `factory/content_kind_sources.yaml`. The collector loads it once. It complements existing RSS group policies without changing feed scheduling. The checked-in registry contains three scoped mappings imported from `examples/classified-items.json` and reviewed on 2026-12-09: Relay FM Radar numbered episodes → `podcast`; dated or undated SE Radio episode-ID slugs → `podcast`; Book of Shapes `/patterns/<item>` → `image`. Exact regexes and hosts are maintained in the YAML. These are route identities, not domain-wide defaults; show/category/pattern indexes and unrelated routes do not match. `detail_page` is deliberately not required for these known detail routes, allowing classification when page-role metadata is unavailable. Tests cover every supporting corpus row and negative routes/hosts.

```yaml
rules:
  - id: example_reference_v1
    hosts: [docs.example.org]
    kind: technical_documentation
    path_prefix: /reference
    exclude_exact_paths: [/reference]
    require: [detail_page]
    reviewed_on: 2026-12-08
```

Scored platform priors (CK-018) and reviewed assignments have different contracts: a prior needs current-item form corroboration and works for flat callers without registry context; a reviewed exact route can establish identity with sparse metadata. Their overlapping publisher names are not interchangeable rules. Neither guessing nor scoring loads YAML implicitly.

Hosts are explicit lowercase DNS names. Prefixes match segment boundaries, regexes match the full path, and equal-specificity incompatible winners abstain. `require` currently accepts `detail_page`; unsupported constraints fail validation instead of being silently ignored. Supply reviewed positive/negative fixtures when adding real rules. Raw/direct provenance passes through the same classification entry point.

## CK-014 — Local evidence journal

Enable explicitly:

```bash
KIND_AUDIT_MODE=local
KIND_AUDIT_DIR=.cache/collector
KIND_AUDIT_SAMPLE_RATE=0.01
KIND_AUDIT_MAX_BYTES=1073741824
KIND_AUDIT_RESERVE_BYTES=67108864
KIND_AUDIT_REQUIRED=false
```

The default is `off`. There is no S3 uploader or network dependency. Compact records explain each evaluated result, with event/previous-event IDs, stage, matched fields, candidates, rule version and input hash. The collector persists them before initial filtering and before post-scrape storage filtering. Audit metadata is transient and excluded from Bean cache payloads.

A serialized process-owned writer performs grouped fsync and applies backpressure at collector boundaries. Rotate at 16 MiB or 60 seconds, compress sealed segments to JSONL gzip atomically, and close on normal completion/cancellation. Recovery skips active writers using process locks, keeps valid complete records and quarantines invalid tails. Compression retains its source until the replacement is durable. Retention defaults to 30 days for compact records and 7 days for snapshots; closed files expire under the configured policy. Disk budget and free-space reserve are enforced, with 80% warning/95% cutoff. Audit failures log/count lost evidence; required mode raises instead. SIGKILL and volume loss can destroy unpersisted or local-only records.

Snapshots include complete consumed normalized inputs for a deterministic background sample, all procurement candidates, conflicts and changed kinds. Snapshot size is capped at 4 MiB. Redacted, omitted, oversized, missing or expired snapshots are explicitly unreplayable. Credentials in URL fields are redacted; do not submit secrets in article text. Compact traces and hashes cannot substitute for retained content.

Each run archives rule data and classifier source artifacts with hashes and a completion manifest. The journal and PostgreSQL cache are not a single transaction: an event records an evaluated decision, not proof of storage. The manifest reports accepted/lost evidence and incomplete snapshots.

## CK-015 — Replay and evaluation

```bash
.venv/bin/python factory/replay_content_kind.py \
  --input .cache/collector --output /tmp/kind-replay.jsonl
# Compare current code or a reviewed candidate registry against pinned old decisions:
.venv/bin/python factory/replay_content_kind.py \
  --input .cache/collector --current \
  --rules factory/content_kind_sources.yaml --output /tmp/kind-diff.jsonl
.venv/bin/python factory/evaluate_content_kind.py \
  --input tests/content_kind/fixtures/labels.jsonl \
  --baseline tests/content_kind/fixtures/baseline_predictions.json \
  --output /tmp/kind-evaluation.json
```

Replay verifies archived rule/source/input hashes and reproduces the recorded decision before comparing new rules. It deduplicates event IDs and reports skips/mismatches; it never writes processing state. Retained source artifacts require a compatible Python/dependency environment. Unsupported/corrupt archives are reported, not claimed replayable. Captured HTML/PDF fixtures are needed to rerun extraction, rather than only the classifier.

Evaluation reports sample counts, per-kind/subtype precision and recall, confusion, specific-kind coverage, disagreement rows and missing baseline predictions. The checked-in labels are synthetic regression/adversarial fixtures. The opinion-schema fixture now expects the v3 editorial fallback, with its clause rationale; historical baseline predictions are retained unchanged. Baseline predictions come only from the original captured classifier probes; new cases have no invented baseline result. The saved `classified-items.json` corpus and CK-018 provide additional development candidates; they require deduplication, adjudication and held-out splitting before use as an evaluation benchmark. This is not a representative, independently adjudicated production benchmark. Production precision, the proposed 98% gate and held-out-domain coverage remain to be measured on labeled operational samples before rollout.

### CK-015-CALIBRATION — Saved-label precision and threshold calibration

Reproduce the calibration with:

```bash
.venv/bin/python factory/calibrate_content_kind.py \
  --input examples/classified-items.json \
  --output-dir exa-results/content-kind-2026-12-08/calibration
```

The runner evaluates the saved kinds as targets; rationales are included only in row-level review output. It uses the available flat input fields and does not invent RSS, schema, native or reviewed-policy context. It reports raw and exact-input-deduplicated metrics, excludes exact-input groups with conflicting labels, and retains same-URL items with different consumed inputs. Publisher groups use the offline public-suffix list and deterministic SHA-256 domain buckets: 60% train, 20% validation, 20% test by bucket range (actual row proportions vary).

The 36-candidate sweep varies editorial-family threshold (3/4/5/6), subtype threshold (3/4/5) and margin (1/2/3), leaving specialized gates fixed. Select on training specific-kind micro precision with at least 95% of baseline training specific coverage; break ties by accuracy then existing defaults. Validation/test labels are not used for selection. The runner leaves runtime defaults unchanged and writes `metrics.json`, `predictions.jsonl` and `report.md`.

This corpus already informed v3 feature design: the test publishers are held out from this parameter sweep, not from the earlier heuristic design. Saved-label agreement, per-kind Wilson intervals and coverage therefore do not establish production precision. Unknown label provenance, taxonomy disagreements, correlated publishers, missing collection context and absent kinds must remain visible in any deployment decision. Changes to runtime thresholds require a documented promotion decision and corresponding regression checks.

Saved-label calibration on 2026-12-08 (before the CK-013 registry import; the calibration used no source-rule context): 5,376 raw rows reduce to 5,356 exact-input groups, with no conflicting exact-input labels (49 URL strings still have differing labels across inputs). Baseline accuracy is **69.2%**, non-site precision **85.0%**, and non-site coverage **77.8%** on the deduplicated corpus. Publisher-test non-site precision is **57.8%** on 495 rows. The selected `(family=4, subtype=3, margin=2)` candidate changes one training prediction and no validation/test predictions; retain runtime `(5,4,2)`. These are saved-label agreement results, not established production precision. See the [calibration report](../exa-results/content-kind-2026-12-08/calibration/report.md), complete `metrics.json` and row-level `predictions.jsonl`.

## CK-016 — Storage and rollout

For future subtype-tag persistence, apply `factory/migrate_content_kind_tags.sql` to the destination Beansack database and then enable the commented `Bean.tags` field and dtype entry. Current Bean inserts omit tags and work without that column. It adds `tags varchar[]` and a GIN index. It rejects a legacy tsvector `tags` column: complete the existing FTS migration first. No database migration or deployment is run automatically. New PostgreSQL/DuckDB schemas include the array field; existing stores need their corresponding schema update before writes.

The selected evidence directory for the local pilot is `.cache/collector`. This retains files across process restarts on the same disk. Select a persistent volume separately before an ephemeral-machine rollout. The existing Fly collector configuration does not declare a volume: do not assume image-local `.cache` survives replacement. Direct `run.py` and pipeline launches use the same environment variables. Keep audit off until volume, budget and retention have been selected and smoke-tested.

Rollout sequence: offline regression evaluation; local capture pilot; held-out operational labeling and shadow comparison; enable new decisions only after precision/coverage gates are met. Monitor class distribution, conflicts, extraction completeness, exclusions, label changes, journal bytes, write failures, lost evidence and snapshot completeness. Rollback uses a prior classifier/rule artifact for new inputs; backfills are separate work.


## CK-021 — Ordered publication identities (2026-12-15)

This clause supersedes CK-020 precedence and its requirement that only configured
force rules bypass the score gate. Deterministic identities below assign directly;
ordinary scoring still abstains with `kind=None` below its configured gates.
Direct identities report `acceptance_basis=deterministic_identity`, without inventing
support scores or probability estimates. Candidate scores remain available for audit.

Apply in this order:

1. **Homepage → site.** A parsed root URL without a query, or normalized equality
   with the supplied publisher `base_url`, identifies the main site. This precedes
   publication and configured feed/source rules, including blog platform homepages.
2. **Social publisher → post/image/video.** Exact supported social hosts identify
   post content, with video routes, primary video/schema evidence taking precedence,
   then photo/pin routes or primary image/schema evidence, otherwise post. Platforms:
   LinkedIn, X/Twitter, TikTok, Instagram, Threads, Bluesky, Reddit, Facebook,
   YouTube and Pinterest. Root URLs still follow rule 1. Profiles and collection
   routes also receive the publisher-level classification requested here.
3. **Blog URL → blog.** Segment-bounded `/blog/`, `/blogs/`, `/newsletter/`, and
   blog/newsletter hostname labels (including `.blog`) assign blog directly.
4. **Blog platform → blog.** Exact or subdomain WordPress.com/WordPress.org,
   Blogspot.com, Substack.com, Medium.com, Blogger.com, Write.as and WonderHowTo.com
   in item/publisher URL or domain identity assign blog directly.
5. **Press-release route → announcement.** A URL path segment containing
   `press-release`, `press_release` or `pressrelease` (including plurals) assigns
   announcement directly.
6. **Reviewed source mappings.** Apply registry force specificity/conflict rules.
   User-provided publisher mappings are maintained in the registry, not Python.
   `user_reviewed_blog_publishers_20261215` and
   `user_reviewed_news_publishers_20261215` include explicit bare/www hosts;
   `user_openclassactions_news_20261215` maps `/news/` to legal_case, while
   `/blog/` follows rule 3; `user_pypy_posts_20261215` maps `/posts` to announcement.
   These are user-directed mappings, not claims of independently measured precision.
7. **Reporting name → news.** Case-insensitive `news` or `times` in the parsed
   item/publisher hostname, domain name or preserved site name assigns news.
   Registry exceptions precede this broad rule. Substring collisions remain a
   known precision risk of the requested publisher-name policy.
8. **Date and suffix hints → scoring.** A year/month/day route adds 2 route units
   to each of blog/news/announcement. It does not identify which editorial kind.
   `.ai`, `.org`, `.dev`, `.tech`, `.io`, `.ing`, `.biz`, `.me`, `.rock`, `.rocks`
   contribute 1 source unit to blog and announcement. Suffixes are weak context,
   because official documents, documentation and offerings also use these TLDs.
   Shared family caps and ordinary acceptance gates still apply.

A configured force can therefore override reporting-name and date/suffix hints,
but cannot override earlier homepage/social/blog/release identities. Broad
publisher policies can classify utility pages and specialized documents by their
publisher; this is a deliberate coverage tradeoff. Future precision evaluation
must measure these identities and user mappings separately from scored decisions.


## CK-022 — Strong publication-pattern support

Supersedes CK-021 step 8 and CK-020 family caps/acceptance for publication patterns.
Add a `publication` evidence family capped at **8** support units. Date routes
(year/month/day), listed publication suffixes, and detail routes under post/posts,
article/articles, journal, notes, news, stories, updates or insights now contribute
**8**, rather than weak source/route hints. Forum hostname labels contribute 8 to
post; bare/subdomain Bear Blog (`bearblog.dev`) contributes 8 to blog.

For date/suffix/editorial routes select announcement when the existing release
form predicate matches, otherwise news when the reporting form predicate matches,
otherwise blog. This explicit blog fallback avoids an unresolved three-way tie.
A publication contribution satisfies the form/family acceptance requirement
without pretending that URL evidence is body prose. Minimum score and margin
settings still apply; defaults remain 8 and 3. Repeated patterns share one cap.

Homepage/social/blog/release direct identities, registry forces and reporting-name
identities retain their precedence. Native document identities and positive site
forms retain precedence over publication scoring. Otherwise publication candidates
suppress competing generic blog/news/announcement hints; noneditorial competitors
remain eligible to expose conflicts. The tradeoff is deliberate broader coverage:
TLDs and date paths do not prove editorial form, and URL-only cases default to blog.
Scores are support units, not measured confidence or accuracy. All pattern signals
and contributions remain in candidate traces.


## CK-023 — Force kinds for designated RSS groups

Items actually ingested from these configured groups always receive the listed
kind, with `status=forced` and rule `<source_group>_force`:

| Group | Kind |
| --- | --- |
| `rss_news` | `news` |
| `rss_blogs` | `blog` |
| `rss_press_releases` | `announcement` |
| `rss_job` | `job` |
| `rss_podcast` | `podcast` |

The RSS group is carried in the collector policy and classification context through
triage and scraping. This rule precedes homepage, social/media, source force,
reporting and scoring rules regardless of URL, content, thresholds or conflicting
evidence. The decision records the actual feed and group. A discovered RSS link,
a source hint, or an item from another group does not activate this rule. Mixed
feed items are deliberately assigned the group kind.
