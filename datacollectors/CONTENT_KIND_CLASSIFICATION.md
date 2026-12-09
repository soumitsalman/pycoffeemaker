# Content kind classification

`guess_content_type()` deterministically classifies the primary document, not its topic or discovery mechanism. The stored field is `kind`; unresolved valid inputs return `site`. Empty input returns `None`. `explain=True` returns `KindDecision`, with its rule, tier, reason, matched fields, candidates and procurement details. Guessing performs no file/network I/O.

**Scoring revision status:** Implemented as `content-kind-v3` in `datacollectors/content_kind/classifier.py` and `datacollectors/content_kind/scoring.py`. The numeric weights are initial support units, not calibrated probabilities. Source capture, social routes, specialized gates, capped editorial scores and replay evidence are wired into collection. Production precision and deployment remain unverified.

## CK-001 — Authority and maintenance contract

This document is the authoritative specification for all `content_type`/`kind` determination. Every related code path MUST implement and reference a clause here. This includes input capture, normalization, extraction, source mappings/defaults, candidate detection, precedence/conflicts, scoring/fallbacks, subtype tags, reclassification and downstream kind transformations. A heuristic must not exist only in code, configuration, a research report or a test.

- Each implementing function or cohesive rule block MUST reference its governing `CK-xxx` clause in a nearby comment or docstring. Configuration rules MUST identify their governing clause in a supported metadata field or adjacent comment; do not invent unsupported configuration keys.
- Every behavior change MUST update this document and its implementation references in the same change. Describe inputs, matching conditions, exclusions, precedence, output and decision evidence; add meaningful positive/negative regression coverage where behavior changes.
- Clause IDs are stable: preserve them when moving or renaming sections, and never reuse retired IDs for a different rule. New independent behavior receives a new ID. More specific rules may use stable suffixes such as `CK-005-R01`.
- Distinguish **implemented**, **proposed** and **retired** behavior explicitly. Proposed behavior does not describe runtime behavior until implemented and verified. If code and this document disagree, record the discrepancy and reconcile it; do not silently treat either the proposal or accidental runtime behavior as verified.
- Before declaring a classification change complete, check every affected caller and rule against these clauses, update affected fixtures and verify decision/replay evidence. Research reports support rationale; this document owns the actual rules.

**Implementation references:** `datacollectors/content_kind/` owns this feature: `models.py` (CK-004/009 configuration and context), `classifier.py` (CK-003/010/017 precedence and application), `scoring.py` (CK-005–009/018 evidence helpers), `registry.py` (CK-013), `procurement.py` (CK-011), `journal.py` (CK-014), and `metrics.py` (CK-015 shared statistics). Scraper/RSS adapters supply CK-004/012 observations; collector/porter boundaries follow CK-016. Tests and small fixtures live in `tests/content_kind/`. Classification callers import the feature package directly. Forwarding modules and normalization re-exports have been removed. New archived source bundles contain the feature package; historical bundles load their own recorded implementation without live compatibility files. Production calibration is unchanged.

## CK-002 — Taxonomy

Canonical values remain in `utils/kinds.py`. No RFP/RFQ/RFI kinds are added.

| Kind | Meaning |
|---|---|
| site | Generic page or insufficient/conflicting evidence for a specific kind |
| news | Reporting article supported by reporting-source and document evidence |
| blog | Blog/editorial/opinion/review/analysis, including the broad editorial fallback |
| post | Native social item or corroborated forum post, including media posts |
| game | Recurring puzzle/game-help or lottery-results document |
| horoscope | Recurring astrology/horoscope forecast |
| job | Individual job posting |
| podcast | Individual podcast episode |
| procurement_notice | Issued procurement request/notice, with an optional verified subtype tag |
| contract | Contract/award document |
| financial_report | Financial statements/report |
| earnings_report | Issuer earnings/results document |
| sec_filing | SEC EDGAR filing; discussion of earnings does not change its document family |
| press_release | Issuer/wire release |
| official_statement | Official statement |
| enforcement_action | Official enforcement action |
| legislative_bill | Legislative bill |
| legislative_proposal | Legislative proposal |
| enacted_law | Enacted law/statute/code |
| regulation | Regulation |
| rulemaking_notice | Rulemaking notice/docket |
| court_opinion | Court opinion |
| lawsuit | Court docket under the existing source mapping; does not assert a filed complaint exists |
| government_report | Government report |
| budget_document | Budget document |
| legislative_record | Legislative proceedings/record |
| hearing | Hearing document/transcript |
| research_paper | Paper, preprint or its abstract/detail representation |
| whitepaper | Explicit publisher whitepaper |
| technical_documentation | Technical/API/reference/task documentation |
| image | Primary image item; explicit configured routes currently |
| video | Primary video item; explicit configured routes currently |
| audio | Primary audio item; explicit configured routes currently |

Not every kind has a generic text-only detector: official collection mappings and reviewed non-news source policies supply some specific families. Insufficient document-family evidence remains `site`. Under the scoring revision, an established editorial family with an unresolved subtype falls back to `blog`. Conflicting verified document identities still abstain to `site`.

## CK-003 — Scoring decision flow

Use two stages: establish the editorial/publication family, then select `blog`, `news` or `press_release`. Weak subtype evidence must not erase strong publication evidence and return `site`.

1. Resolve verified native/official identity, reviewed specific mappings and corroborated specialized document forms first. A paper under `/articles/`, a job in RSS or an issued RFP under `/news/` retains its specific kind. Equally authoritative incompatible identities return `site` with reason `conflicting`.
2. Resolve corroborated specialized forms (CK-018-FORM), then positive non-editorial page-role exclusions (CK-018-ROLE) before broad editorial scoring; an established specialized form takes precedence over a generic reference/tool description. Do not use missing body text as an exclusion. Preserve the existing recurring game/lottery/horoscope determination (CK-010) before broad editorial scoring. Apply page-role safeguards: login, account, checkout, pricing, privacy and generic search pages do not inherit a publisher's editorial kind. Publication homepages and archives can be `blog` or `news` with `page_role=listing`. Individual jobs, episodes, threads and solicitations still require detail identity.
3. Sum independent, capped editorial-family contributions. Below **5**, return `site`, unless a stronger specific identity already resolved the kind.
4. At **5 or more**, evaluate subtype scores. Select the leading supported subtype at **4 or more**, with a winning margin of **2 or more** over the other editorial candidates. A reviewed definitive identity may resolve directly. Otherwise return `blog` with reason `article_subtype_fallback`.
5. Preserve the evidence, contributions, caps, competing candidates and reason. Kind selection remains separate from the collector's keep/drop policy.

Here `blog` is the project's broad editorial fallback, including opinions, reviews and analysis. The threshold and margin still require evaluation on adjudicated operational inputs before a claim of production precision. Implementation does not establish that precision.

### CK-003-LAYOUT — Module boundaries and immutable configuration

Use `from datacollectors.content_kind import classify, KindContext, ScoreConfig`. Classification and application remain deterministic and perform no file/network I/O; registry loading and journal I/O remain caller-owned. `normalize.py` owns general cleanup, URL and media normalization only; it accesses the context model privately to retain pre-cleanup evidence. Classification imports belong to `content_kind`, not `normalize.py`. Per-kind scoring predicates return identity/form/corroboration observations; the shared scoring function applies gates and precedence without changing the heuristic.

```python
from dataclasses import replace
from datacollectors.content_kind import classify, DEFAULT_CONFIG

candidate = replace(DEFAULT_CONFIG, editorial_threshold=4)
decision = classify(bean, context=context, config=candidate, explain=True)
```

`ScoreConfig` is frozen and its cap mappings are read-only. Candidate evaluation passes configuration explicitly; calibration does not mutate shared globals. `DEFAULT_CONFIG` is the sole configuration representation; no compatibility `CONFIG` mapping or dictionary-access adapter is maintained. Context deserialization lives in `models.py`, and shared precision/recall/interval arithmetic in `metrics.py`; callers import these owners directly rather than through CLI re-exports. Replay selects the classifier package for new archives and archived `normalize.py` only for historical bundles. Keep the authoritative document and source YAML at their existing paths. Generated reports and full examples remain outside the runtime package and small test fixtures.

### CK-004 — Preserve inputs before cleanup

Retain original/pre-cleanup title, site name, site description, feed title and feed description alongside cleaned fields. Removing a title suffix such as “Rafe's Blog” must not remove evidence before classification. Also retain original/final/canonical URLs separately, actual item/feed provenance, native type, tags, source defaults, bound schema, sections, byline/date, visible headline/body, page role and extraction status.

`KindContext` carries raw publication fields, feed/native item identity and extracted page features. Classification callers capture raw fields before cleanup; ordinary cleanup without classification context does not inject transient objects into storage payloads. Numeric traces are retained in `KindDecision.details`. Incoming source tags/defaults are hints. A generic `site` default cannot veto stronger evidence. A bare `default_kind="news"` does not establish reporting identity. Missing schema or failed body extraction contributes **zero**, rather than negative evidence.

### CK-005 — Editorial-family scores

Take the strongest applicable signal within each evidence family, up to its cap, then sum across independent families. Do not add synonymous or copied observations within a family.

| Signal | Points | Evidence family / cap |
|---|---:|---|
| Actual ordinary text-publication RSS/Atom item provenance | 5 | Provenance/platform / 5 |
| Verified publication-platform item, e.g. Substack publication `/p/<slug>` | 5 | Provenance/platform / 5 |
| `/blog/<leaf>` | 5 | URL route / 5 |
| `/post/<leaf>`, `/posts/<leaf>`, `/articles/<leaf>`, `/journal/<leaf>`, `/notes/<leaf>` or `/news/<leaf>` | 3 | URL route / 5 |
| `/stories/<leaf>`, `/updates/<leaf>` or `/insights/<leaf>` | 3 | URL route / 5 |
| Calendar-valid date path plus leaf, e.g. `/2019/05/18/story`, `/2019/05/story` or `/2019/story` | 3 | URL route / 5 |
| Explicit blog/publication identity in raw title, site/feed name or description | 4 | Publisher identity / 4 |
| Exact `blog` hostname label or actual `.blog` suffix | 4 | Publisher identity / 4 |
| Visible article headline/body with byline or publication date | 3 | Item structure / 4 |
| Visible publication listing of dated stories | 3 | Item structure / 4 |
| Generic `Article` bound to the current main entity | 3 | Item structure / 4 |
| Specific editorial schema bound to the current main entity | 4 | Item structure / 4 |
| Developed essay, tutorial, review or event-report structure in available title/summary/body (CK-018-EDITORIAL) | 3 | Item structure / 4 |
| Corroborated reporting identity, including reviewed newswire/byline or publication credit | 4 | Publisher identity / 4 |
| Reviewed publication-specific detail route, e.g. live coverage or a CMS news-item endpoint | 3 | URL route / 5 |

RSS plus Substack identity contributes 5, not 10. `/blog/2019/05/18/story` contributes 5 for its route. A title suffix, site name and feed name copied from one CMS contribute at most 4 together. Schema, byline and date from the same item structure contribute at most 4 together.

“News”, “blog” or “journal” used merely as a topic is not publication identity. Require a self-description, publication name/header or reviewed source assertion. Record any input truncation.

### CK-006 — Editorial-subtype scores

Evaluate only after the editorial family crosses its threshold. Within each subtype, take the strongest contribution per family: publisher identity cap **4**, URL route cap **5**, bound schema cap **5**, and document-form cap **5** (CK-018-EDITORIAL). Source defaults, feed identity and site identity share the publisher cap. Independent families can add together.

| Signal | Subtype | Points | Family |
|---|---|---:|---|
| Bound `BlogPosting` | blog | 5 | Bound schema |
| `/blog/<leaf>` | blog | 5 | URL route |
| Explicit blog/newsletter identity, including supported feed identity or blog host | blog | 4 | Publisher identity |
| Reviewed reporting-source identity | news | 4 | Publisher identity |
| Clear newspaper/reporting identity in raw publication fields | news | 3 | Publisher identity |
| Bound `NewsArticle` with visible reporting support | news | 4 | Bound schema |
| Reviewed issuer/wire release-source identity | press_release | 4 | Publisher identity |
| `/press-releases/<leaf>` or `/news-releases/<leaf>` | press_release | 3 | URL route |
| Developed personal reflection, review, opinion or authored explanatory argument | blog | 3 | Document form |
| Main-item reporting of an identifiable event with attributed facts, interview or reported live updates | news | 4 | Document form |
| Explicit current issuer release/launch identity in headline and release body, not merely a mentioned announcement | press_release | 5 | Document form |
| Verified publisher is the issuer of the announced product/company event | press_release | 4 | Publisher identity |

CK-018-EDITORIAL defines the corroboration and exclusions for the document-form rows. Scores must not be derived from `kind_rationale` or saved `kind` at runtime. A `/news/` route does not establish reporting or a release subtype. Generic `Article`, `og:type=article`, author/date and topic tags do not distinguish subtypes. Unknown-source `NewsArticle` without corroboration cannot independently force `news`. Schema must describe the selected main item, not a sidebar, cited document or recommendation. News about an announcement stays editorial; a release needs issuer/wire or document-form evidence.

### CK-007 — URL, feed and page-role safeguards

- Parse URLs. Match exact hostname labels and path-segment boundaries, not arbitrary substrings, query values or fragments. `blog.example.org` and `example.blog` are useful priors; `myblogsoftware.example` is not. Preserve path case and redirect provenance. The observed final retrieval URL can supply route/official-host identity; a canonical assertion alone cannot. Conflicting recognized original/final document families abstain with both URL fields recorded. Canonical URLs cannot transfer host trust automatically.
- Separate leaves from indexes. `/blog/story` receives the leaf score; `/blog/` needs publication/listing evidence. Bare date paths may be archives; invalid dates do not score. Scholarly `/articles/` or `/journal/` and reference/release `/notes/` require stronger document evidence to take precedence.
- Support customized publication routes through platform evidence or reviewed rules. Ghost/WordPress/Jekyll/Hugo may publish root-level slugs. WordPress `?p=<id>` or `/archives/<id>` requires corroboration; Substack `/p/<slug>` requires verified publication/platform identity. Missing `/blog/` is not evidence against a blog.
- RSS provenance means an actual collected item, not merely discovering a feed link. A homepage/archive URL requires explicit publication identity before receiving the RSS editorial prior; a generic homepage linked from a feed is not thereby an article. Podcast, job, procurement, scholarly, forum and comment feeds retain their specialized semantics; WordPress feeds can contain custom post types.
- An exact `forum` host label or actual `.forum` suffix is a forum prior. Corroborated thread structure, such as Discourse `/t/<slug>/<id>` with discussion content, resolves to `post`; `/c/...` category indexes do not become individual posts. Forum identity alone does not force `blog`. The collector currently skips `post`; retention changes are separate work.
- Publication-wide mappings exclude utility pages. A blog homepage can be a publication listing without making its privacy or checkout page a blog entry.

### CK-008 — Worked decisions and failure modes

| Evidence | Intended result | Reason |
|---|---|---|
| `rafelangston.com/`, raw “Rafe's Blog” identity and dated story listing | blog; listing | Publisher 4 + structure 3 establishes publication; blog identity 4 selects subtype. |
| SecretFig `/p/<slug>` with verified Substack publication identity | blog | Platform 5 establishes family; newsletter identity supports blog. |
| `/blog/a-story` without schema | blog | Route 5 establishes family and subtype. |
| `/2019/05/18/a-story` with body/byline | blog fallback | Route 3 + structure 3; reporting/release subtype remains unproven. |
| Unknown-source `/news/a-story`, no corroboration | site | Route 3 alone is below threshold. |
| Ordinary text-publication RSS item, no subtype evidence | blog fallback | Provenance 5 establishes family. |
| Issued RFP from RSS under `/news/` | procurement_notice | Specific request identity precedes editorial scoring. |
| Reporting article about an RFP | news or blog | Subject mentions do not establish an issued request. |
| Corroborated scholarly paper under `/articles/` | research_paper | Specific document identity wins. |
| `/blog/` index with no publication/listing evidence | site | Leaf rule does not apply. |
| Blog publisher's `/privacy` | site | Utility-page exclusion. |
| Editorial family established; tied subtype scores | blog fallback with disagreement trace | No supported subtype wins by the required margin. |

Regression coverage must include raw identity lost during cleanup, missing schema, RSS entries incorrectly left as site, root/custom permalinks, correlated CMS signals, indexes mistaken for details, topic words mistaken for identities, news sections mistaken for reporting, forums mistaken for blogs and publisher mappings leaking onto utility pages.

### CK-009 — Score traces and calibration

Version the scoring configuration. Preserve `family_score`, per-subtype scores, signal IDs, field provenance, raw and capped contributions, excluded signals, winning margin, page role and reason. Sampled replay snapshots must retain the raw publication fields consumed by the scorer. Evidence storage does not affect the guess; it supports debugging and later evaluation. No upload is required.

```python
# Decision outline; detailed precedence and retained compatibility routes: CK-017-BASE.
if verified_specific_kind:
    return verified_specific_kind
if specialized_form_kind:  # CK-018-FORM: gated, independent evidence
    return specialized_form_kind
if non_editorial_primary_role:  # CK-018-ROLE, positive corroboration
    return "site"
if recurring_format_kind:  # CK-010, after stronger identities/mappings
    return recurring_format_kind
if utility_page:
    return "site"
family_score = sum(strongest_signal_per_family.values())
if family_score < 5:
    return "site"
if supported_top_score >= 4 and subtype_margin >= 2:
    return supported_top_subtype
return "blog"  # article_subtype_fallback
```

Pros:

- Recovers publication items lacking structured metadata and makes contributions explainable.
- Preserves specialized identities while allowing explicit subtype uncertainty.

Cons:

- Starting weights need calibration; they do not establish production accuracy.
- Publisher assertions and custom routes need maintained exceptions and negative fixtures.

References: [WordPress permalinks](https://wordpress.org/documentation/article/settings-permalinks-screen/), [WordPress feed variants](https://developer.wordpress.org/advanced-administration/wordpress/feeds/), [Ghost routing](https://docs.ghost.org/themes/routing), [Substack publication RSS](https://support.substack.com/hc/en-us/articles/360038239391-Is-there-an-RSS-feed-for-my-publication), [Discourse feeds](https://meta.discourse.org/t/finding-discourse-rss-feeds/264134), and [article structured data](https://developers.google.com/search/docs/appearance/structured-data/article). Numeric weights are this project's proposal, not recommendations from these sources. See the [pattern-scoring research report](../exa-results/content-kind-2026-12-08/pattern-scoring-research.html) for findings and examples.

## CK-010 — Retained recurring game, lottery and horoscope determination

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

This section covers every canonical string in `utils/kinds.py`. Legacy identity routes remain implemented, and the corpus-derived scoring additions are implemented in v3. Numeric editorial scores apply to `blog`, `news` and `press_release`; CK-018-FORM defines separate corroboration scores for selected specialized forms. Other kinds retain explicit identity/rule gates.

### CK-017-BASE — Shared routes and precedence

The current decision order is native/primary identity and conflicts, reviewed registry mapping, explicit procurement, corroborated specific schema/format, specialized form gates, positive non-editorial page role, recurring format, RSS job/podcast default, editorial scoring, retained corroborated editorial format, then explicit non-news policy/default compatibility fallback. Conflicting reviewed mappings versus strong identity or specific schema can produce `site`. More-specific ordering inside primary-document detection is native SEC provenance, official URL, compatible official feed, then explicit earnings/financial/release/contract evidence. CK-003 specifies editorial scoring; CK-010 retains recurring formats.

Every canonical kind can be selected by a matching reviewed registry rule subject to CK-013 and conflict checks. Every canonical **non-news** kind can also be selected by an eligible `non_news` source policy with that `kind_hint`, or by a valid explicit legacy non-news default as the last fallback. Policy eligibility requires a matching destination host and detail identity; the legacy default is weaker and does not independently verify document form. These are existing compatibility routes, not invented generic text detectors. No-match input does not gain a specific kind merely because that kind exists in the taxonomy. The checked-in registry contains the three scoped mappings documented in CK-013.

Official host lists include only explicitly configured names (including `www` variants where listed); arbitrary subdomains are not implicitly trusted. Prefix rules use segment boundaries. Official collection mappings can be broader than detail-document recognition; their limitations are stated below. Editorial scores cannot override an established specialized document identity.

### CK-017-POST — `post`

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

Implemented: retained puzzle/game answer, hint, clue, solution and lottery draw/result rules in CK-010 emit `game` (`recurring_game` or `recurring_lottery`). Section plus edition-title corroboration can resolve otherwise generic titles. Reporting-title exclusions apply. Run after stronger identities/mappings and before editorial scoring; no numeric threshold.

**Corpus-derived v3 rule:** Add a playable-game gate under CK-018-FORM while retaining CK-010 unchanged. Gameplay guides and reviews do not become `game` merely because that is their topic. The corpus contains such labels; they require review rather than silently broadening this kind.

### CK-017-HOROSCOPE — `horoscope`

Implemented: retained horoscope/astrology/zodiac/tarot forecast and reading rules in CK-010 emit `horoscope` (`recurring_horoscope`), including section-assisted edition titles. A topic mention or reporting article is insufficient. Same precedence as `game`; no numeric threshold.

### CK-017-BLOG — `blog`

Implemented: supported main-item `BlogPosting`, `OpinionNewsArticle`, `ReviewNewsArticle` or `AnalysisNewsArticle` with prose/detail role; editorial labels plus prose; supported editorial path sections plus prose; and GitHub repository release routes emit `blog`. Home/listing/profile/utility exclusions currently apply to format detection. Scored revision: CK-005 family score >=5 and CK-006 blog score >=4 with margin >=2, or editorial-family fallback when no subtype wins. Publication listings become eligible under CK-007. Specialized identities and CK-010 precede this scoring.

**Corpus-derived v3 rule:** CK-018-EDITORIAL adds personal voice, reviews, tutorials and developed explanation as document-form evidence. CK-018-ROLE excludes established reference/tool/resource pages even under `/blog/`; CK-018-FORM gives corroborated primary media and specialized forms precedence. A blog host or Substack route does not force all items to blog.

### CK-017-NEWS — `news`

Implemented: host-eligible detail item under reporting policy, or mixed policy with a configured reporting path or bound `NewsArticle`, emits `news`. A bare news default is ignored. Scored revision: CK-005 family >=5, CK-006 news >=4 and margin >=2; reporting-source and corroborated document evidence are required. `/news/` alone is insufficient. Failure to resolve a subtype after establishing editorial family falls back to `blog`, not speculative news.

**Corpus-derived v3 rule:** Event reporting, cultural interviews, incident digests and live coverage can add document-form points under CK-018-EDITORIAL. Newswire attribution and non-English reporting must be supported. Company launch posts and independent reporting of the launch require distinct publisher-role evidence.

### CK-017-SITE — `site`

Implemented: unresolved nonempty input emits `site`; explicit cases include Hacker News linked “Show HN” items and GitHub repository roots. Incompatible authoritative candidates also emit `site` with conflict evidence. Empty input returns `None`, not `site`. Scored revision: utility exclusion or editorial-family score <5 emits `site` after higher-priority specific decisions. Established editorial family with uncertain subtype instead emits `blog`. `site` is the generic fallback, never a veto on stronger evidence.

**Corpus-derived v3 rule:** CK-018-ROLE explicitly covers encyclopedias, maintained catalogs/resource lists, databases, tools, support/contact pages and reference indexes. Positive role evidence overrides generic publication routes; absence of prose does not. Publication homepages/listings remain governed by CK-007.

### CK-017-JOB — `job`

Implemented: Hacker News native `job`; bound main-item `JobPosting` with prose/detail role; or host-eligible RSS non-news job policy emits `job`. General policy/mapping routes below also apply. A careers index or article discussing hiring is insufficient for the schema route. No numeric editorial score.

**Corpus-derived v3 rule:** CK-018-FORM adds ATS/detail identity plus role and application evidence. Careers indexes labeled job in the corpus conflict with the current individual-posting definition: retain them as `site` pending an explicit taxonomy change. A trusted ATS query such as an item ID may support a detail page only when the rendered item agrees.

### CK-017-PODCAST — `podcast`

Implemented: bound `PodcastEpisode` with prose/detail role; podcast labels plus prose and either a `/podcasts/` section or RSS origin; or host-eligible RSS non-news podcast policy emits `podcast`. Home/listing/profile/utility pages are excluded from format detection. A feed link or embedded episode on another primary document is insufficient. No numeric editorial score.

**Corpus-derived v3 rule:** Episode labels, show/guest identity, number/runtime and item-bound audio evidence are scored under CK-018-FORM. A text summary/transcript on Substack or a blog can represent the episode. Adjacent episodes or a mention of someone else’s podcast cannot establish this item’s identity.

### CK-017-CONTRACT — `contract`

Implemented: exact SAM.gov `/award` or USAspending.gov `/award` host/path mappings, or matching contract-title plus contract-opening patterns emit `contract`. This taxonomy includes award documents. Mere procurement discussion or an issued solicitation does not establish a contract. Specific identity precedes editorial scoring; no numeric threshold.

### CK-017-PROCUREMENT_NOTICE — `procurement_notice`

Implemented: exact SAM.gov `/opp` identity or corroborated issued-request evidence (CK-011) emits `procurement_notice`. Explicit request detection excludes home/listing/profile/utility roles. Notice identity, scope/response instructions and other request evidence matter; deadlines alone do not. A news article about an RFP stays editorial. RFP/RFQ/RFI share this kind; optional tags and deferred Beansack distinction follow CK-011. No editorial score.

### CK-017-FINANCIAL_REPORT — `financial_report`

Implemented: host-eligible detail under non-news financial-report policy, or recognized financial-report title prefix under an eligible press-release policy, emits `financial_report` (`item_financial_report`). Earnings detection runs first when its conditions hold. Discussion of financial performance alone is insufficient. No editorial score.

### CK-017-EARNINGS_REPORT — `earnings_report`

Implemented: earnings-title pattern on a host-eligible detail item with non-news press-release/earnings policy emits `earnings_report` (`item_earnings`). This check precedes financial-report and generic release detection. A reporting article about earnings without issuer/release policy does not qualify through this rule. No editorial score.

**Corpus-derived v3 rule:** CK-018-FORM requires issuer results-document identity and an accounting period plus actual results evidence. An investor-news route alone or a third-party earnings roundup does not qualify. The corpus’s sector roundup label is a review case.

### CK-017-SEC_FILING — `sec_filing`

Implemented: native `sec_edgar` provenance, or exact SEC host with `/archives/edgar` or `/ixviewer` path mapping, emits `sec_filing`. Native/official identity precedes title/topic clues and editorial scoring. An earnings discussion outside that filing identity is not a filing. No numeric threshold.

### CK-017-PRESS_RELEASE — `press_release`

Implemented: explicit “press release:”, “news release:” or “media release:” title/opening label plus eligible press policy or release tags emits `press_release`; eligible non-news policy can also provide this fallback. Earnings/financial specialization runs first. Scored revision: CK-005 family >=5 and CK-006 release >=4 with margin >=2, unless definitive reviewed identity resolves directly. Release path alone is insufficient; reporting about a release is not the release.

**Corpus-derived v3 rule:** CK-018-EDITORIAL allows corroborated first-party product/version launches under `/blog/` and organization announcements under `/news/`. Issuer identity plus release-document form can outscore the blog route; routine changelogs, engineering explanations and personal “shipped” updates are not automatically releases.

### CK-017-OFFICIAL_STATEMENT — `official_statement`

Implemented: exact SEC statement feeds (`/news/statements.rss` or `/news/speeches-statements.rss`) with a compatible SEC destination emit `official_statement`. Otherwise only the general reviewed mapping/policy/default routes below currently apply. An official quoted in a news article does not establish document identity. No numeric editorial score.

### CK-017-ENFORCEMENT_ACTION — `enforcement_action`

Implemented: exact SEC administrative-proceedings or litigation-releases feeds with a compatible SEC destination emit `enforcement_action`. Other sources require the general explicit mapping/policy routes below. Mentions of an investigation or enforcement action in reporting do not qualify by topic alone. No numeric editorial score.

### CK-017-LEGISLATIVE_BILL — `legislative_bill`

Implemented: Congress.gov `/bill` or `/legislation`, GovTrack `/congress/bills`, LegiScan paths containing a `bill` segment, GovInfo `BILLS-` packages or bills collection feeds emit `legislative_bill`. Official feed destination compatibility applies. A news article about legislation does not inherit this kind. No numeric editorial score.

### CK-017-LEGISLATIVE_PROPOSAL — `legislative_proposal`

Implemented coverage: general reviewed registry, eligible non-news source policy or valid explicit non-news default only; there is no dedicated generic proposal-text detector. A future detector must establish an issued proposal as the primary document and distinguish it from a bill, enacted law and commentary. No proposed numeric weights currently exist for this kind; otherwise unresolved input remains `site` or its supported editorial kind.

### CK-017-ENACTED_LAW — `enacted_law`

Implemented: Congress.gov `/public-law`; GovInfo `PLAW-`, `STATUTE-` or `USCODE-` package routes; or compatible public-law/statute/US-code collection feeds emit `enacted_law`. Do not infer enactment from a proposal or bill topic. No numeric editorial score.

### CK-017-REGULATION — `regulation`

Implemented: exact eCFR host path mapping, or GovInfo `CFR-` package/compatible CFR feed, emits `regulation`. The existing eCFR mapping is broad (`/` prefix); it does not independently prove a detail-page role. Treat tightening this mapping as a separate behavior change with fixtures. Proposed rules and consultation notices belong to `rulemaking_notice` when that is their verified identity. No numeric editorial score.

### CK-017-RULEMAKING_NOTICE — `rulemaking_notice`

Implemented: FederalRegister.gov `/documents`, Regulations.gov `/document` or `/docket`, GovInfo `FR-` package routes or compatible Federal Register feeds emit `rulemaking_notice`. This is the existing collection-level mapping; not every Federal Register document is a proposed rule. A reporting article about regulation is not the notice. No numeric editorial score.

### CK-017-COURT_OPINION — `court_opinion`

Implemented: SupremeCourt.gov `/opinions`, CourtListener `/opinion`, Law.Justia.com `/cases`, GovInfo `USCOURTS-`/`USREPORTS-` packages or compatible court-opinion feeds emit `court_opinion`. Exact host/path identity matters; legal commentary does not qualify by subject. No numeric editorial score.

**Corpus-derived review:** The corpus supplies 159 GovInfo court-document rows, reinforcing exact collection/package provenance. Party names, case numbers or “judicial publications” tags alone must not classify arbitrary content as an opinion. Existing collection breadth remains explicit; labels do not prove every court document is an opinion.

### CK-017-LAWSUIT — `lawsuit`

Implemented: exact CourtListener `/docket` mapping emits `lawsuit`. The label represents the existing docket mapping and does not prove a complaint has been filed or a new lawsuit initiated. An article discussing litigation is insufficient. No numeric editorial score.

### CK-017-GOVERNMENT_REPORT — `government_report`

Implemented: compatible GovInfo GAO-report, congressional-report or committee-print collection feeds (`gaoreports`, `crpt`, `cprt`) emit `government_report`. Other sources need a general explicit mapping/policy route below; government-host identity alone is insufficient. No numeric editorial score.

### CK-017-BUDGET_DOCUMENT — `budget_document`

Implemented: compatible GovInfo `budget` or `erp` collection feeds emit `budget_document`. This preserves the existing Economic Report of the President collection mapping. Other sources require explicit mappings/policies; a news story about a budget is not a budget document. No numeric editorial score.

### CK-017-LEGISLATIVE_RECORD — `legislative_record`

Implemented: compatible GovInfo `crec`, `crecb`, `hjournal` or `sjournal` collection feeds emit `legislative_record`. These identify proceedings/records rather than a bill or reporting about proceedings. Other sources require explicit mappings/policies. No numeric editorial score.

### CK-017-HEARING — `hearing`

Implemented: compatible GovInfo `chrg` collection feed emits `hearing`. Other sources require explicit mappings/policies; a hearing announcement or article about testimony is not automatically a hearing document/transcript. No numeric editorial score.

### CK-017-RESEARCH_PAPER — `research_paper`

Implemented: recognized arXiv abstract/HTML/PDF or IACR eprint detail routes; bound `ScholarlyArticle`/`MedicalScholarlyArticle` plus prose/detail role; or corroborated citation metadata emits `research_paper`. Citation route requires title/author/publication date, title agreement, prose, and venue identity or abstract-plus-references structure. Conflicting specific schema abstains. `/articles/`, a DOI mention or cited paper alone is insufficient. Specific identity precedes editorial scoring; no numeric threshold.

**Corpus-derived v3 rule:** Original-study identity plus methods/results and author/venue/citation evidence can resolve through CK-018-FORM even on publisher `/research/` or `/blog/` pages. A survey invitation, project description, research-direction essay or dataset is insufficient by itself; several corpus rationales need this distinction.

### CK-017-WHITEPAPER — `whitepaper`

Implemented coverage: reviewed registry, eligible non-news policy/default compatibility routes and the corroborated report-form gate in CK-018-FORM. Publisher designation must refer to the primary document when adding reviewed rules, not an embedded promotion or article about a whitepaper. Scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM defines a report/whitepaper gate for the report itself or a substantive publisher-hosted representation. “Report is live” alone is an announcement, not proof that this page is the report. The four corpus labels all come from one publisher and need primary-document verification.

### CK-017-TECHNICAL_DOCUMENTATION — `technical_documentation`

Implemented: bound main-item `TechArticle` or `APIReference` plus prose/detail role emits `technical_documentation`; a reviewed docs-host/prefix rule can also resolve it. Conflicting specific schema abstains. A tutorial topic, generic “guide” tag, code snippet or `/notes/` path alone is insufficient. Specific document identity precedes broad editorial scores; no numeric threshold.

**Corpus-derived v3 rule:** CK-018-FORM covers coherent language lessons, API/reference examples, system interoperability factsheets and structured training resources. A technical topic or author explaining an engineering experience remains blog without instructional/reference document form. Interactive teaching can qualify; standalone calculators remain site.

### CK-017-IMAGE — `image`

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-image detection is delegated to CK-018-FORM. A thumbnail, Open Graph image, inline image or file extension alone does not trigger this kind. Media detection must establish that the primary item is the image; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies primary-artwork/image scoring for image-centered pages and portfolios, including little-prose artwork pages. Native social/forum identity still resolves to `post`; empty text or a thumbnail does not establish image.

### CK-017-VIDEO — `video`

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-video detection is delegated to CK-018-FORM. An embedded video or `VideoObject` incidental to an article must not silently reclassify the article. Detection requires primary-media identity; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies video scoring for primary recordings, lectures, showreels, video episodes and reviewed player-item routes. A blog wrapper can be video when the recording is the main item; an incidental embed is insufficient. Native social posts keep `post`.

### CK-017-AUDIO — `audio`

Implemented coverage: general reviewed registry, eligible non-news policy/default compatibility routes and CK-018-FORM. Primary-audio detection is delegated to CK-018-FORM. An enclosure or embedded recording alone does not establish primary audio identity. Verified podcast identity resolves to `podcast` when supported. Detection requires primary-media identity; scoring follows CK-018-FORM.

**Corpus-derived v3 rule:** CK-018-FORM supplies audio scoring for songs, DJ mixes/sets and live-radio streams. A podcast episode resolves to `podcast`; a song in a newsletter is not a podcast merely because the publisher also hosts episodes.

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
