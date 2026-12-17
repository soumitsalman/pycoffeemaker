# Canonical bean kind values (JSON kind field).
# Authority: datacollectors/CONTENT_KIND_CLASSIFICATION.md CK-002 / CK-017.
# Subtype tags below are documentation for future use, not tag assignments.

# Scope: Positively identified general pages, indexes and utilities.
# Delineation: Insufficient or conflicting evidence is kind=None inside the collector (CK-020).
# Context: Main page purpose; distinguish a recognized general page from insufficient or
# conflicting evidence.
SITE = "site"

# Scope: Factual reporting about occurrences or developments.
# Delineation: Reporting about a document remains news.
# Context: Attribution, reporting structure and publisher role.
NEWS = "news"

# Scope: Opinion, review, analysis, tutorial and authored essays; broad editorial fallback.
# Delineation: Maintained manuals are documentation; factual reporting is news.
# Context: Authorial stance, article structure and publication context.
# Future tags: opinion, review, analysis, tutorial
BLOG = "blog"

# Scope: Individual social, microblog or forum entries.
# Delineation: Profiles, feeds and externally shared destination pages do not qualify.
# Context: Native item identity, platform permalink and thread/status structure.
# Future tags: social, forum
POST = "post"

# Scope: Commercial product or service detail pages, including application marketing pages.
# Delineation: Repositories/packages are repository; product reviews are blog.
# Context: Specifications, pricing, availability, service scope and purchase/contact actions.
# Future tags: product, service
OFFERING = "offering"

# Scope: Procurement solicitations, notices, contracts and awards.
# Delineation: Coverage of procurement retains its editorial kind.
# Context: Issuing party, request/agreement identity, response instructions or award details.
# Future tags: rfp, rfq, rfi, contract, award
PROCUREMENT = "procurement"

# Scope: Financial statements and issuer earnings/results documents.
# Delineation: SEC filings are sec_filing; financial reporting articles are news.
# Context: Issuer identity, reporting period and financial statements/results.
# Future tags: financial_statements, earnings
FINANCIAL_REPORT = "financial_report"

# Scope: SEC EDGAR filings and their filing detail representations.
# Delineation: Articles discussing filings retain their editorial kind.
# Context: EDGAR provenance and accession/form identity.
# Future tags: 10_k, 10_q, 8_k, other verified form identifiers
SEC_FILING = "sec_filing"

# Scope: Press releases and official statements.
# Delineation: Specialized documents such as earnings releases retain their specific kind.
# Context: Issuer identity, release/statement form and primary document purpose.
# Future tags: press_release, official_statement
ANNOUNCEMENT = "announcement"

# Scope: Specific judicial or administrative cases and their documents.
# Delineation: Generally applicable laws/rulemaking are legislation_and_regulation; case coverage
# remains news/blog.
# Context: Named parties, case/docket identity and adjudicative purpose; a case number alone is
# insufficient.
# Future tags: complaint, docket, motion, order, court_opinion, judgment, settlement,
# enforcement_action
LEGAL_CASE = "legal_case"

# Scope: Bills, proposals, laws, regulations, rulemaking notices and related legislative
# proceedings.
# Delineation: Case-specific adjudication or enforcement is legal_case.
# Context: Legislative/regulatory authority, document stage and generally applicable rule versus
# specific proceeding.
# Future tags: legislative_bill, legislative_proposal, enacted_law, regulation, rulemaking_notice,
# legislative_record, hearing
LEGISLATION_AND_REGULATION = "legislation_and_regulation"

# Scope: Government reports and budget documents.
# Delineation: Government authorship alone is insufficient; laws, cases and solicitations retain
# their specific kinds.
# Context: Issuing body and substantive report/budget form.
# Future tags: report, budget
GOVERNMENT_REPORT = "government_report"

# Scope: Scholarly papers, preprints and substantive whitepapers.
# Delineation: Datasets are repository; research commentary is blog.
# Context: Paper identity, methods/results or explicit whitepaper form, authors and publisher.
# Future tags: research_paper, preprint, whitepaper
RESEARCH = "research"

# Scope: Maintained technical manuals, API documentation, factual references and glossaries.
# Delineation: Personal explanatory articles are blog; underlying software repositories/packages
# are repository.
# Context: Reference/task structure and maintained documentation context.
# Future tags: technical, api, manual, reference, glossary
DOCUMENTATION = "documentation"

# Scope: Software repositories, packages, structured data publications and dataset detail/access pages.
# Delineation: Commercial product/service pages are offering; manuals are documentation; papers using the data are research; general resource indexes are site.
# Context: Repository/package or dataset identity; source files, versions, install/dependency information, data schema/collection description or access/download mechanism.
# Future tags: code, package, dataset
REPOSITORY = "repository"

# Scope: Playable games, recurring puzzle help and lottery results.
# Delineation: Game reviews/reporting retain their editorial kind.
# Context: Play controls or recurring puzzle/draw identity.
# Future tags: playable, puzzle, lottery
GAME = "game"

# Scope: Astrology, zodiac and tarot forecasts/readings.
# Delineation: Reporting or commentary about astrology remains editorial.
# Context: Forecast/reading form, sign or edition context.
# Future tags: astrology, tarot
HOROSCOPE = "horoscope"

# Scope: Individual job openings.
# Delineation: Careers pages and vacancy indexes are site.
# Context: Specific role, employer, vacancy identity and application information.
JOB = "job"

# Scope: Individual podcast episodes and episode detail pages.
# Delineation: Show indexes do not qualify; a video episode remains podcast when episode identity
# is established.
# Context: Show/episode identity, episode metadata and primary item.
PODCAST = "podcast"

# Scope: Primary image items and image detail pages.
# Delineation: Embedded illustrations/thumbnails do not change the containing document kind.
# Context: Main-item identity and image presentation/download context.
IMAGE = "image"

# Scope: Primary standalone videos and video detail pages.
# Delineation: Established podcast episodes are podcast; embedded clips alone are insufficient.
# Context: Main video identity, player/media metadata and containing page purpose.
VIDEO = "video"

# Scope: Primary standalone audio items and audio detail pages.
# Delineation: Podcast episodes are podcast; embedded audio alone is insufficient.
# Context: Main audio identity and player/media metadata.
AUDIO = "audio"

# Scope: Specific conferences, webinars, meetups, concerts and other event detail pages.
# Delineation: Event coverage remains editorial; legal hearing records retain the appropriate
# legal kind.
# Context: Event identity, schedule and venue/online attendance information.
# Future tags: conference, webinar, meetup, concert
EVENT_INFORMATION = "event_information"


VALID_KINDS = [
    SITE,
    NEWS,
    BLOG,
    POST,
    OFFERING,
    PROCUREMENT,
    FINANCIAL_REPORT,
    SEC_FILING,
    ANNOUNCEMENT,
    LEGAL_CASE,
    LEGISLATION_AND_REGULATION,
    GOVERNMENT_REPORT,
    RESEARCH,
    DOCUMENTATION,
    REPOSITORY,
    GAME,
    HOROSCOPE,
    JOB,
    PODCAST,
    IMAGE,
    VIDEO,
    AUDIO,
    EVENT_INFORMATION,
]
