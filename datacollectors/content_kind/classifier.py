"""CK-003/010/017: document identity, precedence and final classification."""
import os
import re
import unicodedata
from dataclasses import replace
from urllib.parse import urlparse, urlunparse, unquote, urlsplit
from utils.fields import (
    CONTENT,
    KIND,
    SUMMARY,
    TAGS,
    TITLE,
    URL,
)
from utils.kinds import (
    BLOG,
    BUDGET_DOCUMENT,
    CONTRACT,
    COURT_OPINION,
    EARNINGS_REPORT,
    ENACTED_LAW,
    ENFORCEMENT_ACTION,
    FINANCIAL_REPORT,
    GAME,
    GOVERNMENT_REPORT,
    HEARING,
    HOROSCOPE,
    JOB,
    LAWSUIT,
    LEGISLATIVE_BILL,
    LEGISLATIVE_RECORD,
    NEWS,
    OFFICIAL_STATEMENT,
    PODCAST,
    POST,
    PRESS_RELEASE,
    PROCUREMENT_NOTICE,
    REGULATION,
    RESEARCH_PAPER,
    RULEMAKING_NOTICE,
    SEC_FILING,
    SITE,
    TECHNICAL_DOCUMENTATION,
)
import utils.kinds as _kinds_mod
from .models import KindContext, KindDecision, KindPolicy, RSS_GROUP_POLICIES, KIND_CONTEXT_KEY, KIND_DECISION_KEY
from .procurement import procurement_evidence, SUBTYPE_TAGS
from . import scoring

CANONICAL_KINDS = frozenset(
    value for name, value in vars(_kinds_mod).items()
    if name.isupper() and isinstance(value, str)
)
NON_NEWS_KINDS = CANONICAL_KINDS - {NEWS}

_POLICY_MODES = frozenset({"unknown", "reporting", "mixed", "non_news"})
_HTTP_SCHEMES = frozenset({"http", "https"})
_SEC_HOSTS = frozenset({"sec.gov", "www.sec.gov"})
_GOVINFO_HOSTS = frozenset({"govinfo.gov", "www.govinfo.gov"})
_GITHUB_HOSTS = frozenset({"github.com", "www.github.com"})
_ARXIV_HOSTS = frozenset({"arxiv.org", "www.arxiv.org"})
_IACR_HOSTS = frozenset({"eprint.iacr.org"})
_NEWSARTICLE_TYPES = frozenset({"newsarticle"})
_BLOG_SCHEMA_TYPES = frozenset({"blogposting"})
_PODCAST_SCHEMA_TYPES = frozenset({"podcastepisode"})
_BLOG_LABELS = frozenset({
    "blog", "opinion", "editorial", "analysis", "review", "reviews",
    "tutorial", "tutorials", "how-to", "guide", "guides", "newsletter",
    "changelog", "release notes",
})
_PODCAST_LABELS = frozenset({"podcast", "podcasts", "podcast episode"})
_BLOG_PATH_SEGMENTS = frozenset({
    "opinion", "editorials", "reviews", "tutorials", "how-to", "newsletters", "changelog",
})
_PODCAST_PATH_SEGMENTS = frozenset({"podcasts"})
_RELEASE_LABELS = ("press release:", "news release:", "media release:")
_RELEASE_TAGS = frozenset({"press release", "news release", "media release"})
_OPENING_MAX_CHARS = 240

SEC_DOCUMENT_FEEDS = {
    "https://www.sec.gov/news/statements.rss": OFFICIAL_STATEMENT,
    "https://www.sec.gov/news/speeches-statements.rss": OFFICIAL_STATEMENT,
    "https://www.sec.gov/enforcement-litigation/administrative-proceedings/rss": ENFORCEMENT_ACTION,
    "https://www.sec.gov/enforcement-litigation/litigation-releases/rss": ENFORCEMENT_ACTION,
}

# factory/feeds.yaml has 199 GovInfo collection feeds. The feed slug is a
# stable, authoritative indicator of document family.
# CK-017: per-kind official GovInfo collection mappings.
GOVINFO_FEED_KIND = (
    (re.compile(r"/rss/bills(?:-enr)?\.xml$", re.IGNORECASE), LEGISLATIVE_BILL),
    (re.compile(r"/rss/plaw\.xml$", re.IGNORECASE), ENACTED_LAW),
    (re.compile(r"/rss/(?:statute|uscode)\.xml$", re.IGNORECASE), ENACTED_LAW),
    (re.compile(r"/rss/cfr\.xml$", re.IGNORECASE), REGULATION),
    (re.compile(r"/rss/fr\.xml$", re.IGNORECASE), RULEMAKING_NOTICE),
    (re.compile(r"/rss/uscourts-[a-z0-9]+\.xml$", re.IGNORECASE), COURT_OPINION),
    (re.compile(r"/rss/usreports\.xml$", re.IGNORECASE), COURT_OPINION),
    (re.compile(r"/rss/chrg\.xml$", re.IGNORECASE), HEARING),
    (re.compile(r"/rss/(?:crec|crecb|hjournal|sjournal)\.xml$", re.IGNORECASE), LEGISLATIVE_RECORD),
    (re.compile(r"/rss/(?:budget|erp)\.xml$", re.IGNORECASE), BUDGET_DOCUMENT),
    (re.compile(r"/rss/(?:gaoreports|crpt|cprt)\.xml$", re.IGNORECASE), GOVERNMENT_REPORT),
)

_GOVINFO_PKG_PREFIXES = (
    (LEGISLATIVE_BILL, ("bills-",)),
    (ENACTED_LAW, ("plaw-", "statute-", "uscode-")),
    (REGULATION, ("cfr-",)),
    (RULEMAKING_NOTICE, ("fr-",)),
    (COURT_OPINION, ("uscourts-", "usreports-")),
)

# Host-plus-path document rules. Prefixes use segment-boundary matching unless
# noted. Paths listed here are matched case-insensitively (SEC/GovInfo/court hosts).
# CK-017-SEC_FILING through CK-017-LAWSUIT: authoritative URL mappings.
_DOCUMENT_PREFIX_RULES = (
    (SEC_FILING, _SEC_HOSTS, ("/archives/edgar", "/ixviewer"), True),
    (PROCUREMENT_NOTICE, frozenset({"sam.gov", "www.sam.gov"}), ("/opp",), True),
    (CONTRACT, frozenset({"sam.gov", "www.sam.gov"}), ("/award",), True),
    (CONTRACT, frozenset({"usaspending.gov", "www.usaspending.gov"}), ("/award",), True),
    (LEGISLATIVE_BILL, frozenset({"congress.gov", "www.congress.gov"}), ("/bill", "/legislation"), True),
    (LEGISLATIVE_BILL, frozenset({"govtrack.us", "www.govtrack.us"}), ("/congress/bills",), True),
    (ENACTED_LAW, frozenset({"congress.gov", "www.congress.gov"}), ("/public-law",), True),
    (REGULATION, frozenset({"ecfr.gov", "www.ecfr.gov"}), ("/",), True),
    (RULEMAKING_NOTICE, frozenset({"federalregister.gov", "www.federalregister.gov"}), ("/documents",), True),
    (RULEMAKING_NOTICE, frozenset({"regulations.gov", "www.regulations.gov"}), ("/document", "/docket"), True),
    (COURT_OPINION, frozenset({"supremecourt.gov", "www.supremecourt.gov"}), ("/opinions",), True),
    (COURT_OPINION, frozenset({"www.courtlistener.com", "courtlistener.com"}), ("/opinion",), True),
    (COURT_OPINION, frozenset({"law.justia.com", "www.law.justia.com"}), ("/cases",), True),
    (LAWSUIT, frozenset({"www.courtlistener.com", "courtlistener.com"}), ("/docket",), True),
)

_ARXIV_ABS_RE = re.compile(r"^/(?:abs|html)/(?:[a-z-]+(?:\.[A-Z]{2})?/)?(?:\d{4}\.\d{4,5}|\d{7})(?:v\d+)?$", re.IGNORECASE)
_ARXIV_PDF_RE = re.compile(r"^/pdf/(?:[a-z-]+(?:\.[A-Z]{2})?/)?(?:\d{4}\.\d{4,5}|\d{7})(?:v\d+)?(?:\.pdf)?$", re.IGNORECASE)
_IACR_RE = re.compile(r"^/\d{4}/\d+(?:\.pdf)?$", re.IGNORECASE)
_LEGISCAN_HOSTS = frozenset({"legiscan.com", "www.legiscan.com"})
_EARNINGS_TITLE_RE = re.compile(
    r"\b(?:q[1-4]|first|second|third|fourth)\s+(?:quarter\s+)?(?:\d{4}\s+)?"
    r"(?:earnings|financial results)|earnings\s+(?:results|release|report)|"
    r"quarterly\s+results|full[- ]year\s+results\b",
    re.IGNORECASE,
)
_CONTRACT_TITLE_RE = re.compile(
    r"\b(?:master\s+(?:service|purchase)\s+agreement|"
    r"(?:asset|purchase|employment|license|lease|credit|share)\s+agreement|"
    r"definitive\s+agreement|contract\s+(?:award|agreement)|indenture)\b",
    re.IGNORECASE,
)
_CONTRACT_OPENING_RE = re.compile(
    r"^this (?:agreement|contract) is (?:made|entered into)\b",
    re.IGNORECASE,
)
_FINANCIAL_REPORT_TITLE_PREFIXES = ("annual report", "financial report")

POST_DOMAINS = {"reddit", "redd", "linkedin", "x", "twitter", "facebook", "ycombinator"}

def _idna_host(host: str | None) -> str | None:
    if not host:
        return None
    text = host.strip().rstrip(".").casefold()
    if not text:
        return None
    try:
        return text.encode("idna").decode("ascii")
    except (UnicodeError, ValueError):
        return text


def normalize_label(value: str | None) -> str:
    if not value:
        return ""
    text = unicodedata.normalize("NFKC", str(value))
    return " ".join(text.casefold().split())


def normalize_feed_key(url: str) -> str:
    if not url or not isinstance(url, str) or not url.strip():
        raise ValueError(f"malformed feed URL: {url!r}")
    parsed = urlparse(url.strip())
    scheme = (parsed.scheme or "").lower()
    if scheme not in _HTTP_SCHEMES:
        raise ValueError(f"non-HTTP(S) feed URL: {url}")
    if parsed.username or parsed.password:
        raise ValueError(f"credentials are not allowed in feed URL: {url}")
    host = _idna_host(parsed.hostname)
    if not host:
        raise ValueError(f"malformed feed URL: {url}")
    netloc = f"{host}:{parsed.port}" if parsed.port else host
    return urlunparse((scheme, netloc, parsed.path, parsed.params, parsed.query, ""))


def try_normalize_feed_key(url: str | None) -> str | None:
    try:
        return normalize_feed_key(url) if url else None
    except (TypeError, ValueError):
        return None


def feed_identity(url: str) -> str:
    parsed = urlparse((url or "").strip())
    scheme = (parsed.scheme or "").lower()
    host = _idna_host(parsed.hostname) or (parsed.hostname or "").casefold()
    netloc = f"{host}:{parsed.port}" if parsed.port else host
    return urlunparse((scheme, netloc, parsed.path, parsed.params, parsed.query, ""))


def normalize_policy_host(host: str) -> str:
    if not host or not isinstance(host, str):
        raise ValueError(f"host must be an exact DNS hostname: {host!r}")
    text = host.strip()
    if any(token in text for token in ("://", "/", "?", "#", "*", "\\", "@")):
        raise ValueError(f"host must be an exact DNS hostname: {host}")
    normalized = _idna_host(text)
    if not normalized:
        raise ValueError(f"host must be an exact DNS hostname: {host}")
    return normalized


def validate_news_path(path: str) -> str:
    if not isinstance(path, str) or not path.startswith("/") or path == "/":
        raise ValueError(f"news_paths must start with '/' and cannot be '/': {path!r}")
    if "?" in path or "#" in path:
        raise ValueError(f"news_paths cannot contain query or fragment: {path}")
    return path


def _path_matches_prefix(path: str, prefix: str, *, ignore_case: bool = False) -> bool:
    candidate = path.casefold() if ignore_case else path
    needle = prefix.casefold() if ignore_case else prefix
    trimmed = needle.rstrip("/")
    if not trimmed:
        return True
    return candidate == trimmed or candidate.startswith(trimmed + "/")


def _path_segments(path: str) -> tuple[str, ...]:
    return tuple(segment for segment in (path or "").split("/") if segment)


# Identify recurring answer/advice formats, preserving reporting about these topics.
_GAME_TOPIC = (
    r"(?:wordles?|quordle|nerdle|worldle|heardle|squardle|sudoku|cryptoquote"
    r"|crosswords?|mini\s+crossword|connections|strands|hurdle|jumble|spelling\s+bee"
    r"|word\s+games?|puzzles?)"
)
# Ambiguous names need an answer cue, or an explicit game identity for date-only titles.
_DATED_GAME_TOPIC = (
    r"(?:wordles?|quordle|nerdle|worldle|heardle|squardle|sudoku|cryptoquote"
    r"|crosswords?|mini\s+crossword|word\s+games?|puzzles?"
    r"|(?:nyt|new\s+york\s+times)\s+(?:connections|strands|spelling\s+bee)"
    r"|(?:connections|strands|hurdle|jumble|spelling\s+bee)\s+(?:puzzle|game))"
)
_EDITION = (
    r"(?:today(?:'s)?|yesterday(?:'s)?|daily|weekly|tonight|this\s+week|the\s+day"
    r"|monday|tuesday|wednesday|thursday|friday|saturday|sunday"
    r"|(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?"
    r"|jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?\s+\d{1,2}(?:st|nd|rd|th)?"
    r"|\d{1,2}[/.-]\d{1,2}(?:[/.-]\d{2,4})?"
    r"|\d{4}-\d{2}-\d{2}|(?:game\s*|puzzle\s*|draw\s*)?#\d{2,6})"
)
_FORMAT_GAP = r"[\s:,;–—-]*(?:(?:for|on|of)\s+)?"
_ASTRO_TOPIC = r"(?:horoscopes?|tarot(?:\s+(?:cards?|readings?|spreads?))?|zodiac|astrology)"
_ZODIAC_SIGN = r"(?:aries|taurus|gemini|cancer|leo|virgo|libra|scorpio|sagittarius|capricorn|aquarius|pisces)"
_LOTTERY_TOPIC = r"(?:lottery|lotto|powerball|mega\s+millions|euromillions)"
_GAME_HELP = r"(?:hints?|answers?|solutions?|clues?)"
_LOTTERY_RESULTS = r"(?:draw\s+)?(?:results?|winning\s+numbers)"


def _filler_pair(topic: str, cue: str) -> re.Pattern:
    """Require adjacent topic/format phrases, in either order."""
    return re.compile(
        rf"(?<!\w){topic}(?!\w){_FORMAT_GAP}(?<!\w){cue}(?!\w)"
        rf"|(?<!\w){cue}(?!\w){_FORMAT_GAP}(?:the\s+)?(?<!\w){topic}(?!\w)",
        re.IGNORECASE,
    )


_GAME_FORMATS = (
    _filler_pair(_GAME_TOPIC, _GAME_HELP),
    _filler_pair(_DATED_GAME_TOPIC, _EDITION),
    _filler_pair(_GAME_TOPIC, rf"{_EDITION}{_FORMAT_GAP}{_GAME_HELP}"),
)
_ASTRO_FORMATS = (
    _filler_pair(rf"{_ASTRO_TOPIC}(?:\s+for\s+{_ZODIAC_SIGN})?", _EDITION),
    _filler_pair(rf"{_ASTRO_TOPIC}\s+(?:readings?|predictions?|forecasts?)", _EDITION),
    _filler_pair(rf"{_ZODIAC_SIGN}\s+(?:predictions?|forecasts?)", _EDITION),
)
_LOTTERY_FORMATS = (
    _filler_pair(_LOTTERY_TOPIC, rf"{_LOTTERY_RESULTS}{_FORMAT_GAP}{_EDITION}"),
    _filler_pair(rf"{_LOTTERY_TOPIC}\s+{_LOTTERY_RESULTS}", _EDITION),
    _filler_pair(_LOTTERY_TOPIC, r"winning\s+numbers"),
)
_FILLER_PATH = re.compile(
    r"/(?:"
    r"(?P<game>crosswords?|wordle|sudoku|connections|strands|puzzles?)"
    r"|(?P<astro>horoscopes?|tarot|zodiac|astrology)"
    r"|(?P<lottery>lottery|lotto|powerball|mega-millions)"
    r")(?:/|$)",
    re.IGNORECASE,
)
# Recognize reporting constructions, not isolated words such as "investigation".
_REPORTING_TITLE = re.compile(
    r"\b(?:police|prosecutors?|regulators?|authorities|researchers?|scientists?)\s+"
    r"(?:investigat(?:e[sd]?|ing)|warn(?:s|ed)?|find(?:s)?|found|report(?:s|ed)?)\b"
    r"|\b(?:spark(?:s|ed)?|trigger(?:s|ed)?|prompt(?:s|ed)?)\s+(?:an?\s+)?investigation\b"
    r"|\b(?:patients?|doctors?)\s+(?:are\s+)?warned\s+against\b"
    r"|\b(?:acquires?|acquired|buys?|bought)\s+(?:the\s+)?" + _GAME_TOPIC + r"\b",
    re.IGNORECASE,
)

_SECTION_FORMATS = {
    "game": _filler_pair(r"(?:hints?|answers?|solutions?|clues?|puzzles?)", _EDITION),
    "astro": _filler_pair(rf"(?:{_ZODIAC_SIGN}|readings?|predictions?|forecasts?)", _EDITION),
    "lottery": _filler_pair(_LOTTERY_RESULTS, _EDITION),
}


def _recurring_format_decision(bean: dict) -> KindDecision | None:
    # CK-010/CK-017-GAME/CK-017-HOROSCOPE: retained format rules.
    title = " ".join((bean.get(TITLE) or "").replace("’", "'").split())
    if not title or _REPORTING_TITLE.search(title):
        return None
    for kind, rule_id, patterns in (
        (GAME, "recurring_game", _GAME_FORMATS),
        (HOROSCOPE, "recurring_horoscope", _ASTRO_FORMATS),
        (GAME, "recurring_lottery", _LOTTERY_FORMATS),
    ):
        if any(pattern.search(title) for pattern in patterns):
            return KindDecision(kind, rule_id, ("title",))

    # Sections support generic edition titles; query strings/fragments never count.
    try:
        path = unquote(urlsplit(bean.get(URL) or "").path)
    except ValueError:
        return None
    section = _FILLER_PATH.search(path)
    if not section:
        return None
    if _SECTION_FORMATS[section.lastgroup].search(title):
        kind = HOROSCOPE if section.lastgroup == "astro" else GAME
        rule_id = {
            "game": "recurring_game", "astro": "recurring_horoscope", "lottery": "recurring_lottery",
        }[section.lastgroup]
        return KindDecision(kind, rule_id, ("title", "url"))
    return None


def _conflict_decision(fields: tuple[str, ...]) -> KindDecision:
    return KindDecision(SITE, "conflicting_evidence", fields)


def _article_url(bean: dict):
    raw = bean.get(URL)
    if not raw or not isinstance(raw, str):
        return None
    try:
        parsed = urlparse(raw)
    except Exception:
        return None
    if (parsed.scheme or "").lower() not in _HTTP_SCHEMES:
        return None
    if not parsed.hostname:
        return None
    return parsed


def _article_host(bean: dict) -> str | None:
    parsed = _article_url(bean)
    return _idna_host(parsed.hostname) if parsed else None


def _article_path(bean: dict) -> str:
    parsed = _article_url(bean)
    if not parsed:
        return ""
    return parsed.path or ""


def _feed_host(feed_url: str | None) -> str | None:
    if not feed_url:
        return None
    try:
        parsed = urlparse(feed_url)
    except Exception:
        return None
    return _idna_host(parsed.hostname)


def _title_text(bean: dict) -> str:
    value = bean.get(TITLE)
    return value if isinstance(value, str) else ""


def _normalized_title(bean: dict) -> str:
    return normalize_label(_title_text(bean))


def _opening_line(bean: dict) -> str:
    content = bean.get(CONTENT)
    if not isinstance(content, str) or not content.strip():
        return ""
    for line in content.splitlines():
        text = line.strip()
        if not text or text.startswith(">"):
            continue
        return text[:_OPENING_MAX_CHARS]
    return ""


def _normalized_opening(bean: dict) -> str:
    return normalize_label(_opening_line(bean))


def _label_set(*groups) -> frozenset[str]:
    labels = []
    for group in groups:
        if not group:
            continue
        if isinstance(group, str):
            group = (group,)
        for item in group:
            if item is None:
                continue
            normalized = normalize_label(str(item))
            if normalized:
                labels.append(normalized)
    return frozenset(labels)


def _schema_names(types: tuple[str, ...]) -> frozenset[str]:
    names = []
    for raw in types or ():
        text = str(raw).strip()
        if "/" in text:
            text = text.rsplit("/", 1)[-1]
        normalized = normalize_label(text).replace(" ", "")
        if normalized:
            names.append(normalized)
    return frozenset(names)


def _legacy_fallback_kind(default_kind: str | None) -> str | None:
    if not default_kind or default_kind == NEWS:
        return None
    if default_kind in NON_NEWS_KINDS:
        return default_kind
    return None


def _policy_host_eligible(bean: dict, ctx: KindContext) -> bool:
    host = _article_host({URL: ctx.final_url}) if ctx.final_url and _article_url({URL: ctx.final_url}) else _article_host(bean)
    if not host:
        return False
    if ctx.policy.hosts:
        return host in ctx.policy.hosts
    trusted_hosts = {
        candidate
        for candidate in (_feed_host(ctx.feed_url), _feed_host(ctx.publisher_url))
        if candidate
    }
    return host in trusted_hosts


def _compatible_destination(bean: dict, official_hosts: frozenset[str]) -> bool:
    host = _article_host(bean)
    return bool(host) and host in official_hosts


def _normalize_context(context, feed_url) -> KindContext:
    ctx = KindContext() if context is None else context
    if not isinstance(ctx, KindContext):
        raise TypeError("context must be KindContext")
    if feed_url and ctx.feed_url:
        left = try_normalize_feed_key(feed_url) or feed_url
        right = try_normalize_feed_key(ctx.feed_url) or ctx.feed_url
        if left != right:
            raise ValueError(f"conflicting feed_url arguments: {feed_url!r} vs {ctx.feed_url!r}")
    if feed_url and not ctx.feed_url:
        ctx = replace(ctx, feed_url=feed_url)
    return ctx


def _native_item_decision(bean: dict, ctx: KindContext) -> KindDecision | None:
    # CK-017-POST/CK-017-JOB/CK-017-SITE: native item identity.
    native_type = normalize_label(ctx.native_type)
    title = _normalized_title(bean)
    if ctx.origin == "hackernews" and native_type == JOB:
        return KindDecision(JOB, "native_hn_job", ("native_type",))
    if ctx.origin in {"reddit", "hackernews"} and ctx.is_self_post:
        return KindDecision(POST, "native_self_post", ("is_self_post",))
    if ctx.origin == "hackernews" and not ctx.is_self_post and title.startswith("show hn:"):
        return KindDecision(SITE, "native_hn_show", ("title",))
    return None


def _document_url_kinds(bean: dict) -> list[tuple[str, str]]:
    # CK-017: exact official host/path and paper document identity.
    parsed = _article_url(bean)
    if not parsed:
        return []
    host = _idna_host(parsed.hostname)
    path = parsed.path or ""
    matches = []
    for kind, hosts, prefixes, ignore_case in _DOCUMENT_PREFIX_RULES:
        if host not in hosts:
            continue
        if any(_path_matches_prefix(path, prefix, ignore_case=ignore_case) for prefix in prefixes):
            matches.append((kind, f"document_url:{kind}"))
    if host in _ARXIV_HOSTS and (_ARXIV_ABS_RE.match(path) or _ARXIV_PDF_RE.match(path)):
        matches.append((RESEARCH_PAPER, f"document_url:{RESEARCH_PAPER}"))
    if host in _IACR_HOSTS and _IACR_RE.match(path):
        matches.append((RESEARCH_PAPER, f"document_url:{RESEARCH_PAPER}"))
    if host in _GOVINFO_HOSTS:
        lowered = path.casefold()
        pkg = "/content/pkg/"
        if lowered.startswith(pkg):
            remainder = lowered[len(pkg):]
            for kind, prefixes in _GOVINFO_PKG_PREFIXES:
                if remainder.startswith(prefixes):
                    matches.append((kind, f"document_url:{kind}"))
                    break
    if host in _LEGISCAN_HOSTS:
        segments = {segment.casefold() for segment in _path_segments(path)}
        if "bill" in segments:
            matches.append((LEGISLATIVE_BILL, f"document_url:{LEGISLATIVE_BILL}"))
    return matches


def _document_feed_decision(bean: dict, ctx: KindContext) -> KindDecision | None:
    # CK-017: official collection feeds require compatible destinations.
    feed_url = ctx.feed_url
    normalized = try_normalize_feed_key(feed_url)
    feed_host = _feed_host(feed_url)
    if not feed_host or not normalized:
        return None
    if feed_host in _SEC_HOSTS:
        kind = SEC_DOCUMENT_FEEDS.get(normalized)
        if kind and _compatible_destination(bean, _SEC_HOSTS):
            return KindDecision(kind, f"document_feed:{kind}", ("feed_url", "url"))
        return None
    if feed_host in _GOVINFO_HOSTS and _compatible_destination(bean, _GOVINFO_HOSTS):
        path = urlparse(normalized).path or ""
        for pattern, kind in GOVINFO_FEED_KIND:
            if pattern.search(path) or pattern.search(normalized):
                return KindDecision(kind, f"document_feed:{kind}", ("feed_url", "url"))
    return None


def _has_detail_identity(bean: dict, ctx: KindContext) -> bool:
    if ctx.page_role in {"home", "listing", "profile", "utility"}:
        return False
    if ctx.page_role == "detail":
        return True
    return ctx.origin == "rss" and bool(bean.get(TITLE)) and _article_path({URL: ctx.final_url} if ctx.final_url and _article_url({URL: ctx.final_url}) else bean) not in {"", "/"}


def _explicit_document_decision(bean: dict, ctx: KindContext) -> KindDecision | None:
    # CK-017-EARNINGS_REPORT/FINANCIAL_REPORT/PRESS_RELEASE/CONTRACT.
    title = _title_text(bean)
    normalized_title = _normalized_title(bean)
    opening = _normalized_opening(bean)
    tags = _label_set(ctx.rss_tags, ctx.article_sections, bean.get(TAGS))
    eligible = _policy_host_eligible(bean, ctx) and _has_detail_identity(bean, ctx)
    press_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint == PRESS_RELEASE
    )
    earnings_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint in {PRESS_RELEASE, EARNINGS_REPORT}
    )
    financial_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint == FINANCIAL_REPORT
    )
    if earnings_policy and title and _EARNINGS_TITLE_RE.search(title):
        return KindDecision(EARNINGS_REPORT, "item_earnings", ("title", "policy"))
    financial_from_press = press_policy and any(
        normalized_title.startswith(prefix) for prefix in _FINANCIAL_REPORT_TITLE_PREFIXES
    )
    if financial_policy or financial_from_press:
        return KindDecision(FINANCIAL_REPORT, "item_financial_report", ("title", "policy"))
    title_release = any(normalized_title.startswith(label) for label in _RELEASE_LABELS)
    opening_release = any(opening.startswith(label) for label in _RELEASE_LABELS)
    if (title_release or opening_release) and (press_policy or bool(tags & _RELEASE_TAGS)):
        fields = []
        if title_release:
            fields.append("title")
        if opening_release:
            fields.append("content")
        if press_policy:
            fields.append("policy")
        if tags & _RELEASE_TAGS:
            fields.append("tags")
        return KindDecision(PRESS_RELEASE, "item_release", tuple(fields))
    if opening and _CONTRACT_OPENING_RE.search(opening) and title and _CONTRACT_TITLE_RE.search(title):
        return KindDecision(CONTRACT, "item_contract", ("title", "content"))
    return None


def _primary_document_decision(bean: dict, ctx: KindContext) -> KindDecision | None:
    # CK-003/CK-017-BASE: primary document identity and precedence.
    if ctx.origin == "sec_edgar":
        return KindDecision(SEC_FILING, "native_sec_filing", ("origin",))
    url_matches = _document_url_kinds(bean)
    if url_matches:
        kinds = {kind for kind, _rule in url_matches}
        if len(kinds) > 1:
            return _conflict_decision(("url",))
        kind, rule_id = url_matches[0]
        return KindDecision(kind, rule_id, ("url",))
    if feed_decision := _document_feed_decision(bean, ctx):
        return feed_decision
    return _explicit_document_decision(bean, ctx)


def _explicit_format_decision(bean: dict, ctx: KindContext) -> KindDecision | None:
    # CK-012/CK-017: bound main-item schema and corroborated page form.
    labels = _label_set(ctx.rss_tags, ctx.article_sections, bean.get(TAGS))
    schema = _schema_names(ctx.schema_types)
    segments = {segment.casefold() for segment in _path_segments(_article_path(bean))}
    if ctx.page_role in {"listing", "home", "profile", "utility"}:
        return None
    prose = bool(bean.get(CONTENT) or bean.get(SUMMARY))
    schema_groups = (
        {"scholarlyarticle", "medicalscholarlyarticle"}, {"techarticle", "apireference"},
        {"jobposting"}, {"podcastepisode"},
    )
    if sum(bool(schema & group) for group in schema_groups) > 1:
        return _conflict_decision(("schema_types",))
    # A single broad tag is supporting evidence, never document identity.
    for kind, types, rule in (
        (RESEARCH_PAPER, {"scholarlyarticle", "medicalscholarlyarticle"}, "schema_research"),
        (TECHNICAL_DOCUMENTATION, {"techarticle", "apireference"}, "schema_technical"),
        (JOB, {"jobposting"}, "schema_job"),
        (PODCAST, {"podcastepisode"}, "format_podcast"),
        (BLOG, {"blogposting", "opinionnewsarticle", "reviewnewsarticle", "analysisnewsarticle"}, "format_blog"),
    ):
        if schema & types and (prose or ctx.page_role == "detail"):
            return KindDecision(kind, rule, ("schema_types", (CONTENT if bean.get(CONTENT) else SUMMARY) if prose else "page_role"))
    citation = dict(ctx.citations)
    citation_title = normalize_label(citation.get("citation_title"))
    title_agrees = bool(citation_title) and (citation_title in _normalized_title(bean) or _normalized_title(bean) in citation_title) and bool(_normalized_title(bean))
    venue = any(citation.get(key) for key in ("citation_journal_title", "citation_conference_title", "citation_arxiv_id"))
    scholarly_body = bool(re.search(r"\babstract\b", str(bean.get(CONTENT) or ""), re.I) and re.search(r"\b(?:references|bibliography)\b", str(bean.get(CONTENT) or ""), re.I))
    if all(citation.get(k) for k in ("citation_title", "citation_author", "citation_publication_date")) and prose and title_agrees and (venue or scholarly_body):
        return KindDecision(RESEARCH_PAPER, "citation_research", ("citations", "title", "content"))
    editorial = labels & {"blog", "opinion", "editorial", "newsletter", "changelog", "release notes"}
    if prose and (editorial or segments & _BLOG_PATH_SEGMENTS):
        fields = tuple(name for name, group in (("rss_tags", ctx.rss_tags), ("article_sections", ctx.article_sections), (TAGS, bean.get(TAGS))) if editorial and _label_set(group) & editorial)
        return KindDecision(BLOG, "format_blog", (*fields, CONTENT if bean.get(CONTENT) else SUMMARY) if editorial else ("url", CONTENT if bean.get(CONTENT) else SUMMARY))
    if prose and labels & _PODCAST_LABELS and ("podcasts" in segments or ctx.origin == "rss"):
        fields = tuple(name for name, group in (("rss_tags", ctx.rss_tags), ("article_sections", ctx.article_sections), (TAGS, bean.get(TAGS))) if _label_set(group) & _PODCAST_LABELS)
        return KindDecision(PODCAST, "format_podcast", (*fields, CONTENT if bean.get(CONTENT) else SUMMARY))
    if _article_host(bean) in _GITHUB_HOSTS:
        segs = _path_segments(_article_path(bean))
        if len(segs) >= 3 and segs[2].casefold() == "releases":
            return KindDecision(BLOG, "repository_release", ("url",))
        if len(segs) == 2:
            return KindDecision(SITE, "repository_site", ("url",))
    return None


def _source_policy_decision(bean: dict, ctx: KindContext, default_kind: str | None) -> KindDecision:
    # CK-013/CK-017-BASE/NEWS: eligible reviewed policy and fallback.
    if ctx.final_url and _article_url({URL: ctx.final_url}):
        bean = {**bean, URL: ctx.final_url}  # CK-007/013: observed destination, not canonical trust.
    eligible = _policy_host_eligible(bean, ctx) and _has_detail_identity(bean, ctx)
    policy = ctx.policy
    if eligible and policy.mode == "non_news" and policy.kind_hint in NON_NEWS_KINDS:
        return KindDecision(policy.kind_hint, "policy_non_news", ("policy", "url"))
    if eligible and ctx.page_role not in {"home", "listing", "profile", "utility"} and _article_path(bean) not in {"", "/"} and policy.mode == "reporting":
        return KindDecision(NEWS, "policy_reporting", ("policy", "url"))
    if eligible and ctx.page_role not in {"home", "listing", "profile", "utility"} and policy.mode == "mixed":
        path = _article_path(bean)
        if any(_path_matches_prefix(path, prefix, ignore_case=False) for prefix in policy.news_paths):
            return KindDecision(NEWS, "mixed_reporting_path", ("url", "policy"))
        if _schema_names(ctx.schema_types) & _NEWSARTICLE_TYPES:
            return KindDecision(NEWS, "mixed_news_schema", ("schema_types", "policy"))
    if kind := _legacy_fallback_kind(default_kind):
        return KindDecision(kind, "legacy_non_news_fallback", ("default_kind",))
    return KindDecision(SITE, "fallback_unresolved", ())


def guess_content_type(bean, feed_url=None, default_kind=None, *, context=None, explain=False, config=None):
    # CK-003/CK-017-BASE: sole final kind determination entry point.
    if not bean:
        return None
    config = scoring.DEFAULT_CONFIG if config is None else config
    ctx = _normalize_context(context, feed_url)
    default_kind = default_kind if default_kind is not None else ctx.default_kind
    # CK-003/017-POST: native permalink identity precedes editorial/topic clues.
    from .scoring import social_identity, features, specialized, non_editorial_role, editorial
    def scored(row):
        return KindDecision(row['kind'], row['rule_id'], tuple(row['fields']),
                            reason=row.get('reason', 'specific_document'), details=row['details'])
    social = social_identity(bean, ctx)
    native = _native_item_decision(bean, ctx) or (scored(social) if social else None)
    primary = _primary_document_decision(bean, ctx)
    # CK-004/007/017: observed retrieval destinations can establish official identity;
    # a publisher's canonical assertion cannot transfer that trust.
    if ctx.final_url and _article_url({URL: ctx.final_url}):
        destination = _primary_document_decision({**bean, URL: ctx.final_url}, ctx)
        if destination:
            if primary and primary.kind != destination.kind:
                primary = _conflict_decision(("url", "final_url"))
            else:
                primary = replace(destination, evidence_fields=tuple(
                    "final_url" if field == "url" else field for field in destination.evidence_fields))
    rule_url = ctx.final_url if ctx.final_url and _article_url({URL: ctx.final_url}) else bean.get(URL)
    matches = [rule for rule in ctx.source_rules if rule.matches(rule_url or "", ctx.page_role)]
    mapped = None
    if matches:
        specificity = max(len(rule.path_prefix) for rule in matches)
        winners = [rule for rule in matches if len(rule.path_prefix) == specificity]
        if len({rule.kind for rule in winners}) > 1:
            mapped = _conflict_decision(("source_rules", "url"))
        else:
            mapped = KindDecision(winners[0].kind, "source_rule:" + winners[0].id, ("source_rules", "url"))
    procurement = procurement_evidence(bean, trusted_document=bool(primary and primary.kind == PROCUREMENT_NOTICE))
    requested = None
    if procurement.is_document and ctx.page_role not in {"home", "listing", "profile", "utility"}:
        requested = KindDecision(PROCUREMENT_NOTICE, "procurement_explicit_detail", procurement.evidence_fields,
            details={"subtype_tags": list(procurement.subtype_tags), "rfq_meaning": procurement.rfq_meaning,
                     "notice_id": procurement.notice_id, "response_deadline": procurement.response_deadline,
                     "request_label": procurement.request_label})
    # Verified primary/native identity cannot be overridden by a recurring-title clue.
    strong = native or (primary if primary and primary.kind != PROCUREMENT_NOTICE else requested or primary)
    formatted = _explicit_format_decision(bean, ctx)
    rss_default = None
    if ctx.origin == "rss" and ctx.policy.kind_hint in {PODCAST, JOB} and ctx.policy.mode == "non_news" and _has_detail_identity(bean, ctx):
        if not ctx.policy.hosts or _policy_host_eligible(bean, ctx):
            rss_default = KindDecision(ctx.policy.kind_hint, "rss_category_default", ("policy",))
    recurring = _recurring_format_decision(bean)  # CK-010: retain existing detectors.
    policy = _source_policy_decision(bean, ctx, default_kind)
    observed = features(bean, ctx)
    eligible_policy = _policy_host_eligible(bean, ctx) and _has_detail_identity(bean, ctx)
    form_result = specialized(bean, ctx, observed, eligible_policy=eligible_policy, config=config)
    form = scored(form_result) if form_result and form_result["kind"] else None
    role = non_editorial_role(bean, ctx, observed)
    score = scored(editorial(bean, ctx, observed, eligible_policy=eligible_policy, eligible_reporting=policy.kind == NEWS, config=config))
    # CK-003/017-BASE: specific identities and conflicts outrank numeric editorial scores.
    if native and primary and native.kind != primary.kind and native.kind != SITE:
        decision = _conflict_decision(("origin", "url", "original_url"))
    elif mapped and strong and mapped.kind != strong.kind and mapped.kind != SITE:
        decision = _conflict_decision(("source_rules", "origin", "url"))
    elif mapped and formatted and formatted.rule_id.startswith("schema_") and mapped.kind != formatted.kind:
        decision = _conflict_decision(("source_rules", "schema_types"))
    elif strong or mapped or requested:
        decision = strong or mapped or requested
    elif formatted and (formatted.kind not in {BLOG, NEWS, PRESS_RELEASE}):
        decision = formatted
    elif form:
        decision = form
    elif role:
        decision = KindDecision(SITE, "primary_role_" + role, ("title", "content", "url", "page_features"),
                                reason="generic", details={"page_role": role, "clause": "CK-018-ROLE"})
    elif recurring:
        decision = recurring
    elif rss_default:
        decision = rss_default
    elif score.kind != SITE:
        # CK-017: preserve existing rule identity when it agrees with scored output.
        decision = (formatted if formatted and formatted.kind == score.kind else
                    policy if policy.kind == score.kind and policy.rule_id != 'fallback_unresolved' else score)
        decision = replace(decision, reason=score.reason)
    elif formatted:
        # CK-017-BLOG: retain existing corroborated editorial-format routes.
        decision = formatted
    elif policy.rule_id in {"legacy_non_news_fallback", "policy_non_news"}:
        # CK-017-BASE: explicit non-news compatibility hints remain last resort.
        decision = policy
    else:
        decision = score
    candidates = [candidate for candidate in (native, primary, mapped, requested, recurring,
                  formatted, form, rss_default, policy, score) if candidate]
    # CK-009: retain scored observations even when an authoritative identity wins.
    decision = replace(decision, details={**score.details, **(form_result["details"] if form_result else {}), **decision.details})
    details = {**decision.details, "decision_clause": "CK-017-" + decision.kind.upper(), "candidates": [
        {"kind": candidate.kind, "rule_id": candidate.rule_id, "evidence_fields": list(candidate.evidence_fields)}
        for candidate in candidates]}
    decision = replace(decision, details=details)
    if decision.rule_id.startswith(("native_", "social_", "document_url:", "document_feed:")):
        decision = replace(decision, tier="verified_identity")
    if decision.rule_id in {"fallback_unresolved", "conflicting_evidence"}:
        decision = replace(decision, tier="unresolved", reason="conflicting" if decision.rule_id == "conflicting_evidence" else "unresolved")
    if decision.rule_id == "fallback_unresolved" and (ctx.page_role in {"home", "listing", "profile", "utility"} or _article_path(bean) == "/"):
        decision = replace(decision, tier="corroborated", reason="generic")
    return decision if explain else decision.kind


def apply_kind_decision(item: dict, *, context: KindContext, feed_url=None, default_kind=None) -> dict:
    # CK-009/CK-011/CK-014: apply decision, verified tags and audit evidence.
    # CK-004/009: merge observations retained by cleanup into caller provenance.
    preserved = item.get(KIND_CONTEXT_KEY)
    if isinstance(preserved, KindContext):
        context = replace(context,
            raw_title=context.raw_title or preserved.raw_title,
            raw_site_name=context.raw_site_name or preserved.raw_site_name,
            raw_site_description=context.raw_site_description or preserved.raw_site_description)
    if default_kind is not None:
        context = replace(context, default_kind=default_kind)
    incoming_tags = item.get(TAGS) or []
    if isinstance(incoming_tags, str): incoming_tags = [incoming_tags]
    if KIND_DECISION_KEY not in item:
        source_labels = tuple(tag for tag in incoming_tags if isinstance(tag, str) and tag.strip().casefold() in SUBTYPE_TAGS)
        if source_labels:
            context = replace(context, rss_tags=tuple(dict.fromkeys((*context.rss_tags, *source_labels))))
    decision = guess_content_type(
        item, feed_url=feed_url, default_kind=default_kind, context=context, explain=True
    )
    if decision is None:
        return item
    prior = item.get(KIND_DECISION_KEY)
    if context.audit_enabled or os.getenv("KIND_AUDIT_MODE") == "local":
        from .journal import make_event, EVENTS_KEY, LAST_EVENT_KEY
        event = make_event(item, context, decision, default_kind=default_kind,
                           feed_url=feed_url, previous=item.get(LAST_EVENT_KEY))
        event["previous_kind"] = prior.kind if isinstance(prior, KindDecision) else None
        item.setdefault(EVENTS_KEY, []).append(event)
        item[LAST_EVENT_KEY] = event["event_id"]
    owned = set(prior.details.get("subtype_tags", ())) if isinstance(prior, KindDecision) else set()
    tags = item.get(TAGS) or []
    if isinstance(tags, str): tags = [tags]
    tags = [tag for tag in tags if tag not in owned and not (isinstance(tag, str) and tag.strip().casefold() in SUBTYPE_TAGS)]
    added = decision.details.get("subtype_tags", ()) if decision.kind == PROCUREMENT_NOTICE else ()
    item[TAGS] = list(dict.fromkeys([*tags, *added])) or None
    item[KIND] = decision.kind
    item[KIND_CONTEXT_KEY] = context
    item[KIND_DECISION_KEY] = decision
    return item


