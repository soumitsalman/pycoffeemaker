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
    GOVERNMENT_REPORT,
    PROCUREMENT,
    LEGAL_CASE,
    FINANCIAL_REPORT,
    LEGISLATION_AND_REGULATION,
    GAME,
    HOROSCOPE,
    JOB,
    NEWS,
    ANNOUNCEMENT,
    PODCAST,
    POST,
    RESEARCH,
    SEC_FILING,
    SITE,
    DOCUMENTATION,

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
    "https://www.sec.gov/news/statements.rss": ANNOUNCEMENT,
    "https://www.sec.gov/news/speeches-statements.rss": ANNOUNCEMENT,
    "https://www.sec.gov/enforcement-litigation/administrative-proceedings/rss": LEGAL_CASE,
    "https://www.sec.gov/enforcement-litigation/litigation-releases/rss": LEGAL_CASE,
}

# factory/feeds.yaml has 199 GovInfo collection feeds. The feed slug is a
# stable, authoritative indicator of document family.
# CK-017: per-kind official GovInfo collection mappings.
GOVINFO_FEED_KIND = (
    (re.compile(r"/rss/bills(?:-enr)?\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/plaw\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/(?:statute|uscode)\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/cfr\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/fr\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/uscourts-[a-z0-9]+\.xml$", re.IGNORECASE), LEGAL_CASE),
    (re.compile(r"/rss/usreports\.xml$", re.IGNORECASE), LEGAL_CASE),
    (re.compile(r"/rss/chrg\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/(?:crec|crecb|hjournal|sjournal)\.xml$", re.IGNORECASE), LEGISLATION_AND_REGULATION),
    (re.compile(r"/rss/(?:budget|erp)\.xml$", re.IGNORECASE), GOVERNMENT_REPORT),
    (re.compile(r"/rss/(?:gaoreports|crpt|cprt)\.xml$", re.IGNORECASE), GOVERNMENT_REPORT),
)

_GOVINFO_PKG_PREFIXES = (
    (LEGISLATION_AND_REGULATION, ("bills-",)),
    (LEGISLATION_AND_REGULATION, ("plaw-", "statute-", "uscode-")),
    (LEGISLATION_AND_REGULATION, ("cfr-",)),
    (LEGISLATION_AND_REGULATION, ("fr-",)),
    (LEGAL_CASE, ("uscourts-", "usreports-")),
)

# Host-plus-path document rules. Prefixes use segment-boundary matching unless
# noted. Paths listed here are matched case-insensitively (SEC/GovInfo/court hosts).
# CK-017-SEC_FILING through CK-017-LEGAL_CASE: authoritative URL mappings.
_DOCUMENT_PREFIX_RULES = (
    (SEC_FILING, _SEC_HOSTS, ("/archives/edgar", "/ixviewer"), True),
    (PROCUREMENT, frozenset({"sam.gov", "www.sam.gov"}), ("/opp",), True),
    (PROCUREMENT, frozenset({"sam.gov", "www.sam.gov"}), ("/award",), True),
    (PROCUREMENT, frozenset({"usaspending.gov", "www.usaspending.gov"}), ("/award",), True),
    (LEGISLATION_AND_REGULATION, frozenset({"congress.gov", "www.congress.gov"}), ("/bill", "/legislation"), True),
    (LEGISLATION_AND_REGULATION, frozenset({"govtrack.us", "www.govtrack.us"}), ("/congress/bills",), True),
    (LEGISLATION_AND_REGULATION, frozenset({"congress.gov", "www.congress.gov"}), ("/public-law",), True),
    (LEGISLATION_AND_REGULATION, frozenset({"ecfr.gov", "www.ecfr.gov"}), ("/",), True),
    (LEGISLATION_AND_REGULATION, frozenset({"federalregister.gov", "www.federalregister.gov"}), ("/documents",), True),
    (LEGISLATION_AND_REGULATION, frozenset({"regulations.gov", "www.regulations.gov"}), ("/document", "/docket"), True),
    (LEGAL_CASE, frozenset({"supremecourt.gov", "www.supremecourt.gov"}), ("/opinions",), True),
    (LEGAL_CASE, frozenset({"www.courtlistener.com", "courtlistener.com"}), ("/opinion",), True),
    (LEGAL_CASE, frozenset({"law.justia.com", "www.law.justia.com"}), ("/cases",), True),
    (LEGAL_CASE, frozenset({"www.courtlistener.com", "courtlistener.com"}), ("/docket",), True),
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
    if not parsed.hostname or parsed.username or parsed.password:
        return None
    try:
        parsed.port
    except ValueError:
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
        matches.append((RESEARCH, f"document_url:{RESEARCH}"))
    if host in _IACR_HOSTS and _IACR_RE.match(path):
        matches.append((RESEARCH, f"document_url:{RESEARCH}"))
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
            matches.append((LEGISLATION_AND_REGULATION, f"document_url:{LEGISLATION_AND_REGULATION}"))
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
    # CK-017-FINANCIAL_REPORT/FINANCIAL_REPORT/ANNOUNCEMENT/PROCUREMENT.
    title = _title_text(bean)
    normalized_title = _normalized_title(bean)
    opening = _normalized_opening(bean)
    tags = _label_set(ctx.rss_tags, ctx.article_sections, bean.get(TAGS))
    eligible = _policy_host_eligible(bean, ctx) and _has_detail_identity(bean, ctx)
    press_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint == ANNOUNCEMENT
    )
    earnings_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint in {ANNOUNCEMENT, FINANCIAL_REPORT}
    )
    financial_policy = (
        eligible
        and ctx.policy.mode == "non_news"
        and ctx.policy.kind_hint == FINANCIAL_REPORT
    )
    if earnings_policy and title and _EARNINGS_TITLE_RE.search(title):
        return KindDecision(FINANCIAL_REPORT, "item_earnings", ("title", "policy"))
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
        return KindDecision(ANNOUNCEMENT, "item_release", tuple(fields))
    if opening and _CONTRACT_OPENING_RE.search(opening) and title and _CONTRACT_TITLE_RE.search(title):
        return KindDecision(PROCUREMENT, "item_contract", ("title", "content"))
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


def guess_content_type(bean, feed_url=None, default_kind=None, *, context=None, explain=False, config=None):
    """CK-020: collector-only deterministic acceptance; None is unresolved, not site."""
    if not bean:
        return None
    ctx=_normalize_context(context,feed_url)
    config=config or replace(scoring.DEFAULT_CONFIG,min_score=ctx.acceptance_min_score,min_margin=ctx.acceptance_min_margin)
    default_kind=default_kind if default_kind is not None else ctx.default_kind
    if default_kind not in CANONICAL_KINDS:
        default_kind=None
    rows,policy_ids,truncated=scoring.collector_scores(bean,ctx,ctx.source_rules,default_kind)
    force=[r for r in ctx.source_rules if r.behavior=='force' and r.evidence(bean,ctx)]
    def finish(kind,status,reason,rule_id,candidate=None,score=0,runner=0,fields=(),extra=None):
        details={'scoring_version':scoring.VERSION,'clause':'CK-020','input_truncated':truncated,
            'decision_clause':'CK-017-CANONICAL-'+kind.upper() if kind else 'CK-020-UNKNOWN',
            'candidates':list(rows.values()),'policy_ids':policy_ids,
            'thresholds':{'min_score':config.min_score,'min_margin':config.min_margin},**(extra or {})}
        decision=KindDecision(kind,rule_id,tuple(dict.fromkeys(fields)),reason=reason,details=details,
            tier='unresolved' if kind is None else 'configured' if status=='forced' else 'corroborated',
            status=status,candidate_kind=candidate,score=score,runner_up_score=runner,margin=score-runner)
        return decision if explain else decision.kind
    # CK-023: designated RSS groups override every other classification.
    group_kinds = {"rss_news": NEWS, "rss_blogs": BLOG, "rss_press_releases": ANNOUNCEMENT,
                   "rss_job": JOB, "rss_podcast": PODCAST}
    forced_kind = group_kinds.get(ctx.source_group) if ctx.origin == "rss" else None
    if forced_kind:
        rule_id = ctx.source_group + "_force"
        return finish(forced_kind, "forced", rule_id, rule_id,
            candidate=forced_kind, fields=("source_group", "rss_feed"),
            extra={"clause": "CK-023", "source_group": ctx.source_group, "rss_feed": ctx.feed_url})
    # CK-021: explicit publication identities precede reviewed source mappings.
    priority = scoring.priority_identity(bean, ctx)
    if priority:
        return finish(priority['kind'], 'accepted', 'priority_identity', priority['rule_id'],
            candidate=priority['kind'], fields=priority['fields'],
            extra={'clause': 'CK-021', 'acceptance_basis': 'deterministic_identity'})
    if force:
        rank=max(r.specificity for r in force); winners=[r for r in force if r.specificity==rank]
        ids=[r.id for r in winners]; fields=tuple(f for r in winners for f in r.evidence(bean,ctx))
        if len({r.kind for r in winners})!=1:
            return finish(None,'conflict','policy_conflict','policy_conflict',fields=fields,extra={'policy_ids':ids,'force_matches':[{'id':r.id,'kind':r.kind,'rank':r.specificity} for r in force]})
        return finish(winners[0].kind,'forced','source_force','source_force:'+winners[0].id,
            candidate=winners[0].kind,fields=fields,extra={'policy_ids':ids,'force_matches':[{'id':r.id,'kind':r.kind,'rank':r.specificity} for r in force]})
    reporting = scoring.reporting_name_identity(bean, ctx)
    if reporting:
        return finish(NEWS, 'accepted', 'priority_identity', reporting['rule_id'],
            candidate=NEWS, fields=reporting['fields'],
            extra={'clause': 'CK-021', 'acceptance_basis': 'deterministic_identity'})
    # Retained identities and recurring rules become scored evidence, never fallback assignments.
    social=scoring.social_identity(bean,ctx)
    identities=[_native_item_decision(bean,ctx),_primary_document_decision(bean,ctx)]
    if social: identities.append(KindDecision(social['kind'],social['rule_id'],tuple(social['fields'])))
    if ctx.final_url and ctx.final_url!=bean.get(URL):
        final_identity=_primary_document_decision({**bean,URL:ctx.final_url},ctx)
        if final_identity:
            identities.append(replace(final_identity,evidence_fields=tuple('final_url' if f=='url' else f for f in final_identity.evidence_fields)))
    recurring=_recurring_format_decision(bean)
    request=procurement_evidence(bean)
    identity_conflict=any(d and d.rule_id=='conflicting_evidence' for d in identities)
    evidence=[d for d in identities if d and d.kind and d.kind!=SITE]
    strong=[d for d in evidence if d.rule_id.startswith(('native_','social_','document_url:'))]
    for d in evidence:
        if d not in strong:
            row=rows.setdefault(d.kind,{'kind':d.kind,'signals':[],'score':0,'families':{}})
            # CK-020: a contract title + opening is item form, not publisher evidence.
            family,points=('form',4) if d.rule_id=='item_contract' else ('source',2)
            row['signals'].append({'signal_id':d.rule_id,'family':family,'raw_points':points,'fields':list(d.evidence_fields)})
    if len({d.kind for d in strong})>1 or identity_conflict:
        return finish(None,'conflict','conflicting_primary_identity','conflicting_evidence',
            fields=tuple(f for d in identities if d for f in d.evidence_fields),
            extra={'identity_conflicts':[{'kind':d.kind,'rule_id':d.rule_id,'fields':d.evidence_fields} for d in identities if d]})
    # Host/document grammar qualifies for full form only when item identity is specific.
    for d in strong:
        path=_article_path({URL:ctx.final_url}) if 'final_url' in d.evidence_fields else _article_path(bean)
        filing_specific=d.kind!=SEC_FILING or bool(re.search(r'/archives/edgar/data/\d+/[\d-]+/[^/]+\.(?:htm|html|txt|xml)$',path,re.I)) or ctx.origin=='sec_edgar'
        route_specific=d.rule_id.startswith(('native_','social_'))
        if d.rule_id.startswith('document_url:'):
            segments=[part for part in path.split('/') if part]
            route_specific=bool(ctx.page_role not in {'home','listing','profile','utility'} and (
                (d.kind==RESEARCH and (_ARXIV_ABS_RE.fullmatch(path.rstrip('/')) or _ARXIV_PDF_RE.fullmatch(path.rstrip('/')) or _IACR_RE.fullmatch(path))) or
                (d.kind==SEC_FILING and filing_specific) or
                (d.kind==PROCUREMENT and len(segments)>=2) or
                (d.kind==LEGAL_CASE and len(segments)>=2 and (re.search(r'\d',path) or path.lower().endswith(('.pdf','.htm','.html','.txt')))) or
                (d.kind==LEGISLATION_AND_REGULATION and len(segments)>=3) or
                (d.kind==GOVERNMENT_REPORT and len(segments)>=3)))
        if not (filing_specific and route_specific): continue
        row=rows.setdefault(d.kind,{'kind':d.kind,'signals':[],'score':0,'families':{}})
        for family in ('route','form'):
            row['signals'].append({'signal_id':d.rule_id,'family':family,'raw_points':4,'contribution':4,'fields':list(d.evidence_fields),'excluded_reason':None})
            row['families'][family]=4
        row['score']=sum(row['families'].values())
    if recurring and not evidence:
        # CK-010 conjunctive section/edition/help predicates, not topic keywords.
        row=rows.setdefault(recurring.kind,{'kind':recurring.kind,'signals':[],'score':0,'families':{}})
        for family in ('route','form'):
            row['families'][family]=4
            row['signals'].append({'signal_id':recurring.rule_id,'family':family,'raw_points':4,'contribution':4,'fields':list(recurring.evidence_fields),'excluded_reason':None})
        row['score']=sum(row['families'].values())
    if request.is_document and ctx.page_role not in {'home','listing','profile','utility'}:
        row=rows.setdefault(PROCUREMENT,{'kind':PROCUREMENT,'signals':[],'score':0,'families':{}})
        row['families']['form']=4
        row['signals'].append({'signal_id':'procurement_document','family':'form','raw_points':4,'contribution':4,'fields':list(request.evidence_fields),'excluded_reason':None})
        row['score']=sum(row['families'].values())
    for row in rows.values():
        row.update(scoring.candidate_trace(row))
    ranked=sorted(rows.values(),key=lambda r:(-r['score'],r['kind']))
    if not ranked:
        return finish(None,'unknown','insufficient_evidence','unresolved')
    # Positive site role defeats broad source/editorial hints, not explicit forces.
    site=rows.get(SITE)
    if site and site['families'].get('form')==4:
        ranked=[site]+[r for r in ranked if r['kind']!=SITE]
    # Specific document identities outrank broad editorial signals, with conflicts exposed above.
    elif strong:
        selected=rows.get(strong[0].kind)
        if selected and selected['families'].get('form')==4:
            ranked=[selected]  # CK-020: verified primary identity suppresses contextual alternatives.
    # CK-020: a corroborated issuer-results document is more specific than its release wrapper.
    financial=rows.get(FINANCIAL_REPORT)
    if not strong and not (site and site['families'].get('form')==4) and financial and financial['families'].get('form')==4 and any(d.kind==FINANCIAL_REPORT for d in evidence):
        ranked=[financial]+[r for r in ranked if r['kind'] not in {FINANCIAL_REPORT,ANNOUNCEMENT,BLOG,NEWS}]
    # CK-022: publication identity resolves competing editorial hints, after native/site identities.
    publication = next((r for r in rows.values() if r['families'].get('publication') == 8), None)
    if publication and not strong and not (site and site['families'].get('form') == 4):
        ranked = [publication] + [r for r in ranked if r['kind'] not in {publication['kind'], BLOG, NEWS, ANNOUNCEMENT}]
    top=ranked[0]; runner=max((r['score'] for r in ranked[1:]),default=0)
    score=top['score']; margin=score-runner
    families=top['families']; fields=tuple(f for sig in top['signals'] for f in sig['fields'])
    eligible=score>=config.min_score and margin>0 and margin>=config.min_margin and (families.get('publication')==8 or (families.get('form')==4 and sum(v>0 for v in families.values())>=2))
    extra={}
    if eligible and top['kind']==PROCUREMENT:
        extra={'rfq_meaning':request.rfq_meaning,'notice_id':request.notice_id,'response_deadline':request.response_deadline}
    return finish(top['kind'] if eligible else None,'accepted' if eligible else 'unknown',
        'positive_general_page' if eligible and top['kind']==SITE else 'scored' if eligible else 'below_acceptance_threshold',
        'collector_scoring',candidate=top['kind'],score=score,runner=runner,fields=fields,extra=extra)


def apply_kind_decision(item: dict, *, context: KindContext, feed_url=None, default_kind=None) -> dict:
    # CK-009/CK-011/CK-014: apply decision, verified tags and audit evidence.
    # CK-004/009: merge observations retained by cleanup into caller provenance.
    preserved = item.get(KIND_CONTEXT_KEY)
    if isinstance(preserved, KindContext):
        context = replace(context,
            source_group=context.source_group or preserved.source_group,
            raw_title=context.raw_title or preserved.raw_title,
            raw_site_name=context.raw_site_name or preserved.raw_site_name,
            raw_description=context.raw_description or preserved.raw_description)
    if default_kind is not None:
        context = replace(context, default_kind=default_kind)
    incoming_tags = item.get(TAGS) or []
    if isinstance(incoming_tags, str): incoming_tags = [incoming_tags]
    if KIND_DECISION_KEY not in item:
        source_labels = tuple(tag for tag in incoming_tags if isinstance(tag, str) and tag.strip())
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
    tags = [tag for tag in tags if tag not in owned]
    added = ()  # CK-020: subtype assignment deferred.
    item[TAGS] = list(dict.fromkeys([*tags, *added])) or None
    item[KIND] = decision.kind
    item[KIND_CONTEXT_KEY] = context
    item[KIND_DECISION_KEY] = decision
    return item


