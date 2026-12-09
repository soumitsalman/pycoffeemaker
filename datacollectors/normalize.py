import re
from base64 import b64decode, b64encode

import lxml.html
import tldextract
from datauri import parse as parse_data_uri
from aiohttp import ClientResponse
from dataclasses import dataclass, field, replace
from dateutil.parser import parse as date_parser
from html_to_markdown import ConversionOptions, convert
from urllib.parse import unquote, urlsplit, parse_qsl, urlencode, urljoin, urlparse, urlunparse
from utils.dates import ensure_utc, now, usable_created
from utils.fields import (
    ARTICLE_LANGUAGE,
    AUTHOR,
    AUTHOR_EMAIL,
    BASE_URL,
    CHATTER_URL,
    COLLECTED,
    CONTENT,
    CONTENT_LENGTH,
    SUMMARY_LENGTH,
    TITLE_LENGTH,
    CREATED,
    DESCRIPTION,
    FAVICON,
    FORUM,
    IMAGE_URL,
    KIND,
    LANGUAGE,
    PLATFORM,
    RSS_FEED,
    SITE_LANGUAGE,
    SITE_NAME,
    DOMAIN_NAME,
    SUMMARY,
    TAGS,
    TITLE,
    URL,
)

from .settings import MAX_HTML_SIZE, MAX_PDF_SIZE
from .content_kind import models as _kind_models

EXCLUDED_URL_PATTERNS = [
    r"\.(png|jpeg|jpg|gif|webp|mp4|avi|mkv|mp3|wav)$",
    r"(v\.redd\.it|i\.redd\.it|www\.reddit\.com\/gallery|youtube\.com|youtu\.be)",
    r"\/video(s)?\/",
    r"\/image(s)?\/",
    r"://[^/?#]+\.ru(?:[:/?#]|$)",
    r"://[^/?#]+\.su(?:[:/?#]|$)",
    r"(?:^|//|\.)(?:tass\.com|rt\.com|newsru\.com|russia-insider\.com|pravdareport\.com|sputniknews\.com|sputnikglobe\.com)(?:[:/]|$)",
]

HTML_CONTENT_TYPES = (
    "text/html",
    "application/xhtml+xml",
    "text/xml",
    "application/xml",
    "application/rss+xml",
    "application/atom+xml",
    "text/plain",
)
SCRAPABLE_CONTENT_TYPES = HTML_CONTENT_TYPES + ("application/pdf",)

EXCLUDED_AUTHORS = [
    "[no-author]", "noreply", "hidden", "admin", "isbpostadmin", "unknown", "anonymous",
]

@dataclass(frozen=True)
class ContentGate:
    excluded: bool
    is_pdf: bool
    max_size: int
    url: str
    charset: str


def is_pdf_content(content_type: str | None) -> bool:
    return bool(content_type and content_type.split(";")[0].strip().lower() == "application/pdf")


def is_pdf_url(url: str) -> bool:
    try:
        return urlparse(url).path.lower().endswith(".pdf")
    except Exception:
        return False


def is_pdf(url: str | None = None, content_type: str | None = None) -> bool:
    return is_pdf_content(content_type) or bool(url and is_pdf_url(url))


def is_excluded_content(response: ClientResponse, *, html_only: bool = False) -> ContentGate:
    url = str(response.url)
    content_type = response.content_type
    content_length = response.content_length
    charset = response.charset or "utf-8"
    is_pdf_doc = is_pdf(url, content_type)
    max_size = MAX_PDF_SIZE if is_pdf_doc else MAX_HTML_SIZE
    allowed = HTML_CONTENT_TYPES if html_only else SCRAPABLE_CONTENT_TYPES

    excluded = excluded_url(url)
    if not excluded and content_type:
        mime = content_type.split(";")[0].strip().lower()
        if mime and mime not in allowed:
            excluded = True
    if not excluded and (content_length or 0) > max_size:
        excluded = True

    return ContentGate(
        excluded=excluded,
        is_pdf=is_pdf_doc,
        max_size=max_size,
        url=url,
        charset=charset,
    )


def excluded_url(url: str) -> bool:
    return (not url) or any(re.search(pattern, url) for pattern in EXCLUDED_URL_PATTERNS)


def extract_base_url(url: str) -> str:
    try:
        return urlparse(url).netloc
    except Exception:
        return None


def extract_domain(url: str) -> str:
    try:
        return tldextract.extract(url).domain
    except Exception:
        return None


def parse_date(date: str):
    try:
        parsed = ensure_utc(date_parser(date))
        return parsed if usable_created(parsed) else None
    except Exception:
        return None


def parse_int(val: str) -> int:
    try:
        return int(val)
    except Exception:
        return 0


_INVALID_XML_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def sanitize_html_for_xml(html: str) -> str:
    if not html:
        return html
    return _INVALID_XML_CHAR_RE.sub("", html)


def strip_html_tags(html):
    if not html:
        return None
    try:
        text = lxml.html.fromstring(html).text_content()
    except Exception:
        text = re.sub(r"<[^>]+>", " ", html)
    return " ".join(text.split())


_HTML_TO_MD_OPTIONS = ConversionOptions(extract_metadata=False)
_HTML_TO_MD_PASSES = 4
_CDATA_RE = re.compile(r"<!\[CDATA\[(.*?)\]\]>", re.DOTALL | re.IGNORECASE)
_FENCED_CODE_RE = re.compile(r"```.*?```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`]+`")
_HTML_TAG_RE = re.compile(
    r"</?\s*(?:p|div|span|br|hr|ul|ol|li|h[1-6]|table|thead|tbody|tfoot|tr|td|th|"
    r"a|img|em|strong|b|i|u|s|font|center|blockquote|pre|code|section|article|"
    r"header|footer|nav|main|figure|figcaption|iframe|script|style|html|body|"
    r"head|meta|link|form|input|button|label|textarea|select|option|svg|video|"
    r"audio|source|picture|object|embed|aside|noscript|dl|dt|dd|small|sup|sub|"
    r"mark|del|ins|cite|q|abbr|time|address|details|summary|fieldset|legend|"
    r"optgroup|canvas|map|area|col|colgroup|caption|nobr|tt|kbd|samp|var)\b"
    r"(?:\s[^>]*)?/?>",
    re.IGNORECASE,
)
_MARKDOWN_BODY_FIELDS = (SUMMARY, CONTENT, DESCRIPTION)


def _unwrap_cdata(text: str) -> str:
    while True:
        unwrapped = _CDATA_RE.sub(r"\1", text)
        if unwrapped == text:
            return text
        text = unwrapped


def _text_outside_code(text: str) -> str:
    stripped = _FENCED_CODE_RE.sub("", text)
    return _INLINE_CODE_RE.sub("", stripped)


def _needs_html_conversion(text: str | None) -> bool:
    if not text:
        return False
    if _CDATA_RE.search(text):
        return True
    return bool(_HTML_TAG_RE.search(_text_outside_code(text)))


def _strip_html_tags_outside_code(text: str) -> str:
    parts = re.split(r"(```.*?```)", text, flags=re.DOTALL)
    cleaned = []
    for i, part in enumerate(parts):
        if i % 2:
            cleaned.append(part)
            continue
        subparts = re.split(r"(`[^`]+`)", part)
        cleaned.extend(
            sp if j % 2 else _HTML_TAG_RE.sub("", sp)
            for j, sp in enumerate(subparts)
        )
    return "".join(cleaned).strip()


def _converted_markdown(html: str) -> str:
    result = convert(html, _HTML_TO_MD_OPTIONS)
    md = getattr(result, "content", None)
    if md is None and isinstance(result, dict):
        md = result.get("content")
    elif md is None and isinstance(result, str):
        md = result
    return (md or "").strip()


def html_to_markdown(html: str | None) -> str | None:
    if html is None or not str(html).strip():
        return None
    text = _unwrap_cdata(str(html))
    md = None
    try:
        for _ in range(_HTML_TO_MD_PASSES):
            md = _converted_markdown(text)
            if not md:
                return None
            if not _needs_html_conversion(md):
                return md
            text = _unwrap_cdata(md)
    except Exception:
        return strip_html_tags(html)
    return _strip_html_tags_outside_code(md) or None


def full_url(base_url: str, target_url: str) -> str:
    return urljoin(base_url, target_url)


def normalize_image(value: str | None, base_url: str | None = None) -> str | None:
    """Preserve image URLs/data URIs and encode raw SVG without altering case."""
    if not isinstance(value, str) or not (value := value.strip()):
        return None
    try:
        if value.startswith("<"):
            media_type, data = "image/svg+xml", value.encode("utf-8")
        elif value[:5].lower() == "data:":
            header, comma, payload = value.partition(",")
            if re.search(r"%(?![0-9a-fA-F]{2})", payload):
                return None
            if header.lower().endswith(";base64"):
                payload = unquote(payload)
                b64decode(payload + "=" * (-len(payload) % 4), validate=True)
            image = parse_data_uri(header.lower() + comma + payload)
            media_type, data = (image.media_type or "").split(";", 1)[0], image.data
            if not media_type.startswith("image/") or not data:
                return None
        else:
            parts = urlsplit(value)
            if parts.scheme and (parts.scheme not in ("http", "https") or not parts.hostname):
                return None
            resolved = urljoin(base_url, value) if base_url else value
            parts = urlsplit(resolved)
            return resolved if parts.scheme in ("http", "https") and parts.hostname else None
        if media_type == "image/svg+xml":
            root = lxml.etree.fromstring(data, lxml.etree.XMLParser(resolve_entities=False, no_network=True))
            if lxml.etree.QName(root).localname != "svg":
                return None
        return f"data:image/svg+xml;base64,{b64encode(data).decode('ascii')}" if value.startswith("<") else value
    except (ValueError, lxml.etree.XMLSyntaxError):
        return None


def remove_query_params(url: str) -> str:
    try:
        return urlunparse(urlparse(url)._replace(query="", fragment=""))
    except Exception:
        return url


_TRACKING_QUERY_KEYS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content", "utm_id",
    "fbclid", "gclid", "gclsrc", "dclid", "msclkid", "twclid", "igshid",
    "mc_cid", "mc_eid", "_hsenc", "_hsmi", "mkt_tok",
    "at_medium", "at_campaign", "at_source",
    "source",
}


def _is_tracking_param(key: str) -> bool:
    k = (key or "").lower()
    return k.startswith("utm_") or k in _TRACKING_QUERY_KEYS


def _host_key(netloc: str) -> str:
    n = (netloc or "").lower()
    return n[4:] if n.startswith("www.") else n


def _path_segments(path: str) -> list[str]:
    return [p for p in (path or "").split("/") if p]


def strip_tracking_params(url: str) -> str:
    if not url:
        return url
    try:
        parts = urlparse(url)
        kept = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not _is_tracking_param(k)]
        return urlunparse(parts._replace(query=urlencode(kept, doseq=True), fragment=""))
    except Exception:
        return url


def is_compatible_content_url(retrieval: str, candidate: str) -> bool:
    """True when candidate is the same article: same host, same or deeper path."""
    if not retrieval or not candidate:
        return False
    try:
        r, c = urlparse(retrieval), urlparse(candidate)
    except Exception:
        return False
    if _host_key(r.netloc) != _host_key(c.netloc):
        return False
    rpath = (r.path or "/").rstrip("/") or "/"
    cpath = (c.path or "/").rstrip("/") or "/"
    rsegs, csegs = _path_segments(rpath), _path_segments(cpath)
    if len(csegs) < len(rsegs):
        return False
    if rpath == cpath:
        return True
    if rpath != "/" and cpath.startswith(rpath + "/"):
        return True
    return len(csegs) == len(rsegs) and csegs[:-1] == rsegs[:-1]


def _merge_material_query(retrieval: str, canonical: str) -> str:
    r, c = urlparse(retrieval), urlparse(canonical)
    r_mat = {k: v for k, v in parse_qsl(r.query, keep_blank_values=True) if not _is_tracking_param(k)}
    c_mat = {k: v for k, v in parse_qsl(c.query, keep_blank_values=True) if not _is_tracking_param(k)}
    merged = {**r_mat, **c_mat}
    query = urlencode(list(merged.items()), doseq=True)
    return urlunparse(c._replace(query=query, fragment=""))


def resolve_content_url(retrieval: str, meta_url: str | None = None, final_url: str | None = None) -> str:
    """Prefer canonical/final URL only when it is the same article; keep material query params."""
    for candidate in (meta_url, final_url):
        if candidate and is_compatible_content_url(retrieval, candidate):
            return _merge_material_query(retrieval, candidate)
    return strip_tracking_params(retrieval) if retrieval else retrieval


def with_www(url: str) -> str | None:
    try:
        parts = urlparse(url)
        if parts.netloc and not parts.netloc.startswith("www."):
            return urlunparse(parts._replace(netloc="www." + parts.netloc))
    except Exception:
        pass
    return None


extract_source = lambda url: (extract_domain(url) or extract_base_url(url)).strip().lower()
count_words = lambda text: min(len(text.split()) if text else 0, (1 << 15) - 1)
cleanup_text = lambda text: text.strip() if text and text.strip() else None

_MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\([^)]+\)|<img\b", re.IGNORECASE)
ALBUM_MIN_IMAGES = 7
ALBUM_MAX_WORDS_PER_IMAGE = 20


def is_image_heavy(content: str | None) -> bool:
    """True when the body is a captioned image series rather than prose."""
    if not content:
        return False
    images = len(_MD_IMAGE_RE.findall(content))
    if images < ALBUM_MIN_IMAGES:
        return False
    prose_words = count_words(_MD_IMAGE_RE.sub(" ", content))
    return prose_words / images < ALBUM_MAX_WORDS_PER_IMAGE


def cleanup_url(url: str) -> str | None:
    if not url or not str(url).strip():
        return None
    url = str(url).strip().lower()
    try:
        parts = urlparse(url)
        path = parts.path or ""
        if len(path) > 1 and path.endswith("/"):
            path = path.rstrip("/")
        return urlunparse(parts._replace(path=path))
    except Exception:
        return url


cleanup_author = lambda author: cleanup_text(author) if author and author.lower() not in EXCLUDED_AUTHORS else None

_LANGUAGE_QUOTE_RE = re.compile(r"[\"'`“”‘’]")
_LANGUAGE_KEBAB_RE = re.compile(r"[^a-z0-9]+")


_TITLE_SITE_SEPARATOR_RE = re.compile(r"\s*(?:\||:|/|»|[–—]|(?<=\s)-(?=\s))\s*")
_TITLE_SITE_DOMAIN_SUFFIX_RE = re.compile(
    r"\.(?:com|org|net|io|ai|co|tv|fm|news|us|uk|ca|au|in)(?:\.[a-z]{2})?$",
    re.IGNORECASE,
)
_TITLE_SITE_WRAPPERS = (("[", "]"), ("(", ")"), ("{", "}"), ("\"", "\""), ("“", "”"))


def _title_site_key(value: str | None) -> str:
    text = str(value or "").strip().casefold()
    text = re.sub(r"^[a-z]+://", "", text)
    text = text.split("/", 1)[0]
    text = re.sub(r"^www\.", "", text)
    text = _TITLE_SITE_DOMAIN_SUFFIX_RE.sub("", text)
    return re.sub(r"[\W_]+", " ", text, flags=re.UNICODE).strip()


def _is_title_site_label(value: str, site_key: str) -> bool:
    candidate = str(value or "").strip().strip("[](){}<>\"\x27“”‘’")
    return bool(candidate) and _title_site_key(candidate) == site_key


def _strip_delimited_title_site(text: str, site_key: str) -> str:
    while True:
        separator = _TITLE_SITE_SEPARATOR_RE.search(text)
        if not separator or not _is_title_site_label(text[:separator.start()], site_key):
            break
        text = text[separator.end():].lstrip()

    while True:
        separators = list(_TITLE_SITE_SEPARATOR_RE.finditer(text))
        if not separators:
            break
        separator = separators[-1]
        if not _is_title_site_label(text[separator.end():], site_key):
            break
        text = text[:separator.start()].rstrip()
    return text


def _strip_wrapped_title_site(text: str, site_key: str) -> str:
    leading = text.lstrip()
    for opener, closer in _TITLE_SITE_WRAPPERS:
        if not leading.startswith(opener):
            continue
        end = leading.find(closer, len(opener))
        if end < 0 or not _is_title_site_label(leading[len(opener):end], site_key):
            continue
        text = leading[end + len(closer):].lstrip()
        return re.sub(r"^(?:\||:|/|»|[–—]|-)\s*", "", text)

    trailing = text.rstrip()
    for opener, closer in _TITLE_SITE_WRAPPERS:
        if not trailing.endswith(closer):
            continue
        start = trailing.rfind(opener, 0, len(trailing) - len(closer))
        if start < 0 or not _is_title_site_label(trailing[start + len(opener):-len(closer)], site_key):
            continue
        return trailing[:start].rstrip()
    return text


def cleanup_title(title: str | None, site_name: str | None = None) -> str | None:
    """Trim a publisher label from a delimited title prefix or suffix."""
    text = cleanup_text(title)
    site_key = _title_site_key(site_name)
    if not text or not site_key:
        return text

    for _ in range(2):
        cleaned = _strip_wrapped_title_site(_strip_delimited_title_site(text, site_key), site_key)
        if cleaned == text:
            break
        text = cleaned
    return cleanup_text(text)


def cleanup_language(value: str | None, content: str | None = None) -> str | None:
    if not value:
        if not content or not content.strip():
            return None
        from ftlangdetect import detect

        value = detect(text=content, low_memory=True)["lang"]
    text = _LANGUAGE_QUOTE_RE.sub("", str(value).strip().lower())
    text = text.split(",", 1)[0].strip()
    text = _LANGUAGE_KEBAB_RE.sub("-", text).strip("-")
    return text or None

def cleanup_item(item: dict, *, preserve_kind_context: bool = False) -> dict:
    if not item: return item

    # CK-004: capture identity once before title/site cleanup; context is transient.
    if preserve_kind_context or _kind_models.KIND_CONTEXT_KEY in item:
        context = item.get(_kind_models.KIND_CONTEXT_KEY) or _kind_models.KindContext()
        item[_kind_models.KIND_CONTEXT_KEY] = replace(context,
            raw_title=context.raw_title or item.get(TITLE),
            raw_site_name=context.raw_site_name or item.get(SITE_NAME),
            raw_site_description=context.raw_site_description or item.get(DESCRIPTION))
    for field, value in item.items():
        if isinstance(value, str):
            item[field] = value.replace("\x00", "")

    if not item.get(BASE_URL) and item.get(URL):
        item[BASE_URL] = extract_base_url(item[URL])

    for text_field in (
        KIND, DOMAIN_NAME, PLATFORM, TITLE, SUMMARY, CONTENT, AUTHOR,
        CHATTER_URL, BASE_URL, SITE_NAME, DESCRIPTION, LANGUAGE,
        ARTICLE_LANGUAGE, SITE_LANGUAGE, AUTHOR_EMAIL, FORUM,
    ):
        if not (value := item.get(text_field)):
            continue
        if text_field in (LANGUAGE, ARTICLE_LANGUAGE):
            item[text_field] = cleanup_language(value)
        elif text_field in _MARKDOWN_BODY_FIELDS and _needs_html_conversion(value):
            item[text_field] = html_to_markdown(value)
        elif text_field == TITLE and _HTML_TAG_RE.search(value):
            item[text_field] = strip_html_tags(value)
        else:
            item[text_field] = cleanup_text(value)

    if TITLE in item:
        item[TITLE] = cleanup_title(item.get(TITLE), item.get(SITE_NAME))

    if not any(item.get(key) for key in (LANGUAGE, ARTICLE_LANGUAGE, SITE_LANGUAGE)):
        content = item.get(CONTENT) or item.get(SUMMARY) or item.get(TITLE)
        if language := cleanup_language(None, content):
            item[LANGUAGE] = language

    if IMAGE_URL in item:
        item[IMAGE_URL] = normalize_image(item[IMAGE_URL], item.get(URL))

    if FAVICON in item:
        favicon_base = item.get(URL) or item.get(BASE_URL)
        if favicon_base and "://" not in favicon_base:
            favicon_base = "https://" + favicon_base
        item[FAVICON] = normalize_image(item[FAVICON], favicon_base)

    for url_field in (URL, BASE_URL, RSS_FEED, DOMAIN_NAME, CHATTER_URL):
        if value := item.get(url_field):
            item[url_field] = cleanup_url(value)

    item[AUTHOR] = cleanup_author(item.get(AUTHOR))
    item[COLLECTED] = item.get(COLLECTED) or now()
    item[CREATED] = ensure_utc(item.get(CREATED) if usable_created(item.get(CREATED)) else item[COLLECTED])
    item[TAGS] = item.get(TAGS)
    item[TITLE_LENGTH] = count_words(item.get(TITLE))
    item[SUMMARY_LENGTH] = count_words(item.get(SUMMARY))
    item[CONTENT_LENGTH] = count_words(item.get(CONTENT))

    return item
