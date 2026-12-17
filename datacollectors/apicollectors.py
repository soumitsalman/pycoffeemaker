# CK-004/CK-017: collectors supply native/feed/item evidence to the shared classifier.
from dataclasses import replace
import asyncio
import json
import zipfile
import re
import ssl
import time
import tempfile
from utils.logs import get_logger
import os
from html import unescape
from urllib.parse import urljoin, urlparse
import aiohttp
import asyncpraw
import feedparser
from lxml import html as lxml_html
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_fixed, wait_random
from itertools import chain
from utils.fields import *
from .settings import *
from .normalize import *
from utils.kinds import *
from .content_kind import KindContext, KindPolicy, apply_kind_decision

log = get_logger(__name__)

_RSS_REQUEST_HEADERS = {
    "User-Agent": BROWSER_USER_AGENT,
    'Accept-encoding': 'gzip, deflate',
    'Accept-Language': 'en-US,en;q=0.9',
    'A-IM': 'feed',
    'Accept': "application/atom+xml,application/rdf+xml,application/rss+xml,application/x-netcdf,application/xml;q=0.9,text/xml;q=0.2,*/*;q=0.1"
}
_JSON_HEADERS = {
    "User-Agent": BROWSER_USER_AGENT,
    'Accept-encoding': 'gzip, deflate',
    'Accept-Language': 'en-US,en;q=0.9',
}
_RSS_CONTENT_WORDS = re.compile(r"[\w']+", re.UNICODE)
_RSS_COMMONALITY_THRESHOLD = 0.85

REDDIT = "reddit"
HACKERNEWS = "hackernews"
HACKERNEWS_TOP_STORIES = "https://hacker-news.firebaseio.com/v0/topstories.json"
HACKERNEWS_NEW_STORIES = "https://hacker-news.firebaseio.com/v0/newstories.json"
HACKERNEWS_ASK_STORIES = "https://hacker-news.firebaseio.com/v0/askstories.json"
HACKERNEWS_SHOW_STORIES = "https://hacker-news.firebaseio.com/v0/showstories.json"
HACKERNEWS_JOB_STORIES = "https://hacker-news.firebaseio.com/v0/jobstories.json"
HACKERNEWS_STORIES_URLS = [HACKERNEWS_TOP_STORIES, HACKERNEWS_NEW_STORIES, HACKERNEWS_ASK_STORIES, HACKERNEWS_SHOW_STORIES, HACKERNEWS_JOB_STORIES]

def from_timestamp(timestamp):
    if timestamp is None:
        return now()
    try:
        dt = min(now(), datetime.fromtimestamp(timestamp, timezone.utc))
    except (OverflowError, OSError, ValueError):
        return now()
    return dt if usable_created(dt) else None


def created_from_parsed(published):
    if not published:
        return now()
    try:
        return from_timestamp(time.mktime(published))
    except (OverflowError, OSError, ValueError):
        return now()

reddit_submission_permalink = lambda permalink: f"https://www.reddit.com{permalink}"
REDDIT_JSON_URL = "https://old.reddit.com/r/{subreddit}.json"
hackernews_story_metadata = lambda id: f"https://hacker-news.firebaseio.com/v0/item/{id}.json"
hackernews_story_permalink = lambda id: f"https://news.ycombinator.com/item?id={id}"

SEC_PRESS = "sec_press"
SEC_STATEMENTS = "sec_statements"
SEC_ENFORCEMENT = "sec_enforcement"


def _return_collected(source, collected: list | None):
    if collected:
        log.debug(event="collected", source=source, num_items=len(collected))
    else:
        log.debug(event="collection failed", source=source, num_items=1)
    return collected


def _transient_fetch_error(e: BaseException) -> bool:
    if isinstance(e, aiohttp.ClientResponseError):
        return e.status >= 500
    return isinstance(e, (aiohttp.ClientPayloadError, aiohttp.ConnectionTimeoutError, TimeoutError))


async def _fetch_json(session: aiohttp.ClientSession, url: str, headers: dict = None) -> dict | None:
    try:
        async with session.get(url, headers=headers or _JSON_HEADERS) as resp:
            return await resp.json()
    except Exception as e:
        log.warning(
            event=f"fetch failed - {e.__class__.__name__}: {e}",
            source=url,
            num_items=1,
            error_type=e.__class__.__name__,
            error_details=str(e),
        )


async def _fetch_feed(session: aiohttp.ClientSession, url: str) -> feedparser.FeedParserDict | None:
    try:
        async with session.get(url, headers=_RSS_REQUEST_HEADERS) as resp:
            text = await resp.text()
    except aiohttp.ClientConnectorCertificateError:
        if not (www_url := with_www(url)):
            raise
        async with session.get(www_url, headers=_RSS_REQUEST_HEADERS) as resp:
            text = await resp.text()
    feed = feedparser.parse(text)
    return feed if feed.entries else None


def _get_site_url(*urls):
    for url in urls:
        if url and isinstance(url, str) and url.startswith('http'):
            return url


def _extract_link(entry, feed, feed_url, site_url):
    if 'link' in entry:
        return full_url(site_url, entry.link)
    if 'links' in entry and entry.links:
        return full_url(site_url, entry.links[0]['href'])
    raise ValueError(f"Invalid rss feed entry without link {entry}")


def _extract_rss_entries(feed, feed_url: str, site_url: str) -> list[tuple[feedparser.FeedParserDict, str]]:
    """Extract and filter RSS entries; return list of (entry, resolved_link)."""
    results = []
    for entry in feed.entries:
        try:
            entry_link = _extract_link(entry, feed, feed_url, site_url)
        except ValueError:
            continue
        if excluded_url(entry_link):
            continue
        results.append((entry, entry_link))
    return results


def _extract_body(entry: feedparser.FeedParserDict) -> tuple[str, str]:
    summary, content = None, None
    if 'dc_content' in entry:
        content = entry.dc_content
    elif 'content' in entry:
        content = entry.content[0]['value'] if isinstance(entry.content, list) else entry.content
    if 'summary' in entry:
        summary = entry.summary
    return html_to_markdown(summary), html_to_markdown(content or summary)


def _extract_tags(entry: feedparser.FeedParserDict) -> list[str]:
    if 'tags' in entry:
        return [tag.get('term') for tag in entry.tags if tag.get('term')]
    return None


def _extract_author_email(entry) -> str:
    return entry.get('author_detail', {}).get('email')


def _extract_language(entry, feed) -> str:
    return entry.get('language') or feed.get('language')


def _extract_feed_metadata(feed, feed_url) -> dict:
    return {
        RSS_FEED: feed_url,
        SITE_LANGUAGE: feed.get('language')
    }


def _extract_main_image(entry: feedparser.FeedParserDict) -> str:
    if ('links' in entry) and any(item for item in entry.links if "image" in item.get('type', "")):
        return next(item for item in entry.links if "image" in item.get('type', "")).get('href')
    if ('media_content' in entry) and entry.media_content:
        return entry.media_content[0].get('url')
    if ('media_thumbnail' in entry) and entry.media_thumbnail:
        return entry.media_thumbnail[0].get('url')
    if 'image' in entry:
        return entry.image.get('href')


# CK-004/CK-017-BASE: original publication and source-policy provenance.
def _rss_kind_context(feed, feed_url, policy=None, tags=None, *, origin="rss", native_type=None, is_self_post=False):
    feed_meta = getattr(feed, "feed", None) or {}
    return KindContext(
        origin=origin,
        source_group=policy.source_group if policy else None,
        feed_url=feed_url,
        publisher_url=feed_meta.get("link"),
        feed_title=feed_meta.get("title"),
        feed_description=feed_meta.get("description") or feed_meta.get("subtitle"),
        policy=policy or KindPolicy(),
        native_type=native_type,
        is_self_post=is_self_post,
        rss_tags=tuple(tag for tag in (tags or ()) if isinstance(tag, str) and tag.strip()),
    )


def _build_rss_item(
    feed,
    feed_url: str,
    site_url: str,
    entry: feedparser.FeedParserDict,
    default_kind: str,
    entry_link: str | None = None,
    *,
    policy=None,
    origin: str = "rss",
    classify: bool = True,
    source_rules=(),
    acceptance_min_score=8,
    acceptance_min_margin=3,
):
    current_time = now()
    created_time = created_from_parsed(entry.get("published_parsed") or entry.get("updated_parsed"))
    summary, content = _extract_body(entry)
    tags = _extract_tags(entry)
    author_email = _extract_author_email(entry)
    language = _extract_language(entry, feed)
    if entry_link is None:
        entry_link = _extract_link(entry, feed, feed_url, site_url)
    source = extract_source(entry_link)
    base_url = extract_base_url(entry_link)

    item = {
        URL: entry_link,
        BASE_URL: base_url,
        DOMAIN_NAME: source,
        TITLE: entry.get('title'),
        SUMMARY: summary,
        CONTENT: content,
        AUTHOR: strip_html_tags(entry.get('author')),
        ARTICLE_LANGUAGE: language,
        SITE_LANGUAGE: feed.get('language'),
        TAGS: [tag.lower() for tag in (tags or []) if isinstance(tag, str) and tag.strip()],
        AUTHOR_EMAIL: author_email,
        IMAGE_URL: None,
        CREATED: created_time,
        COLLECTED: current_time,
    }

    image_url = _extract_main_image(entry)
    if image_url:
        item[IMAGE_URL] = normalize_image(image_url, site_url)

    comments_url = entry.get('wfw_commentrss')
    comments_count = parse_int(entry.get('slash_comments') or entry.get('comments') or 0)
    if comments_url or comments_count > 0:
        item.update({
            CHATTER_URL: comments_url,
            URL: entry_link,
            PLATFORM: source,
            COLLECTED: current_time,
            COMMENTS: comments_count,
        })

    item.update({
        DOMAIN_NAME: source,
        BASE_URL: base_url,
        COLLECTED: current_time,
        **_extract_feed_metadata(feed, feed_url),
    })

    item = cleanup_item(item, preserve_kind_context=True)
    if classify:
        apply_kind_decision(
            item,
            context=replace(_rss_kind_context(feed, feed_url, policy, item.get(TAGS), origin=origin),
                native_item_id=entry.get('id') or entry.get('guid'),
                source_rules=source_rules, acceptance_min_score=acceptance_min_score,
                acceptance_min_margin=acceptance_min_margin,
                page_features=tuple(dict.fromkeys(
                    'primary_audio' if str(link.get('type', '')).startswith('audio/') else 'primary_video'
                    for link in (*entry.get('enclosures', ()), *entry.get('links', ()))
                    if link.get('href') and link.get('rel', 'enclosure') == 'enclosure'
                    and str(link.get('type', '')).startswith(('audio/', 'video/'))))),  # CK-004/018: feed-item identity.
            default_kind=default_kind,
        )
    return item

def _parse_reddit_rss_entry(entry) -> tuple[str | None, str | None, str | None]:
    raw = entry.content[0]['value'] if isinstance(entry.content, list) else entry.get('content', '')
    selftext = None
    external_url, comments_url = None, None
    try:
        doc = lxml.html.fromstring(raw)
        md = doc.xpath('//div[@class="md"]')
        if md:
            selftext = html_to_markdown(lxml.html.tostring(md[0], encoding='unicode'))
        for a in doc.xpath('//a'):
            href, text = a.get('href', ''), (a.text_content() or '').strip()
            if text == '[link]' and not external_url and 'reddit.com' not in href:
                external_url = href
            elif text == '[comments]' and not comments_url:
                comments_url = href
    except Exception:
        pass
    return external_url, comments_url, selftext


def _build_reddit_rss_item(entry, subreddit_name, default_kind: str, entry_link: str | None = None, *, kind_options=None):
    subreddit = f"r/{subreddit_name}"
    current_time = now()
    created = created_from_parsed(entry.get("published_parsed") or entry.get("updated_parsed"))

    external_url, comments_url, selftext = _parse_reddit_rss_entry(entry)
    if entry_link is None:
        entry_link = getattr(entry, 'link', '') or entry.get('id', '')
    author = (entry.get('author', '') or '').lstrip('/u/')

    if external_url:
        # url = remove_query_params(external_url)
        # TODO: temporarily keeping original URL
        url = external_url
        source = extract_source(url)
        is_self_post = False
    else:
        url = entry_link
        source = subreddit
        is_self_post = True

    item = cleanup_item({
        URL: url, TITLE: entry.get('title'), CONTENT: selftext,
        AUTHOR: author, DOMAIN_NAME: source, BASE_URL: extract_base_url(url),
        CREATED: created, COLLECTED: current_time, PLATFORM: REDDIT,
    }, preserve_kind_context=True)  # CK-004: raw Reddit RSS title before cleanup.
    apply_kind_decision(
        item,
        context=KindContext(origin="reddit", is_self_post=is_self_post, **(kind_options or {})),
        default_kind=default_kind,
    )
    return item


class _RedditPost:
    __slots__ = ('created_utc', 'permalink', 'is_self', 'url', 'title',
                 'selftext', 'author', 'score', 'num_comments', 'subscribers')

    def __init__(self, d: dict):
        self.created_utc = d.get('created_utc')
        self.permalink = d.get('permalink')
        self.is_self = d.get('is_self', False)
        self.url = d.get('url', '')
        self.title = d.get('title', '')
        self.selftext = d.get('selftext', '') or ''
        self.score = d.get('score', 0)
        self.num_comments = d.get('num_comments', 0)
        self.subscribers = d.get('subscribers', 0)
        author = d.get('author') or d.get('author_fullname')
        self.author = type('A', (), {'name': author})()


def _build_reddit_json_item(post_data: dict, subreddit_name: str, default_kind: str, *, kind_options=None):
    return _build_reddit_item(_RedditPost(post_data), subreddit_name, default_kind, kind_options=kind_options)


def _build_reddit_item(post, subreddit_name, default_kind: str, *, kind_options=None):
    subreddit = f"r/{subreddit_name}"
    current_time = now()
    created_time = from_timestamp(post.created_utc)
    chatter_link = reddit_submission_permalink(post.permalink)

    if post.is_self:
        url = chatter_link
        source = subreddit
        is_self_post = True
    else:
        source = extract_source(post.url)
        if source:
            url = remove_query_params(post.url)
            is_self_post = False
        else:
            url = reddit_submission_permalink(post.url)
            source = subreddit
            is_self_post = True

    base_url = extract_base_url(url)

    item = {
        URL: url,
        TITLE: post.title,
        CONTENT: post.selftext,
        AUTHOR: post.author.name if post.author else None,
        DOMAIN_NAME: source,
        BASE_URL: base_url,
        CREATED: created_time,
        COLLECTED: current_time,
        # TAGS: [],
        PLATFORM: REDDIT,
        CHATTER_URL: chatter_link,
        FORUM: subreddit,
        LIKES: post.score,
        COMMENTS: post.num_comments,
    }

    item = cleanup_item(item, preserve_kind_context=True)
    apply_kind_decision(
        item,
        context=KindContext(origin="reddit", is_self_post=is_self_post, **(kind_options or {})),
        default_kind=default_kind,
    )
    return item


def _build_hackernews_item(story: dict, default_kind: str, *, kind_options=None):
    current_time = now()
    created_time = from_timestamp(story['time'])
    story_id = story['id']
    content = html_to_markdown(story['text']) if story.get('text') else None
    title = story.get('title')

    if story.get('url'):
        # TODO: temporarily keeping original URL
        # url = remove_query_params(story['url'])
        url = story['url']
        source = extract_source(url)
        is_self_post = False
    else:
        url = hackernews_story_permalink(story_id)
        source = HACKERNEWS
        is_self_post = True

    base_url = extract_base_url(url)

    item = {
        URL: url,
        TITLE: story.get('title'),
        CONTENT: content,
        AUTHOR: story.get('by'),
        DOMAIN_NAME: source,
        BASE_URL: base_url,
        CREATED: created_time,
        COLLECTED: current_time,
        # TAGS: tags,
        PLATFORM: HACKERNEWS,
        CHATTER_URL: hackernews_story_permalink(story_id),
        FORUM: str(story_id),
        LIKES: story.get('score'),
        COMMENTS: len(story.get('kids', [])),
    }

    item = cleanup_item(item, preserve_kind_context=True)
    apply_kind_decision(
        item,
        context=KindContext(
            origin="hackernews",
            native_type=story.get(TYPE),
            is_self_post=is_self_post,
            **(kind_options or {}),
        ),
        default_kind=default_kind,
    )
    return item


class APICollectorBase:
    session: aiohttp.ClientSession = None

    def __init__(self, batch_size: int):
        self.batch_size = batch_size

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=self.batch_size,
                limit_per_host=self.batch_size or 1,
                ssl=ssl.create_default_context(),
            ),
            timeout=aiohttp.ClientTimeout(total=TIMEOUT),
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()
            self.session = None


def _clear_common_rss_bodies(items: list[dict]) -> list[dict]:
    word_sets = [
        set(_RSS_CONTENT_WORDS.findall((item.get(CONTENT) or "").casefold()))
        for item in items
    ]
    matched = set()
    for i, left in enumerate(word_sets):
        if not left:
            continue
        for j in range(i + 1, len(items)):
            right = word_sets[j]
            if not right or items[i].get(URL) == items[j].get(URL):
                continue
            if min(len(left), len(right)) < _RSS_COMMONALITY_THRESHOLD * max(len(left), len(right)):
                continue
            shared = len(left & right)
            if shared / (len(left) + len(right) - shared) >= _RSS_COMMONALITY_THRESHOLD:
                matched.update((i, j))

    for i in matched:
        items[i].update({SUMMARY: None, CONTENT: None, SUMMARY_LENGTH: 0, CONTENT_LENGTH: 0})
    return items


class RSSFeedCollector(APICollectorBase):
    _STATEMENT_URLS = {
        "https://www.sec.gov/news/statements.rss",
        "https://www.sec.gov/news/speeches-statements.rss",
    }

    def __init__(self, batch_size: int, *, kind_options=None):
        super().__init__(batch_size)
        self.kind_options = kind_options or {}

    async def collect(self, url: str, default_kind: str = NEWS, *, policy: KindPolicy | None = None) -> list[dict]:
        if excluded_url(url):
            return None
        feed = await _fetch_feed(self.session, url)
        if not feed:
            return None
        source_url = _get_site_url(feed.feed.get('link'), url, feed.entries[0].get('link'))
        legacy_default = default_kind if policy is None else (
            policy.kind_hint
            if policy.kind_hint in {PODCAST, JOB} and not policy.hosts
            else None
        )
        if url in self._STATEMENT_URLS:
            items = self._extract_sec_statements_rss_entries(
                feed, url, source_url, policy=policy, kind_options=self.kind_options, default_kind=ANNOUNCEMENT if policy is None else legacy_default
            )
        else:
            items = self._extract_default_rss_entries(feed, url, source_url, legacy_default, policy=policy, kind_options=self.kind_options)

        return _return_collected(extract_source(source_url), _clear_common_rss_bodies(items))

    @staticmethod
    def _extract_sec_statements_rss_entries(feed, feed_url: str, site_url: str, *, policy=None, default_kind: str = ANNOUNCEMENT, kind_options=None) -> list[dict]:
        items = []
        for entry, entry_link in _extract_rss_entries(feed, feed_url, site_url):
            item = _build_rss_item(
                feed, feed_url, site_url, entry, default_kind, entry_link=entry_link, policy=policy, **(kind_options or {})
            )
            item[AUTHOR] = strip_html_tags(entry.get('description', ''))
            items.append(cleanup_item(item, preserve_kind_context=True))
        return items

    @staticmethod
    def _extract_default_rss_entries(feed, feed_url: str, site_url: str, default_kind: str, policy=None, kind_options=None) -> list[dict]:
        items = []
        for entry, entry_link in _extract_rss_entries(feed, feed_url, site_url):
            items.append(_build_rss_item(
                feed, feed_url, site_url, entry, default_kind, entry_link=entry_link, policy=policy, **(kind_options or {})
            ))
        return items


class GovInfoRSSCollector(APICollectorBase):
    """Collect GovInfo package feeds using their downloadable content URLs."""

    _HOST = "www.govinfo.gov"
    _CONTENT_LINK_RE = re.compile(
        r"^/content/pkg/(?P<package>[^/]+)/(?P<format>html|text|pdf)/[^/?#]+\.(?P<extension>htm|html|txt|pdf)$",
        re.IGNORECASE,
    )
    _FORMAT_PRIORITY = {"htm": 0, "html": 0, "txt": 0, "pdf": 1}

    def __init__(self, batch_size: int, *, kind_options=None):
        super().__init__(batch_size)
        self.kind_options = kind_options or {}

    @classmethod
    def _select_content_url(cls, entry) -> str | None:
        package_id = str(entry.get("guid") or entry.get("id") or "").strip()
        description = entry.get("description") or ""
        if not package_id or not description:
            return None
        try:
            document = lxml_html.fragment_fromstring(unescape(description), create_parent="div")
        except (TypeError, ValueError):
            return None

        candidates = []
        for anchor in document.xpath(".//a[@href]"):
            href = anchor.get("href", "").strip()
            parsed = urlparse(href)
            if parsed.scheme != "https" or parsed.netloc.lower() != cls._HOST:
                continue
            match = cls._CONTENT_LINK_RE.fullmatch(parsed.path)
            if not match or match.group("package") != package_id:
                continue
            extension = match.group("extension").lower()
            candidates.append((cls._FORMAT_PRIORITY[extension], href))
        return min(candidates, default=(None, None))[1]

    @classmethod
    def _guid_content_urls(cls, package_id: str) -> list[str]:
        base = f"https://{cls._HOST}/content/pkg/{package_id}"
        return [
            f"{base}/html/{package_id}.htm",
            f"{base}/html/{package_id}.html",            
            f"{base}/pdf/{package_id}.pdf",
            f"{base}/text/{package_id}.txt",
        ]

    async def _probe_guid_content_url(self, package_id: str) -> str | None:
        for candidate in self._guid_content_urls(package_id):
            try:
                async with self.session.head(candidate, allow_redirects=True) as response:
                    status = response.status
            except (aiohttp.ClientError, asyncio.TimeoutError):
                continue

            if 200 <= status < 300:
                return candidate
            if status not in (405, 501):
                continue

            try:
                async with self.session.get(candidate, allow_redirects=True) as response:
                    if 200 <= response.status < 300:
                        return candidate
            except (aiohttp.ClientError, asyncio.TimeoutError):
                continue

        log.debug(event="govinfo_content_unavailable", package_id=package_id)
        return None

    async def _extract_entries_with_fallback(self, feed, feed_url: str, site_url: str) -> list[dict]:
        items = []
        for entry in feed.entries:
            package_id = str(entry.get("guid") or entry.get("id") or "").strip()
            content_url = self._select_content_url(entry)
            if not content_url and package_id:
                content_url = await self._probe_guid_content_url(package_id)
            if not content_url:
                log.debug(event="govinfo_content_unavailable", feed=feed_url, package_id=package_id)
                continue
            items.append(_build_rss_item(
                feed, feed_url, site_url, entry, None, entry_link=content_url, origin="govinfo", **self.kind_options
            ))
        return items

    @classmethod
    def _extract_entries(cls, feed, feed_url: str, site_url: str) -> list[dict]:
        items = []
        for entry in feed.entries:
            content_url = cls._select_content_url(entry)
            if not content_url:
                log.debug(event="govinfo_content_unavailable", feed=feed_url, package_id=entry.get("guid") or entry.get("id"))
                continue
            items.append(_build_rss_item(
                feed, feed_url, site_url, entry, None, entry_link=content_url, origin="govinfo"
            ))
        return items

    async def collect(self, url: str) -> list[dict]:
        if excluded_url(url):
            return None
        feed = await _fetch_feed(self.session, url)
        if not feed:
            return None
        site_url = _get_site_url(feed.feed.get("link"), url)
        items = await self._extract_entries_with_fallback(feed, url, site_url)
        return _return_collected("govinfo", items)

class RedditCollector(APICollectorBase):
    def __init__(self, batch_size: int, *, kind_options=None):
        super().__init__(batch_size)
        self.kind_options = kind_options or {}
        self._reddit_client = None

    def _reddit_client_instance(self):
        if not self._reddit_client:
            self._reddit_client = asyncpraw.Reddit(
                check_for_updates=True,
                client_id=os.getenv("REDDIT_CLIENT_ID"),
                client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
                user_agent=USER_AGENT + " (by u/IntelligentLeave680)",
                timeout=TIMEOUT,
                rate_limit_seconds=RATELIMIT_WAIT,
                requestor_kwargs={"session": self.session},
            )
        return self._reddit_client

    async def collect(self, subreddit_name: str, mode: str = "json", default_kind: str = NEWS, limit: int = 25) -> list[dict]:
        if mode == "json":
            return await self._collect_json(subreddit_name, default_kind, limit)
        elif mode == "rss":
            return await self._collect_rss(subreddit_name, default_kind)
        else:
            return await self._collect_api(subreddit_name, default_kind)

    async def _collect_api(self, subreddit_name: str, default_kind: str = NEWS) -> list[dict]:
        @retry(
            stop=stop_after_attempt(RETRY_COUNT),
            wait=wait_fixed(RATELIMIT_WAIT),
            reraise=True,
        )
        async def _collect():
            sr = await self._reddit_client_instance().subreddit(subreddit_name)
            return [_build_reddit_item(post, subreddit_name, default_kind, kind_options=self.kind_options) async for post in sr.hot(limit=25) if not excluded_url(post.url)]

        return _return_collected(subreddit_name, await _collect())

    async def _collect_json(self, subreddit_name: str, default_kind: str = NEWS, limit: int = 25) -> list[dict]:
        url = REDDIT_JSON_URL.format(subreddit=subreddit_name)
        data = await _fetch_json(self.session, f"{url}?limit={limit}", headers=_JSON_HEADERS | {'Cookie': os.getenv("REDDIT_SESSION_COOKIE", "")})
        if not data:
            return _return_collected(subreddit_name, None)
        children = data.get('data', {}).get('children', [])
        items = [_build_reddit_json_item(c['data'], subreddit_name, default_kind, kind_options=self.kind_options)
                 for c in children
                 if c.get('kind') == 't3' and not excluded_url(c.get('data', {}).get('url'))]
        return _return_collected(subreddit_name, items)

    async def _collect_rss(self, subreddit_name: str, default_kind: str = NEWS) -> list[dict]:
        url = f"https://old.reddit.com/r/{subreddit_name}/.rss"
        feed = await _fetch_feed(self.session, url)
        if not feed:
            return _return_collected(subreddit_name, None)
        site_url = _get_site_url(feed.feed.get('link'), url)
        return _return_collected(subreddit_name,
            self._extract_reddit_rss_entries(feed, url, subreddit_name, default_kind, site_url, kind_options=self.kind_options))

    @staticmethod
    def _extract_reddit_rss_entries(feed, feed_url: str, subreddit_name: str, default_kind: str, site_url: str, kind_options=None) -> list[dict]:
        items = []
        for entry, entry_link in _extract_rss_entries(feed, feed_url, site_url):
            items.append(_build_reddit_rss_item(entry, subreddit_name, default_kind, entry_link=entry_link, kind_options=kind_options))
        return items


class HackerNewsCollector(APICollectorBase):
    def __init__(self, batch_size: int, *, kind_options=None):
        super().__init__(batch_size)
        self.kind_options = kind_options or {}

    async def collect(self, stories_urls: list[str] = HACKERNEWS_STORIES_URLS) -> list[dict]:
        if isinstance(stories_urls, str):
            stories_urls = [stories_urls]
        ids = await asyncio.gather(*[_fetch_json(self.session, ids_url) for ids_url in stories_urls])
        ids = set(chain(*ids))
        stories = await asyncio.gather(*[_fetch_json(self.session, hackernews_story_metadata(id)) for id in ids])
        stories = [_build_hackernews_item(story, BLOG, kind_options=self.kind_options) for story in stories if story and not excluded_url(story.get('url'))]
        return _return_collected(HACKERNEWS, stories)


class SECFilingCollector(APICollectorBase):
    def __init__(self, batch_size: int, *, kind_options=None):
        super().__init__(batch_size)
        self.kind_options = kind_options or {}

    async def _download_zip(self, url: str) -> str:
        async with self.session.get(url) as resp:
            resp.raise_for_status()
            with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as archive:
                archive_path = archive.name
                async for chunk in resp.content.iter_chunked(1024 * 1024):
                    archive.write(chunk)
            return archive_path

    def _extract_html_from_zip(self, archive_path: str) -> tuple[str, str] | None:
        with zipfile.ZipFile(archive_path) as archive:
            member = next(
                (
                    info for info in archive.infolist()
                    if not info.is_dir()
                    and Path(info.filename).name.lower().endswith((".html", ".htm"))
                ),
                None
            )
            if not member:
                return None
            with archive.open(member) as source:
                content = source.read().decode("utf-8", errors="ignore")
            return member.filename, content

    @staticmethod
    def _extract_filing_type(title: str) -> str:
        match = re.search(r'(10-[KQ]|8-[KA]|DEF\s*14A|S\s*\d+)', title, re.IGNORECASE)
        return match.group(0) if match else 'unknown'

    @staticmethod
    def _extract_accession_number(url: str) -> str | None:
        match = re.search(r'(\d{10}-\d{2}-\d{6})', url)
        return match.group(1) if match else None

    def _build_filing_item(self, entry, feed, feed_url: str, site_url: str, content: str, filing_type: str, accession_number: str) -> dict:
        entry_link = getattr(entry, 'link', None) or entry.get('link')
        if not entry_link:
            return None

        item = _build_rss_item(feed, feed_url, site_url, entry, None, classify=False)
        item[CONTENT] = content

        tags = ['sec', 'edgar']
        if filing_type:
            tags.append(filing_type.lower())
        if accession_number:
            tags.append(accession_number)
        item[TAGS] = tags

        item = cleanup_item(item, preserve_kind_context=True)
        apply_kind_decision(
            item,
            context=KindContext(origin="sec_edgar", feed_url=feed_url, rss_tags=tuple(tags), **getattr(self,"kind_options",{})),
        )
        return item

    async def collect(self, url: str) -> list[dict]:
        if excluded_url(url):
            return None

        feed = await _fetch_feed(self.session, url)
        if not feed:
            return None

        source_url = _get_site_url(feed.feed.get('link'), url, feed.entries[0].get('link'))

        async def _process_entry(entry):
            archive_path = None
            try:
                guid = getattr(entry, 'guid', None) or entry.get('guid')
                if not guid:
                    return None

                archive_path = await self._download_zip(guid)
                if not archive_path:
                    return None

                primary_html_file = self._extract_html_from_zip(archive_path)
                if not primary_html_file:
                    return None

                primary_filename, primary_html = primary_html_file
                markdown_content = html_to_markdown(primary_html)

                return self._build_filing_item(
                    entry=entry,
                    feed=feed,
                    feed_url=url,
                    site_url=source_url,
                    content=markdown_content,
                    filing_type=self._extract_filing_type(entry.get('title', '')),
                    accession_number=self._extract_accession_number(guid)
                )
            except Exception as e:
                log.warning(
                    event="edgar_processing_failed",
                    error=str(e),
                    guid=getattr(entry, 'guid', None),
                )
                return None
            finally:
                if archive_path:
                    try:
                        os.unlink(archive_path)
                    except FileNotFoundError:
                        pass

        tasks = [_process_entry(entry) for entry in feed.entries]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        items = [r for r in results if r and not isinstance(r, Exception)]

        return _return_collected('sec_edgar', items)
