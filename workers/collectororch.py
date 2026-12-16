import asyncio
import os
import random
import uuid
import yaml
from dataclasses import replace
from pathlib import Path
from datacollectors.content_kind.models import ScoreConfig
from datacollectors.content_kind.registry import load_kind_rules
from datacollectors.content_kind.journal import KindEvidenceJournal, EVENTS_KEY, LAST_EVENT_KEY
from datacollectors import RSSFeedCollector, GovInfoRSSCollector, RedditCollector, HackerNewsCollector, SECFilingCollector, AsyncWebScraper
from datacollectors.content_kind.classifier import (
    CANONICAL_KINDS,
    KIND_CONTEXT_KEY,
    KIND_DECISION_KEY,
    KindPolicy,
    KindContext,
    apply_kind_decision,
    NON_NEWS_KINDS,
    RSS_GROUP_POLICIES,
    guess_content_type,
    feed_identity,
    normalize_feed_key,
    normalize_policy_host,
    validate_news_path,
)
from datacollectors.normalize import (
    cleanup_item,
    extract_base_url,
    extract_source,
    is_image_heavy,
)
from utils.kinds import GAME, HOROSCOPE, POST, SITE
from utils.fields import (
    ARTICLE_LANGUAGE,
    AUTHOR,
    AUTHOR_EMAIL,
    BASE_URL,
    CHATTER_URL,
    COLLECTED,
    COMMENTS,
    CONTENT,
    CREATED,
    DESCRIPTION,
    FAVICON,
    FORUM,
    IMAGE_URL,
    KIND,
    LANGUAGE,
    LIKES,
    PLATFORM,
    RESTRICTED_CONTENT,
    RSS_FEED,
    SITE_LANGUAGE,
    SITE_NAME,
    DOMAIN_NAME,
    SUMMARY,
    TAGS,
    TITLE,
    URL,
)
from .cacheops import decache_beans_async
from utils import now_str, get_logger, log_runtime_async
from processingcache import AsyncStateCacheBase
from .states import *
from icecream import ic

BATCH_SIZE = int(os.getenv("BATCH_SIZE", os.cpu_count() * os.cpu_count()))
WORDS_THRESHOLD_FOR_STORING = int(os.getenv("WORDS_THRESHOLD_FOR_STORING", 200))  # min words needed to not download the body


BEAN_EXCLUDED_FIELDS = {
    ARTICLE_LANGUAGE,
    CHATTER_URL,
    COMMENTS,
    DESCRIPTION,
    FAVICON,
    FORUM,
    LIKES,
    PLATFORM,
    RSS_FEED,
    SITE_LANGUAGE,
    SITE_NAME,
    "subscribers",
}
SKIP_KINDS = frozenset({POST, GAME, HOROSCOPE})
is_bean_storable = lambda bean: (
    bean
    and bean.get(KIND) not in SKIP_KINDS
    and not is_image_heavy(bean.get(CONTENT))
    and bean.get("content_length", 0) >= WORDS_THRESHOLD_FOR_STORING
)
is_bean_scrapable = lambda bean: (
    bean
    and bean.get(KIND) not in SKIP_KINDS
    and bean.get('content_length', 0) < WORDS_THRESHOLD_FOR_STORING
)
is_publisher_storable = lambda publisher: publisher and any(field in publisher for field in [SITE_NAME, FAVICON, DESCRIPTION])
is_publisher_scrapable = lambda publisher: publisher and not any(field in publisher for field in [SITE_NAME, FAVICON, DESCRIPTION])

def filtered_list(items: list[dict], filter_func) -> list[dict]:
    if not items: return items
    return list(filter(filter_func, items))

def validate_bean_item(item: dict) -> bool:
    if not item:
        return False
    return bool(
        item.get(TITLE)
        and item.get(COLLECTED)
        and item.get(CREATED)
        and item.get(BASE_URL)
    )

def validate_chatter_item(item: dict) -> bool:
    if not item:
        return False
    return bool(
        item.get(CHATTER_URL)
        and item.get(URL)
        and (item.get(LIKES) or item.get(COMMENTS) or item.get("subscribers"))
    )

def validate_source_item(item: dict) -> bool:
    if not item:
        return False
    return bool(item.get(DOMAIN_NAME) and item.get(BASE_URL))


_RSS_GROUP_POLICIES = RSS_GROUP_POLICIES
_POLICY_FIELDS = frozenset({"mode", "kind_hint", "hosts", "news_paths"})
_POLICY_MODES = frozenset({"unknown", "reporting", "mixed", "non_news"})
_RESERVED_KIND_KEYS = frozenset({KIND_CONTEXT_KEY, KIND_DECISION_KEY, EVENTS_KEY, LAST_EVENT_KEY})


# CK-013/CK-017-BASE: validate source policy before classification.
def _policy_from_entry(feed_url: str, group: str, entry: dict | None) -> KindPolicy:
    base = replace(_RSS_GROUP_POLICIES[group], source_group=group)
    if not entry:
        return base
    if not isinstance(entry, dict):
        raise ValueError(f"{feed_url}: content_kind_sources entry must be a mapping")
    unknown = set(entry) - _POLICY_FIELDS
    if unknown:
        raise ValueError(f"{feed_url}: unknown fields {sorted(unknown)}")
    mode = entry.get("mode", base.mode)
    kind_hint = entry["kind_hint"] if "kind_hint" in entry else base.kind_hint
    try:
        hosts = tuple(normalize_policy_host(host) for host in (entry.get("hosts") or ()))
        news_paths = tuple(validate_news_path(path) for path in (entry.get("news_paths") or ()))
    except ValueError as exc:
        raise ValueError(f"{feed_url}: {exc}") from exc
    if mode not in _POLICY_MODES:
        raise ValueError(f"{feed_url}: invalid mode {mode!r}")
    if mode in {"reporting", "mixed"} and kind_hint:
        raise ValueError(f"{feed_url}: {mode} rejects kind_hint")
    if mode == "non_news":
        if kind_hint not in NON_NEWS_KINDS:
            raise ValueError(f"{feed_url}: non_news requires a canonical non-news kind_hint")
    elif kind_hint and kind_hint not in CANONICAL_KINDS:
        raise ValueError(f"{feed_url}: invalid kind_hint {kind_hint!r}")
    if news_paths and mode != "mixed":
        raise ValueError(f"{feed_url}: only mixed permits nonempty news_paths")
    return KindPolicy(mode=mode, kind_hint=kind_hint, hosts=hosts, news_paths=news_paths, source_group=group)


def parse_sources(sources: str) -> dict:
    if os.path.exists(sources):
        with open(sources, 'r') as file:
            data = yaml.safe_load(file)
    else:
        data = yaml.safe_load(sources)
    source_groups = data['sources']
    overlays = data.get("content_kind_sources") or {}
    if overlays and not isinstance(overlays, dict):
        raise ValueError("content_kind_sources must be a mapping of feed URL to policy")

    parsed = {}
    rss_jobs = []
    scheduled = {}
    for group, items in source_groups.items():
        if group in _RSS_GROUP_POLICIES:
            for url in items or []:
                ident = feed_identity(url)
                prior = scheduled.get(ident)
                if prior and prior != group:
                    raise ValueError(f"{url}: same feed appears in groups {prior} and {group}")
                scheduled[ident] = group
                rss_jobs.append((url, group))
        else:
            parsed[group] = items

    overlay_by_ident = {}
    for key, entry in overlays.items():
        try:
            ident = feed_identity(normalize_feed_key(key))
        except ValueError as exc:
            raise ValueError(f"{key}: {exc}") from exc
        if ident not in scheduled:
            raise ValueError(f"{key}: content_kind_sources key is not a configured RSS feed")
        if ident in overlay_by_ident:
            raise ValueError(f"{key}: duplicate content_kind_sources key")
        overlay_by_ident[ident] = entry

    rss = []
    for url, group in rss_jobs:
        rss.append((url, _policy_from_entry(url, group, overlay_by_ident.get(feed_identity(url)))))
    if rss:
        parsed["rss"] = rss
    return parsed

log = get_logger("collectorworker")

_SCRAPER_CHUNK_SIZE = 32

class Collector:
    cache: AsyncStateCacheBase
    rss_collector: RSSFeedCollector
    govinfo_collector: GovInfoRSSCollector
    reddit_collector: RedditCollector
    hn_collector: HackerNewsCollector
    sec_filing_collector: SECFilingCollector
    webscraper: AsyncWebScraper
    beans_collected: int
    publishers_collected: int

    def __init__(self, cache: AsyncStateCacheBase, batch_size: int = BATCH_SIZE):
        self.cache = cache
        rule_path = os.getenv("CONTENT_KIND_RULES", str(Path(__file__).resolve().parents[1] / "factory/content_kind_sources.yaml"))
        self.kind_rules = load_kind_rules(rule_path)
        self.kind_config = ScoreConfig.from_env()
        self.kind_journal = KindEvidenceJournal.from_env()
        self.batch_size = batch_size
        self.kind_options = {"source_rules":self.kind_rules, "acceptance_min_score":self.kind_config.min_score,
                             "acceptance_min_margin":self.kind_config.min_margin}
        self.rss_collector = RSSFeedCollector(batch_size,kind_options=self.kind_options)
        self.govinfo_collector = GovInfoRSSCollector(batch_size,kind_options=self.kind_options)
        self.reddit_collector = RedditCollector(batch_size,kind_options=self.kind_options)
        self.hn_collector = HackerNewsCollector(batch_size,kind_options=self.kind_options)
        self.sec_filing_collector = SECFilingCollector(batch_size,kind_options=self.kind_options)
        # self.webscraper = AsyncWebScraper(batch_size*_SCRAPER_CHUNK_SIZE)
        self.webscraper = AsyncWebScraper(batch_size*batch_size)

    def _split_item(self, item: dict):
        if not item:
            return None, None, None

        for field in (URL, BASE_URL):
            value = item.get(field)
            if isinstance(value, str):
                item[field] = value.replace("\x00", "")

        chatter = {
            CHATTER_URL: item.get(CHATTER_URL),
            URL: item.get(URL),
            PLATFORM: item.get(PLATFORM) or item.get(DOMAIN_NAME),
            FORUM: item.get(FORUM),
            COLLECTED: item.get(COLLECTED),
            LIKES: item.get(LIKES),
            COMMENTS: item.get(COMMENTS),
            "subscribers": item.get("subscribers"),
        }
        [chatter.pop(key, None) for key in list(chatter) if not chatter[key]]

        publisher = {
            DOMAIN_NAME: item.get(DOMAIN_NAME),
            BASE_URL: item.get(BASE_URL),
            SITE_NAME: item.get(SITE_NAME),
            DESCRIPTION: item.get(DESCRIPTION),
            FAVICON: item.get(FAVICON),
            RSS_FEED: item.get(RSS_FEED),
            COLLECTED: item.get(COLLECTED),
            LANGUAGE: item.get(SITE_LANGUAGE) or item.get(LANGUAGE),
        }
        [publisher.pop(key, None) for key in list(publisher) if not publisher[key]]
        
        bean = item
        if is_bean_scrapable(bean):
            bean.pop(CONTENT, None)
        [bean.pop(key, None) for key in list(bean) if key not in _RESERVED_KIND_KEYS and ((key in BEAN_EXCLUDED_FIELDS) or (not bean[key] and key != KIND))]

        return (
            bean if validate_bean_item(bean) else None,
            chatter if validate_chatter_item(chatter) else None,
            publisher if validate_source_item(publisher) else None,
        )

    def _split_items(self, items: list[dict]):
        beans, chatters, publishers = [], [], []

        for item in items or []:
            bean, chatter, publisher = self._split_item(item)
            if bean:
                beans.append(bean)
            if chatter:
                chatters.append(chatter)
            if publisher:
                publishers.append(publisher)

        return beans, chatters, publishers

    async def _record_kind_events(self, items):
        journal = getattr(self, "kind_journal", None)
        if journal is None:
            return
        events = [event for item in items if item for event in item.get(EVENTS_KEY, ())]
        await journal.append_batch(events)
        for item in items:
            if item: item.pop(EVENTS_KEY, None)

    # CK-003/CK-009/CK-014: classify before keep/drop and cache boundaries.
    async def _triage(self, items: list[dict]):
        """Store storable collection results and persist the rest for scraping."""
        if not items: return

        for item in items:
            context = item.get(KIND_CONTEXT_KEY) or KindContext()
            apply_kind_decision(item, context=replace(context, source_rules=getattr(self, "kind_rules", ()),
                acceptance_min_score=getattr(self, "kind_config", ScoreConfig()).min_score,
                acceptance_min_margin=getattr(self, "kind_config", ScoreConfig()).min_margin))
        await self._record_kind_events(items)
        beans, chatters, publishers = self._split_items(items)
        del items

        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._cache_chatters(chatters))
            tg.create_task(self._cache_beans(filtered_list(beans, is_bean_storable)))
            tg.create_task(self._queue_scrape(BEANS, filtered_list(beans, is_bean_scrapable)))
            del beans
            tg.create_task(self._cache_publishers(filtered_list(publishers, is_publisher_storable)))
            tg.create_task(self._queue_scrape(PUBLISHERS, filtered_list(publishers, is_publisher_scrapable)))
            del publishers

    async def _cache_beans(self, beans: list[dict]):
        if not beans: return

        source_marker, item_count = beans[0][DOMAIN_NAME], len(beans)
        payload = [
            {key: value for key, value in bean.items() if key not in _RESERVED_KIND_KEYS}
            for bean in beans
        ]
        cached_count = await self.cache.set(BEANS, COLLECTED, payload)
        beans[:] = []

        if cached_count is not None:
            log.info(event="cached", source=source_marker, beans=cached_count, attempted=item_count)
            self.beans_collected += cached_count
        else:
            log.info(event="caching", source=source_marker, beans=item_count)
        
    async def _cache_publishers(self, publishers: list[dict]):
        if not publishers: return

        source_marker, item_count = publishers[0][DOMAIN_NAME], len(publishers)
        cached_count = await self.cache.set(PUBLISHERS, COLLECTED, publishers)        
        publishers[:] = []

        if cached_count is not None: 
            log.info(event="cached", source=source_marker, publishers=cached_count)
            self.publishers_collected += cached_count
        else: 
            log.info(event="caching", source=source_marker, publishers=item_count)

    async def _cache_chatters(self, chatters: list[dict]):
        if not chatters: return

        source_marker, item_count = chatters[0].get(FORUM, chatters[0][PLATFORM]), len(chatters)
        pkg = [{"id": str(uuid.uuid4()), "chatters": chatters}]
        cached_count = await self.cache.set(CHATTERS, COLLECTED, pkg)
        chatters[:] = []
        del pkg

        if cached_count is not None: log.info(event="cached", source=source_marker, chatters=cached_count)
        else: log.info(event="caching", source=source_marker, chatters=item_count)

    async def _scrape_beans(self, beans: list[dict]):
        if not beans: return

        beans[:] = await self.cache.deduplicate(BEANS, COLLECTED, beans)
        if not beans: return

        scraped = await self.webscraper.scrape_beans(beans)
        await self._record_kind_events(scraped)
        beans[:] = filtered_list(scraped, is_bean_storable)
        if not beans: return

        log.info(event="scraped", source=beans[0][DOMAIN_NAME], beans=len(beans))
        await self._cache_beans(beans)

    async def _scrape_publishers(self, publishers: list[dict]):        
        if not publishers: return

        publishers[:] = await self.cache.deduplicate(PUBLISHERS, COLLECTED, publishers)
        if not publishers: return

        publishers[:] = filtered_list(await self.webscraper.scrape_publishers(publishers), is_publisher_storable)
        if not publishers: return

        log.info(event="scraped", source=publishers[0][DOMAIN_NAME], publishers=len(publishers))
        await self._cache_publishers(publishers)

    async def _queue_scrape(self, kind: str, items: list[dict]):
        _scrape = lambda items: self._scrape_beans(items) if kind == BEANS else self._scrape_publishers(items)
        while items:
            await _scrape(items[:self.batch_size])
            del items[:self.batch_size]

    def _get_collector_funcs(self, sources):
        # shuffling the sources to introduce randomness in failures
        funcs = []
        for source_type, source_paths in parse_sources(sources).items():
            log.info(event="collecting", source=source_type, num_items=len(source_paths))
            if source_type == "rss":
                funcs.extend((source_type, *source) for source in source_paths)
            else:
                funcs.extend((source_type, source) for source in source_paths)
        random.shuffle(funcs)
        return funcs

    async def _collect(self, source_type, source, policy=None):
        to_triage = None
        try:
            if source_type == "ychackernews":
                to_triage = await self.hn_collector.collect(source)
            elif source_type == "reddit":
                to_triage = await self.reddit_collector.collect(source, mode="json")
            elif source_type == "rss":
                to_triage = await self.rss_collector.collect(source, policy=policy)
            elif source_type == "govinfo":
                to_triage = await self.govinfo_collector.collect(source)
            elif source_type == "sec_edgar":
                to_triage = await self.sec_filing_collector.collect(source)
        except Exception as e:
            log.warning(
                event="collection failed",
                source=source,
                error_type=e.__class__.__name__,
                error_details=str(e),
            )
        if to_triage: await self._triage(to_triage)

    async def _run_collectors(self, sources):
        """Run the collectors"""
        collector_funcs = self._get_collector_funcs(sources)

        async def work(offset: int):
            for func in collector_funcs[offset::self.batch_size]:
                await self._collect(*func)            

        async with asyncio.TaskGroup() as tg:
            for offset in range(self.batch_size):
                tg.create_task(work(offset))
        
        log.info(event="collectors completed")

    async def _run_raw_processing(self):
        fields = {
            "URL": URL, "Created": CREATED, "Title": TITLE,
            "Summary": SUMMARY, "Content": CONTENT, "Author": AUTHOR,
            "Image": IMAGE_URL, "Tags": TAGS, "Language": LANGUAGE,
            "SiteName": SITE_NAME, "Favicon": FAVICON,
        }
        def prepare_raw_item(raw: dict) -> dict:
            item = {field: raw.get(key) for key, field in fields.items()}
            item[BASE_URL] = extract_base_url(item[URL])
            item[DOMAIN_NAME] = extract_source(item[URL])
            item = cleanup_item(item, preserve_kind_context=True)
            apply_kind_decision(item, context=KindContext(origin="raw", original_url=item.get(URL),
                source_rules=getattr(self, "kind_rules", ()),
                acceptance_min_score=getattr(self,"kind_config",ScoreConfig()).min_score, acceptance_min_margin=getattr(self,"kind_config",ScoreConfig()).min_margin), default_kind=SITE)
            return item

        async for chunk in decache_beans_async(self.cache, "raw", COLLECTED, self.batch_size):
            items = [prepare_raw_item(raw) for raw in chunk]
            await self._record_kind_events(items)
            beans, _, publishers = self._split_items(items)            
            await asyncio.gather(                
                self._cache_beans(filtered_list(beans, is_bean_storable)),
                self._queue_scrape(BEANS, filtered_list(beans, is_bean_scrapable)),
                self._queue_scrape(PUBLISHERS, publishers)
            )

        log.info(event="raw processing completed")

    # async def _run_scrapers(self):
    #     async def work():
    #         while items := await self.scraper_queue.get():
    #             kind, items = items
    #             if kind == BEANS: await self._scrape_beans(items)
    #             elif kind == PUBLISHERS: await self._scrape_publishers(items)
    #             del items
                
    #     async with asyncio.TaskGroup() as tg:
    #         for _ in range(self.batch_size):
    #             tg.create_task(work())

    #     log.info(event="scrapers completed")
    
    def _init_run(self):
        self.beans_collected = 0
        self.publishers_collected = 0
        # self.scraper_queue = AsyncQueue(path=f"{_SCRAPER_QUEUE}-{now_str()}", tempdir="/tmp", chunksize=_SCRAPER_CHUNK_SIZE)

    # async def _end_run(self):
    #     import shutil
    #     await self.scraper_queue.close()
    #     shutil.rmtree(self.scraper_queue.path, ignore_errors=True)


    @log_runtime_async(logger=log)
    async def run(self, sources):
        """Main entry point for collector orchestrator. Runs the complete bean collection pipeline and refreshes chatter data."""
        log.info(event="starting collectors")

        self._init_run()

        self.kind_journal.start(getattr(self, "kind_rules", ()))
        try:
            async with (
                self.rss_collector,
                self.govinfo_collector,
                self.reddit_collector,
                self.hn_collector,
                self.sec_filing_collector,
                self.webscraper,
                self.cache
            ):
                async with asyncio.TaskGroup() as jobs:
                    maintenance = jobs.create_task(self.kind_journal.maintain())
                    async def produce():
                        try:
                            async with asyncio.TaskGroup() as producers:
                                producers.create_task(self._run_collectors(sources))
                                producers.create_task(self._run_raw_processing())
                        finally:
                            maintenance.cancel()
                    jobs.create_task(produce())

        finally:
            await self.kind_journal.aclose()
            log.info(event="kind evidence closed", accepted=self.kind_journal.accepted,
                     dropped=self.kind_journal.dropped, incomplete=self.kind_journal.incomplete)

        # await self._end_run()
        log.info(event="collection completed", beans=self.beans_collected, publishers=self.publishers_collected)
        
