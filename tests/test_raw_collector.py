import asyncio
from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest
import tldextract

from datacollectors.scrapers import AsyncWebScraper
from processingcache.base import decode_data, encode_data
from processingcache.pgcache import _create_rows
from utils.dates import now
from workers.collectororch import Collector, WORDS_THRESHOLD_FOR_STORING


BODY = "Article body with useful information. " * WORDS_THRESHOLD_FOR_STORING


class MemoryCache:
    def __init__(self, raw):
        self.raw = deepcopy(raw)
        self.rows = {}
        self.events = []

    async def get(self, kind, *, states, exclude_states):
        assert (kind, states, exclude_states) == ("beans", "raw", "collected")
        return [decode_data(encode_data(item)) for item in self.raw
                if (kind, item.get("URL"), exclude_states) not in self.rows]

    async def set(self, kind, state, items):
        self.events.append(("write", kind))
        for identity, state, _, data in _create_rows("url" if kind == "beans" else "base_url", state, items):
            self.rows[kind, identity, state] = decode_data(data)
        return len(items)

    async def deduplicate(self, kind, state, items):
        key = "url" if kind == "beans" else "base_url"
        return [item for item in items if (kind, item[key], state) not in self.rows]


@pytest.fixture
def make_collector(monkeypatch):
    monkeypatch.setattr("ftlangdetect.detect", lambda **kwargs: {"lang": "en"})
    monkeypatch.setattr(tldextract, "extract", tldextract.TLDExtract(cache_dir=None, suffix_list_urls=()))

    def make(raw, *, page=None, publisher=None):
        collector = object.__new__(Collector)
        collector.cache = MemoryCache(raw)
        collector.webscraper = object.__new__(AsyncWebScraper)
        collector.webscraper._scrape_content = AsyncMock(return_value=page)

        async def scrape_site(base_url):
            assert isinstance(base_url, str)
            collector.cache.events.append(("publisher", base_url))
            if isinstance(publisher, Exception):
                raise publisher
            return deepcopy(publisher)

        collector.webscraper._scrape_site = AsyncMock(side_effect=scrape_site)
        collector._init_run()
        return collector

    return make


def collected(collector, kind="beans"):
    return [value for (table, _, state), value in collector.cache.rows.items()
            if table == kind and state == "collected"]


def test_mapping_cleanup_publisher_enrichment_and_identity(make_collector):
    created = now()
    url = "https://Example.com/Story/"
    raw = {
        "ID": "ignored", "URL": url, "Created": created,
        "Title": "<b>Headline</b> | Example", "Description": "<p>Article summary</p>",
        "Content": f"<p>{BODY}</p>", "Author": "  Ada  ",
        "Image": "https://example.com/Image.png", "Tags": ["science"],
        "Language": "EN", "Kind": "post", "SiteName": "Example",
        "Favicon": "https://example.com/original.ico",
    }
    collector = make_collector([raw], publisher={
        "base_url": "example.com", "domain_name": "example",
        "site_name": "Replacement", "favicon": "https://example.com/new.ico",
        "description": "About the publisher", "site_language": "en",
    })
    asyncio.run(collector._run_raw_collector())
    bean, = collected(collector)
    assert bean["url"] == url
    assert bean["title"] == "Headline"
    assert bean["summary"] == "Article summary"
    assert bean["author"] == "Ada"
    assert bean["created"] == created
    assert bean["kind"] == "blog"
    assert bean["base_url"] == "example.com"
    assert bean["domain_name"] == "example"
    assert bean["language"] == "en"
    assert bean["tags"] == ["science"]
    assert bean["image_url"] == "https://example.com/image.png"
    assert bean["content_length"] >= WORDS_THRESHOLD_FOR_STORING
    assert "<p>" not in bean["content"]
    assert not any(key.startswith("_") or key == "id" for key in bean)
    publisher, = collected(collector, "publishers")
    assert publisher["site_name"] == "Example"
    assert publisher["favicon"] == "https://example.com/original.ico"
    assert publisher["description"] == "About the publisher"
    assert collector.cache.events.index(("publisher", "example.com")) < collector.cache.events.index(("write", "beans"))
    collector.webscraper._scrape_content.assert_not_awaited()
    asyncio.run(collector._run_raw_collector())
    collector.webscraper._scrape_site.assert_awaited_once()
    assert collector.cache.raw == [raw]


@pytest.mark.parametrize("content", [None, "short body", BODY])
@pytest.mark.parametrize("title", [None, "Existing title"])
def test_article_scraping_and_missing_title_recovery(make_collector, content, title):
    url = "https://example.com/Story/?utm_source=search"
    raw = {"URL": url, "Content": content, "Title": title}
    collector = make_collector([raw], page={
        "url": "https://example.com/Story/", "meta_title": "Recovered headline",
        "content": BODY, "language": "en",
    })
    asyncio.run(collector._run_raw_collector())
    bean, = collected(collector)
    assert bean["url"] == url
    assert bean["title"] == (title if content == BODY and title else "Recovered headline")
    assert bean["created"] and bean["collected"]
    assert collector.webscraper._scrape_content.await_count == (0 if content == BODY and title else 1)
    if collector.webscraper._scrape_content.await_count:
        collector.webscraper._scrape_content.assert_awaited_with(url)
    asyncio.run(collector._run_raw_collector())
    assert len(collected(collector)) == 1
    collector.webscraper._scrape_site.assert_awaited_once()


@pytest.mark.parametrize("publisher", [None, RuntimeError("publisher unavailable")])
@pytest.mark.parametrize("metadata", [{}, {"SiteName": "Known publisher", "Favicon": "https://example.com/known.ico"}])
def test_publisher_failure_is_best_effort(make_collector, publisher, metadata):
    collector = make_collector([{
        "URL": "https://example.com/article", "Title": "Headline",
        "Content": BODY, "Description": "Article summary", **metadata,
    }], publisher=publisher)
    asyncio.run(collector._run_raw_collector())
    bean, = collected(collector)
    assert bean["summary"] == "Article summary"
    assert "description" not in bean
    collector.webscraper._scrape_site.assert_awaited_once_with("example.com")
    publishers = collected(collector, "publishers")
    if metadata:
        assert publishers[0]["site_name"] == metadata["SiteName"]
        assert publishers[0]["favicon"] == metadata["Favicon"]
        assert "description" not in publishers[0]
    else:
        assert publishers == []


@pytest.mark.parametrize("page", [
    None,
    {"meta_title": "Headline", "content": "Too short"},
    {"content": BODY},
    {"meta_title": "Daily horoscope for Aries", "content": BODY},
    {"meta_title": "Headline", "content": "![photo](https://example.com/photo) " * (WORDS_THRESHOLD_FOR_STORING + 1)},
])
def test_ineligible_scrape_results_stay_raw(make_collector, page):
    collector = make_collector([{"URL": "https://example.com/article"}], page=page)
    asyncio.run(collector._run_raw_collector())
    assert not collected(collector)


@pytest.mark.parametrize("title", ["Wordle answers today", "Daily horoscope for Aries", "Powerball winning numbers"])
def test_raw_kind_is_rectified_before_eligibility(make_collector, title):
    collector = make_collector([{
        "URL": "https://example.com/article", "Title": title,
        "Content": BODY, "Kind": "news",
    }])
    asyncio.run(collector._run_raw_collector())
    assert not collected(collector)
    collector.webscraper._scrape_content.assert_not_awaited()


def test_raw_identity_is_used_for_scrape_deduplication(make_collector):
    url = "https://example.com/Story/"
    collector = make_collector([{"URL": url}], page={"meta_title": "Headline", "content": BODY})
    collector.cache.rows["beans", "https://example.com/story", "collected"] = {"url": "https://example.com/story"}
    asyncio.run(collector._run_raw_collector())
    assert ("beans", url, "collected") in collector.cache.rows
    assert not asyncio.run(collector.cache.get("beans", states="raw", exclude_states="collected"))


def test_missing_publisher_fields_are_filled_and_zero_created_is_normalized(make_collector):
    collector = make_collector([{
        "URL": "https://example.com/article", "Title": "Headline", "Content": BODY,
        "Created": datetime(1, 1, 1, tzinfo=timezone.utc),
    }], publisher={
        "site_name": "Scraped publisher", "description": "Publisher description",
        "favicon": "https://example.com/icon.ico", "site_language": "fr",
    })
    asyncio.run(collector._run_raw_collector())
    bean, = collected(collector)
    assert bean["created"] == bean["collected"]
    assert "summary" not in bean
    publisher, = collected(collector, "publishers")
    assert publisher["site_name"] == "Scraped publisher"
    assert publisher["favicon"] == "https://example.com/icon.ico"
    assert publisher["description"] == "Publisher description"


def test_raw_items_without_urls_do_not_block_other_items(make_collector):
    collector = make_collector([{}, {"URL": None}, {
        "URL": "https://example.com/article", "Title": "Headline", "Content": BODY,
    }])
    asyncio.run(collector._run_raw_collector())
    assert len(collected(collector)) == 1
    collector.webscraper._scrape_site.assert_awaited_once()


@pytest.mark.parametrize("words", [WORDS_THRESHOLD_FOR_STORING - 1, WORDS_THRESHOLD_FOR_STORING])
def test_raw_content_keeps_existing_length_boundary(make_collector, words):
    collector = make_collector([{
        "URL": "https://example.com/article", "Title": "Headline", "Content": "word " * words,
    }])
    asyncio.run(collector._run_raw_collector())
    assert len(collected(collector)) == (1 if words == WORDS_THRESHOLD_FOR_STORING else 0)
    assert collector.webscraper._scrape_content.await_count == (0 if words == WORDS_THRESHOLD_FOR_STORING else 1)


def test_raw_collector_runs_alongside_other_collectors(make_collector):
    collector = make_collector([])

    class Context:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    for name in ("cache", "webscraper", "rss_collector", "govinfo_collector",
                 "reddit_collector", "hn_collector", "sec_filing_collector"):
        setattr(collector, name, Context())

    async def run():
        raw_started = asyncio.Event()
        existing_started = asyncio.Event()

        async def raw():
            raw_started.set()
            await existing_started.wait()

        async def existing(sources):
            assert sources == "sources: {}"
            existing_started.set()
            await raw_started.wait()

        collector._run_raw_collector = raw
        collector._run_collectors = existing
        await asyncio.wait_for(collector.run("sources: {}"), timeout=1)

    asyncio.run(run())
