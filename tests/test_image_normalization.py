import asyncio
from base64 import b64decode, b64encode
from html import escape
from unittest.mock import AsyncMock
from urllib.parse import quote

import feedparser
import pytest
import tldextract

from datacollectors.apicollectors import _build_rss_item
from datacollectors.normalize import cleanup_item, normalize_image
from datacollectors.scrapers import AsyncWebScraper, WebCrawler, _parse_metadata
from processingcache.base import decode_data, encode_data
from pybeansack.models import Bean
from utils.dates import now
from workers.collectororch import Collector, WORDS_THRESHOLD_FOR_STORING

PAGE = "https://example.com/Articles/Story"
SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"><text>Hello</text></svg>'
SVG_URI = "data:image/svg+xml;base64," + b64encode(SVG.encode()).decode()
PNG_URI = "data:image/png;base64,iVBORw0KGgo="
SIGNED_URL = "https://cdn.example.com/Images/Hero.PNG?Signature=AbC%2B"
IMAGES = [
    (SVG, SVG_URI),
    (SVG_URI, SVG_URI),
    ("data:image/svg+xml," + quote(SVG), "data:image/svg+xml," + quote(SVG)),
    (PNG_URI, PNG_URI),
    ("DATA:IMAGE/PNG;BASE64,iVBORw0KGgo=", "DATA:IMAGE/PNG;BASE64,iVBORw0KGgo="),
    (SIGNED_URL, SIGNED_URL),
    ("/Images/Hero.png", "https://example.com/Images/Hero.png"),
    ("Images/Hero.png", "https://example.com/Articles/Images/Hero.png"),
    ("//cdn.example.com/Hero.png", "https://cdn.example.com/Hero.png"),
]


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(tldextract, "extract", tldextract.TLDExtract(cache_dir=None, suffix_list_urls=()))
    monkeypatch.setattr("ftlangdetect.detect", lambda **kwargs: {"lang": "en"})


@pytest.mark.parametrize(("image", "expected"), IMAGES)
def test_images_survive_collection_metadata_and_storage(image, expected):
    assert normalize_image(image, PAGE) == expected
    assert normalize_image(expected, PAGE) == expected
    item = cleanup_item({"url": PAGE, "image_url": image, "favicon": image, "language": "en"})
    assert item["image_url"] == expected
    assert item["favicon"] == expected
    assert Bean(**decode_data(encode_data(item))).image_url == expected

    feed = feedparser.FeedParserDict(language="en")
    entry = feedparser.FeedParserDict(link=PAGE, title="Article", image={"href": image})
    item = _build_rss_item(feed, PAGE, PAGE, entry, "news", classify=False)
    assert item["image_url"] == expected
    html = (f'<meta property="og:image" content="{escape(image, quote=True)}">'
            f'<link rel="icon" href="{escape(image, quote=True)}">')
    metadata = _parse_metadata(PAGE, html)
    assert metadata["image_url"] == metadata["favicon"] == expected


@pytest.mark.parametrize("image", [
    None, "", " ", b"binary", "<svg", "<html/>",
    "data:image/png;base64", "data:image/png;base64,",
    "data:image/png;base64,a", "data:image/png;base64,aGVs$sbG8=",
    "data:image/png,%ZZ", "data:text/plain,hello",
    "data:image/svg+xml,%3Chtml/%3E", "data:image/svg+xml,%3Csvg",
    "javascript:alert(1)", "blob:https://example.com/id", "file:///image.png",
    "https:///image.png", "https://[invalid/image.png",
])
def test_invalid_images_are_ignored(image):
    assert normalize_image(image, PAGE) is None
    assert cleanup_item({"url": PAGE, "favicon": image, "language": "en"})["favicon"] is None


@pytest.mark.parametrize("base_url", ["example.com", "https://example.com"])
@pytest.mark.parametrize(("favicon", "expected"), [
    (SVG, SVG_URI), (PNG_URI, PNG_URI), (SIGNED_URL, SIGNED_URL),
    ("/Icons/Hero.ICO", "https://example.com/Icons/Hero.ICO"),
    ("Icons/Hero.ICO", "https://example.com/Icons/Hero.ICO"),
])
def test_publisher_favicon_normalization(base_url, favicon, expected):
    publisher = cleanup_item({"base_url": base_url, "favicon": favicon, "language": "en"})
    assert publisher["favicon"] == expected
    scraper = object.__new__(AsyncWebScraper)
    scraper._scrape_html = AsyncMock(return_value="<html/>")
    scraper._parse_in_process = AsyncMock(return_value={"favicon": favicon})
    scraper._scrape_favicon = AsyncMock()
    publisher = asyncio.run(scraper._scrape_site(base_url))
    assert publisher["favicon"] == expected
    scraper._scrape_favicon.assert_not_awaited()


def test_svg_declaration_and_base_url_requirements():
    svg = '<?xml version="1.0" encoding="UTF-8"?>' + SVG
    result = normalize_image(svg)
    assert b64decode(result.split(",", 1)[1]).decode() == svg
    assert normalize_image("/Images/Hero.png") is None
    assert normalize_image("/Images/Hero.png", "example.com") is None
    assert normalize_image("data:image/png;base64,iVBORw0KGgo%3D") == (
        "data:image/png;base64,iVBORw0KGgo%3D"
    )


@pytest.mark.parametrize(("image", "expected"), [(SVG, SVG_URI), (PNG_URI, PNG_URI), (SIGNED_URL, SIGNED_URL)])
def test_crawler_preserves_images(image, expected):
    crawler = object.__new__(WebCrawler)
    crawler.scrape_urls = AsyncMock(return_value=[{"top_image": image}])
    bean, = asyncio.run(crawler.scrape_beans([{"url": PAGE, "collected": now()}]))
    assert bean["image_url"] == expected


@pytest.mark.parametrize(("image", "expected"), [(SVG, SVG_URI), (PNG_URI, PNG_URI), ("/Images/Hero.png", "https://example.com/Images/Hero.png")])
def test_active_raw_processing_preserves_images(image, expected):
    collector = object.__new__(Collector)
    collector.batch_size = 8
    collector._init_run()
    raw = {"URL": PAGE, "Title": "Article", "Language": "en", "Image": image,
           "Content": "Useful article content. " * WORDS_THRESHOLD_FOR_STORING}
    collector.cache = AsyncMock()
    collector.cache.get.return_value = [raw]
    stored = []

    async def store(kind, state, items):
        stored.extend(decode_data(encode_data(items)))
        return len(items)

    collector.cache.set.side_effect = store
    collector._queue_scrape = AsyncMock()
    asyncio.run(collector._run_raw_processing())
    assert len(stored) == 1
    assert Bean(**stored[0]).image_url == expected
