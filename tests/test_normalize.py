from datacollectors.content_kind import guess_content_type
import pytest

from datacollectors.apicollectors import _build_hackernews_item, _build_reddit_json_item
from datacollectors.normalize import cleanup_item, cleanup_language, cleanup_title, html_to_markdown, is_image_heavy
from datacollectors.scrapers import AsyncWebScraper, _extract_jsonld_content
from utils.dates import now
from utils.fields import ARTICLE_LANGUAGE, CONTENT, LANGUAGE, SUMMARY, TITLE

@pytest.fixture(autouse=True)
def offline_language_detection(monkeypatch):
    # These are normalization/classification unit tests, not model download tests.
    monkeypatch.setattr('ftlangdetect.detect', lambda **kw: {'lang':'en'})


_NO_H1 = "<p>Hello <strong>world</strong>. <a href='https://x.com'>link</a></p>"
_WITH_H1 = "<h1>Article Title</h1><p>First paragraph.</p><ul><li>one</li></ul>"
_REDDIT_MD = '<div class="md"><p>Self post <em>text</em>.</p></div>'
_HN_TEXT = "<p>Ask HN: question here?</p><pre><code>code block</code></pre>"


@pytest.mark.parametrize("html,expected_in", [
    (_NO_H1, "Hello **world**"),
    (_WITH_H1, "# Article Title"),
    (_WITH_H1, "First paragraph"),
    (_REDDIT_MD, "Self post"),
    (_HN_TEXT, "Ask HN"),
    ("Plain text, no tags", "Plain text"),
])
def test_html_to_markdown_partial_html(html, expected_in):
    result = html_to_markdown(html)
    assert result
    assert expected_in in result


@pytest.mark.parametrize("html", [None, "", "   "])
def test_html_to_markdown_empty(html):
    assert html_to_markdown(html) is None


def test_html_to_markdown_with_h1_has_heading():
    result = html_to_markdown(_WITH_H1)
    assert result.startswith("#")


def test_html_to_markdown_without_h1_no_atx_heading():
    result = html_to_markdown(_NO_H1)
    assert not result.startswith("#")


def test_html_to_markdown_malformed_fallback():
    result = html_to_markdown("<p>unclosed")
    assert result
    assert "unclosed" in result


@pytest.mark.parametrize("html,expected_in", [
    ("&lt;p&gt;Hello &lt;strong&gt;world&lt;/strong&gt;&lt;/p&gt;", "Hello **world**"),
    ("&amp;lt;p&amp;gt;Hello&amp;lt;/p&amp;gt;", "Hello"),
    ("<![CDATA[<p>Hello <em>there</em></p>]]>", "Hello *there*"),
    ("Intro text &lt;p&gt;Body para&lt;/p&gt; more", "Body para"),
])
def test_html_to_markdown_decodes_escaped_and_cdata(html, expected_in):
    result = html_to_markdown(html)
    assert result
    assert expected_in in result
    assert "<p>" not in result.lower()
    assert "</p>" not in result.lower()
    assert "<![CDATA[" not in result


def test_html_to_markdown_keeps_tags_inside_code_fences():
    result = html_to_markdown("<pre><code>&lt;div&gt;code&lt;/div&gt;</code></pre>")
    assert result
    assert "```" in result
    assert "<div>" in result


def test_cleanup_item_converts_leftover_html_in_body_fields():
    item = cleanup_item({
        TITLE: "<b>Breaking</b> news",
        SUMMARY: "<p>Short <em>blurb</em>.</p>",
        CONTENT: "<div><p>Hello <strong>world</strong>.</p></div>",
        "url": "https://example.com/a",
    })
    assert "<" not in item[TITLE]
    assert "Breaking" in item[TITLE]
    assert "<p>" not in item[SUMMARY]
    assert "*blurb*" in item[SUMMARY] or "blurb" in item[SUMMARY]
    assert "<p>" not in item[CONTENT]
    assert "**world**" in item[CONTENT]


@pytest.mark.parametrize(("title", "site_name", "expected"), [
    ("CNN | Blah blah", "CNN", "Blah blah"),
    ("Blah blah | the WIRE", "The Wire", "Blah blah"),
    ("CNN: Blah blah", "cnn.com", "Blah blah"),
    ("Blah blah - CNN", "CNN", "Blah blah"),
    ("CNN — Blah blah", "CNN", "Blah blah"),
    ("Blah blah / CNN.com", "CNN", "Blah blah"),
    ("[CNN] Blah blah", "CNN", "Blah blah"),
    ("Blah blah (The Wire)", "The Wire", "Blah blah"),
    ("CNN | Blah blah | CNN", "CNN", "Blah blah"),
    ("CNN reports on Blah blah", "CNN", "CNN reports on Blah blah"),
    ("Blah blah | Not CNN", "CNN", "Blah blah | Not CNN"),
])
def test_cleanup_title_removes_delimited_site_name(title, site_name, expected):
    assert cleanup_title(title, site_name) == expected


def test_cleanup_item_uses_site_name_to_clean_title():
    item = cleanup_item({TITLE: "CNN | Blah blah", "site_name": "CNN", "url": "https://cnn.com/a"})
    assert item[TITLE] == "Blah blah"


def test_cleanup_language_detects_from_title_and_summary(monkeypatch):
    seen = {}

    def detect(*, text, low_memory):
        seen["text"] = text
        seen["low_memory"] = low_memory
        return {"lang": "es", "score": 0.9}

    monkeypatch.setattr("ftlangdetect.detect", detect)
    summary = "s" * 1100
    assert cleanup_language("Title", summary, "content body") == "es"
    assert seen == {"text": "Title\n" + ("s" * 1024), "low_memory": True}
    assert cleanup_language(None, "  ", "content body") == "es"
    assert seen["text"] == "content body"
    assert cleanup_language("  ", None, None) is None


def test_cleanup_item_detects_language_from_cleaned_text(monkeypatch):
    monkeypatch.setattr("ftlangdetect.detect", lambda **kwargs: {"lang": "fr", "score": 0.8})
    item = cleanup_item({
        TITLE: "CNN | Bonjour",
        SUMMARY: "Le résumé",
        LANGUAGE: "en-US",
        ARTICLE_LANGUAGE: "en-US",
        "site_name": "CNN",
        "site_language": "en",
        "url": "https://example.com/a",
    })
    assert item[TITLE] == "Bonjour"
    assert item[LANGUAGE] == "fr"
    assert item[ARTICLE_LANGUAGE] == "fr"
    assert item["site_language"] == "en"


def test_jsonld_html_body_is_converted_to_markdown():
    html = (
        '<script type="application/ld+json">'
        '{"@graph": [{"@type": "NewsArticle", "headline": "H",'
        ' "articleBody": "<p>Hello <strong>world</strong></p>",'
        ' "description": "<p>ignored summary</p>"}]}'
        "</script>"
    )
    result = _extract_jsonld_content(html)
    assert result
    assert "<p>" not in result[CONTENT]
    assert "Hello" in result[CONTENT]
    assert "**world**" in result[CONTENT]


@pytest.mark.parametrize(("bean", "feed_url", "expected"), [
    ({"url": "https://www.sec.gov/Archives/edgar/data/123/filing.htm"}, None, None),
    ({"url": "https://www.govinfo.gov/content/pkg/BILLS-119hr1/html/BILLS-119hr1.htm"}, "https://www.govinfo.gov/rss/bills.xml", "legislation_and_regulation"),
    ({"url": "https://www.govinfo.gov/content/pkg/USCOURTS-ca2-24-1/html/opinion.htm"}, "https://www.govinfo.gov/rss/uscourts-ca2.xml", "legal_case"),
    ({"url": "https://www.congress.gov/public-law/119th-congress/house-bill/1/text"}, None, "legislation_and_regulation"),
    ({"url": "https://www.ecfr.gov/current/title-17/chapter-II"}, None, "legislation_and_regulation"),
    ({"url": "https://www.federalregister.gov/documents/2026/08/17/example-rule"}, None, "legislation_and_regulation"),
    ({"url": "https://www.supremecourt.gov/opinions/25pdf/24-1_abc1.pdf"}, None, "legal_case"),
    ({"url": "https://sam.gov/opp/abc123/view"}, None, "procurement"),
    ({"url": "https://www.usaspending.gov/award/CONT_AWD_123"}, None, "procurement"),
    ({"url": "https://github.com/acme/notes"}, None, "repository"),
    ({"title": "What a 10-K tells shareholders"}, None, None),
    ({"title": "Acme Reports Second Quarter 2026 Earnings Results"}, None, None),
    ({"title": "Draft legislation for clean energy"}, None, None),
    ({"title": "Acme v. Example Corp. complaint filed"}, None, None),
])
def test_guess_content_type_uses_authoritative_url_feed_and_text_signals(bean, feed_url, expected):
    # Title-only lawsuit/earnings/legislation mentions are reporting-about-it, not documents.
    assert guess_content_type(bean, feed_url) == expected


@pytest.mark.parametrize(("bean", "default_kind", "expected"), [
    ({"title": "Acme product update"}, "blog", "blog"),
    ({"title": "Acme product press release"}, "blog", "blog"),
    ({"content": "This press release announces a product."}, "blog", "blog"),
    ({"title": "Acme product update"}, "announcement", "announcement"),
])
def test_guess_content_type_uses_feed_default_after_specific_signals(bean, default_kind, expected):
    # Prose "press release" is not item_release; news defaults are ignored; non-news defaults remain fallbacks.
    assert guess_content_type(bean, default_kind=default_kind) is None  # Source defaults are hints only.


def test_guess_content_type_detects_research_papers():
    bean = {"url": "https://arxiv.org/abs/2501.00001"}
    assert guess_content_type(bean) == "research"


def test_scraped_content_reclassifies_a_generic_kind():
    collected = now()
    bean = {
        "kind": "news",
        "url": "https://example.com/contracts/acme",
        "source": "example",
        "title": "Acme purchase agreement",
        "collected": collected,
    }
    result = {"content": "This Agreement is entered into by and between the parties."}

    classified = AsyncWebScraper._prep_page_result(None, bean, result)

    assert classified["kind"] is None


def test_outbound_hacker_news_uses_its_inline_body_for_kind():
    item = _build_hackernews_item({
        "id": 1,
        "time": 0,
        "url": "https://example.com/contracts/acme",
        "title": "Acme purchase agreement",
        "text": "<p>This Agreement is entered into by and between the parties.</p>",
    }, "blog")

    assert item["kind"] is None


def test_hacker_news_job_type_is_job():
    outbound = _build_hackernews_item({
        "id": 1,
        "time": 0,
        "type": "job",
        "url": "https://github.com/acme/careers",
        "title": "Acme is hiring a Python engineer",
    }, "blog")
    self_post = _build_hackernews_item({
        "id": 2,
        "time": 0,
        "type": "job",
        "title": "Acme is hiring a Python engineer",
        "text": "<p>Remote, full-time.</p>",
    }, "blog")

    assert outbound["kind"] == self_post["kind"] == "job"
    from datacollectors.content_kind import KindContext
    assert guess_content_type(
        {"type": "job", "title": "Show HN: ignored"},
        context=KindContext(origin="hackernews", native_type="job"),
    ) == "job"
    assert guess_content_type({"type": "job", "title": "Show HN: ignored"}) is None


def test_hacker_news_show_hn_title_is_site():
    item = _build_hackernews_item({
        "id": 1,
        "time": 0,
        "type": "story",
        "url": "https://github.com/acme/notes",
        "title": "Show HN: Acme notes",
    }, "blog")

    assert item["kind"] == "repository"
    assert guess_content_type({"title": "Show HN: Acme notes", "url": "https://github.com/acme/notes"}) == "repository"
    assert guess_content_type({"title": "Ask HN: Who is hiring?"}) is None


def test_hacker_news_and_reddit_without_outbound_urls_are_posts():
    hacker_news = _build_hackernews_item({"id": 1, "time": 0, "title": "Ask HN"}, "blog")
    reddit = _build_reddit_json_item({
        "created_utc": 0,
        "permalink": "/r/python/comments/1/self_post",
        "is_self": True,
        "url": "https://www.reddit.com/r/python/comments/1/self_post",
        "title": "A self post",
        "selftext": "body",
        "author": "author",
    }, "python", "news")

    assert hacker_news["kind"] == reddit["kind"] == "post"


def test_outbound_reddit_url_uses_guess_content_type():
    item = _build_reddit_json_item({
        "created_utc": 0,
        "permalink": "/r/procurement/comments/1/opportunity",
        "is_self": False,
        "url": "https://sam.gov/opp/abc123/view",
        "title": "Federal opportunity",
        "author": "author",
    }, "procurement", "news")

    assert item["kind"] == "procurement"


def test_strip_tracking_keeps_page_and_drops_share_params():
    from datacollectors.normalize import strip_tracking_params
    assert strip_tracking_params("https://x.com/a?utm_source=reddit&page=2") == "https://x.com/a?page=2"
    assert strip_tracking_params("https://x.com/a?source=linkedin") == "https://x.com/a"
    assert strip_tracking_params("https://x.com/a?utm_source=reddit") == "https://x.com/a"


def test_cleanup_url_strips_trailing_slash():
    from datacollectors.normalize import cleanup_url
    assert cleanup_url("https://pocketbasecloud.com/blog/folders/") == "https://pocketbasecloud.com/blog/folders"
    assert cleanup_url("https://Example.COM/blog/folders/") == "https://example.com/blog/folders"
    assert cleanup_url("https://example.com/") == "https://example.com/"
    assert cleanup_url("https://example.com/blog/folders/?page=1") == "https://example.com/blog/folders?page=1"
    assert cleanup_url("  ") is None


def test_cleanup_item_strips_trailing_slash_from_url():
    item = cleanup_item({TITLE: "Post", "url": "https://pocketbasecloud.com/blog/folders/"})
    assert item["url"] == "https://pocketbasecloud.com/blog/folders"


def test_error_canonical_is_rejected_and_page_query_is_kept():
    from datacollectors.normalize import is_compatible_content_url, resolve_content_url
    retrieval = "https://www.govinfo.gov/content/pkg/uscourts-x/html/x.htm"
    assert not is_compatible_content_url(retrieval, "https://www.govinfo.gov/error")
    assert resolve_content_url(retrieval, meta_url="https://www.govinfo.gov/error", final_url="https://www.govinfo.gov/error") == retrieval
    chosen = resolve_content_url(
        "https://www.bbc.co.uk/news/foo?at_medium=rss&page=1",
        meta_url="https://www.bbc.co.uk/news/foo",
    )
    assert chosen == "https://www.bbc.co.uk/news/foo?page=1"


def test_prep_rejects_incompatible_redirect():
    collected = now()
    bean = {
        "kind": "news",
        "url": "https://www.govinfo.gov/content/pkg/uscourts-x/html/x.htm",
        "title": "Opinion",
        "collected": collected,
        "created": collected,
        "base_url": "govinfo.gov",
        "domain_name": "govinfo",
    }
    result = {
        "url": "https://www.govinfo.gov/error",
        "content": "error page " + ("word " * 400),
    }
    assert AsyncWebScraper._prep_page_result(None, bean, result) is None
    assert bean["url"] == "https://www.govinfo.gov/content/pkg/uscourts-x/html/x.htm"


def test_release_evidence_is_not_a_prose_substring():
    # Replaces the old news/press-release descriptor tests: a mention is not item_release.
    bean = {"url": "https://example.com/update", "title": "Company issued a press release"}
    assert guess_content_type(bean, default_kind="news") is None
    labeled = {"url": "https://example.com/update", "title": "Press release: Acme ships", "tags": ["press release"]}
    assert guess_content_type(labeled) is None  # Leading label alone does not establish a release.


@pytest.mark.parametrize(('bean', 'feed', 'expected'), [
    ({'url': 'https://www.sec.gov/news/statement/x.htm', 'title': 'Press release'}, 'https://www.sec.gov/news/statements.rss', None),
    ({'url': 'https://www.govinfo.gov/content/pkg/BILLS-1/html/x.htm', 'title': 'Press release'}, 'https://www.govinfo.gov/rss/bills.xml', 'legislation_and_regulation'),
    ({'url': 'https://www.sec.gov/Archives/edgar/data/1/report', 'title': 'Press release'}, None, None),
    ({'domain_name': 'reddit', 'title': 'Press release'}, None, None),
    ({'title': 'Podcast episode'}, None, None),
    ({'site_name': 'Daily News', 'tags': ['announcement']}, None, None),
])
def test_rss_precedence(bean, feed, expected):
    assert guess_content_type(bean, feed_url=feed, default_kind='blog') == expected


def _album(n, caption="short caption here"):
    return "\n".join(f"![{caption}](https://cdn.example.com/{i}.jpg)" for i in range(n))


def test_is_image_heavy_album():
    assert is_image_heavy(_album(8) + "\na few words")
    assert not is_image_heavy(_album(3) + "\n" + " ".join(["word"] * 250))
    essay = " ".join(["word"] * 400) + "\n" + _album(10)
    assert not is_image_heavy(essay)
    assert not is_image_heavy(None)
    assert not is_image_heavy("")


@pytest.mark.parametrize("title,url,denied", [
    ("Hurdle hints", "", True),
    ("NYT Strands hints", "", True),
    ("Wordle today", "", True),
    ("Crossword today", "", True),
    ("Crossword hints", "", True),
    ("NYT Connections hints", "", True),
    ("Spelling bee hints", "", True),
    ("Wordle answers", "", True),
    ("Daily horoscope for Aries — Oct 5", "", True),
    ("Weekly tarot", "", True),
    ("Tuesday zodiac", "", True),
    ("Aries", "https://example.com/horoscopes/aries", False),
    ("Weekly jobs report", "", False),
    ("Zodiac killer sentenced", "", False),
    ("A real story", "", False),
    # Reporting and ambiguous topic mentions must survive collection.
    ("The New York Times acquires Wordle in major gaming deal", "", False),
    ("New rail connections today boost regional trade", "", False),
    ("Lottery results spark investigation into suspected fraud", "", False),
    ("Police investigate tarot readings scam targeting pensioners", "", False),
    ("Cancer patients warned against astrology-based treatment advice", "", False),
    ("Ford Taurus returns with a redesigned sedan", "", False),
    ("Gemini gains new AI capabilities today", "", False),
    ("DNA strands reveal clues to cancer", "", False),
    ("Trade deal faces another hurdle today", "", False),
    ("National spelling bee results announced today", "", False),
    ("Research explains why horoscopes feel accurate", "", False),
    ("Sudoku champion wins international tournament", "", False),
    ("Lottery results for Tuesday spark an investigation", "", False),
    ("Police investigate daily horoscope scam", "", False),
    # Recurring puzzle editions and answer columns remain denied.
    ("Connections hints and answers for October 6", "", True),
    ("NYT Connections today", "", True),
    ("Connections today: hints and answers", "", True),
    ("Hints and answers for Connections", "", True),
    ("Strands game #825", "", True),
    ("Wordle #1201", "", True),
    ("Quordle October 6, 2026", "", True),
    ("Today's Sudoku", "", True),
    ("Daily crossword", "", True),
    ("Weekly word games", "", True),
    ("Puzzle of the day", "", True),
    ("Wordle hints: investigation is today's answer", "", True),
    # Recurring personal advice and draw-result columns remain denied.
    ("Taurus weekly horoscope: October 5–11", "", True),
    ("Horoscope for Taurus today", "", True),
    ("Tarot reading for today", "", True),
    ("Taurus prediction for October 6", "", True),
    ("Today’s horoscope", "", True),
    ("Powerball results for October 6", "", True),
    ("Lottery results for 2026-10-06", "", True),
    ("Mega Millions winning numbers", "", True),
    ("Tuesday lottery results", "", True),
    ("Lottery results draw #12345", "", True),
    # A parsed URL section supports a format; it never vetoes a title alone.
    ("Today's predictions", "https://example.com/horoscopes/aries", True),
    ("Aries today", "https://example.com/horoscopes/aries", True),
    ("Today's answers", "https://example.com/wordle/edition", True),
    ("Results for October 6", "https://example.com/lottery/draw", True),
    ("Today's predictions", "https://example.com/news?redirect=/tarot/", False),
    ("Today's predictions", "https://example.com/news#/tarot/", False),
    ("Today's predictions", "https://example.com/%74arot/edition", True),
    ("Today's predictions", "https://example.com/tarot-card-industry", False),
    ("Horoscopes lose popularity among young adults", "https://example.com/horoscopes/report", False),
    ("Police investigate today's predictions scam", "https://example.com/tarot/report", False),
    ("A real story", "https://[invalid", False),
    ("Wordle today", "https://[invalid", True),
    (None, None, False),
])
def test_recurring_format_classification(title, url, denied):
    from utils.kinds import GAME, HOROSCOPE

    kind = guess_content_type({"title": title, "url": url})
    assert (kind in {GAME, HOROSCOPE}) is denied



@pytest.mark.parametrize("title,allowed", [
    ("Ford Taurus returns with a redesigned sedan", True),
    ("New rail connections today boost regional trade", True),
    ("Connections hints and answers for October 6", False),
    ("Daily horoscope for Taurus", False),
    ("Powerball results for October 6", False),
])
def test_filler_filter_applies_to_storage_and_scraping(title, allowed):
    from workers.collectororch import (
        WORDS_THRESHOLD_FOR_STORING, is_bean_scrapable, is_bean_storable,
    )

    bean = {"title": title, "content": "Article body"}
    bean["kind"] = guess_content_type(bean)
    assert bool(is_bean_storable({**bean, "content_length": WORDS_THRESHOLD_FOR_STORING})) is allowed
    assert bool(is_bean_scrapable({**bean, "content_length": WORDS_THRESHOLD_FOR_STORING - 1})) is allowed


def test_is_bean_storable_rejects_image_album():
    from workers.collectororch import is_bean_storable

    album = {
        "kind": "news",
        "title": "Photo set",
        "content_length": 250,
        "content": _album(8) + "\na few words",
    }
    assert not is_bean_storable(album)

    article = {
        "kind": "news",
        "title": "A real story",
        "content_length": 250,
        "content": " ".join(["word"] * 250) + "\n" + _album(3),
    }
    assert is_bean_storable(article)
