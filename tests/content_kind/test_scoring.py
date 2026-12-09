"""Behavioral regressions for CK-003–009, CK-017-POST and CK-018."""
from dataclasses import replace
import json

import pytest
from datacollectors.normalize import cleanup_item
from datacollectors.content_kind.classifier import (
    KindContext, KindPolicy, guess_content_type, apply_kind_decision,
    KIND_CONTEXT_KEY, KIND_DECISION_KEY,
)


def decision(url='https://example.org/item', context=None, **bean):
    return guess_content_type({'url': url, **bean}, context=context, explain=True)


@pytest.mark.parametrize('url', [
    'https://linkedin.com/posts/example_activity-12345-test',
    'https://www.linkedin.com/feed/update/urn:li:activity:12345',
    'https://www.linkedin.com/feed/update/urn:li:share:12345/',
    'https://x.com/example/status/12345', 'https://twitter.com/i/web/status/12345',
    'https://mobile.twitter.com/example/status/12345/photo/1',
    'https://www.tiktok.com/@example/video/12345', 'https://tiktok.com/@example/photo/12345',
    'https://instagram.com/p/ABC_12/', 'https://www.instagram.com/reel/ABC-12',
    'https://threads.net/@example/post/abc12', 'https://threads.com/@example/post/abc12',
    'https://bsky.app/profile/example.org/post/abc12',
    'https://www.reddit.com/r/example/comments/abc12/a_title/',
    'https://facebook.com/example/posts/12345',
    'https://m.facebook.com/permalink.php?story_fbid=12345&id=123',
])
def test_social_item_identity(url):
    d = decision(url+'#fragment', title='Wordle answers today', context=KindContext(schema_types=('NewsArticle',)))
    assert d.kind == 'post'
    assert d.details['clause'] == 'CK-017-POST-URL'
    assert d.details['item_id']


@pytest.mark.parametrize('url', [
    'https://x.com/example', 'https://x.com/example/status/not-a-number',
    'https://x.com/example/status/12/unsupported', 'https://x.com.evil.org/example/status/12',
    'https://notlinkedin.com/posts/example_activity-12', 'https://linkedin.com/company/example',
    'https://linkedin.com/jobs/view/123', 'https://tiktok.com/@example', 'https://vm.tiktok.com/ABC',
    'https://instagram.com/explore', 'https://threads.com/@example',
    'https://bsky.app/profile/example.org', 'https://reddit.com/r/example',
    'https://reddit.com/r/example/comments/abc12/title/commentid',
    'https://facebook.com/permalink.php?story_fbid=12',
    'https://facebook.com/permalink.php?story_fbid=12&story_fbid=13&id=1',
    'https://wrapper.org/?target=https://x.com/example/status/12',
])
def test_social_nonitems_and_lookalikes(url):
    assert decision(url).kind == 'site'


def test_social_redirect_login_and_external_embedding():
    ctx = KindContext(original_url='https://x.com/example/status/123', final_url='https://x.com/login')
    assert decision('https://x.com/login', context=ctx).kind == 'post'
    assert decision(content='Read https://x.com/example/status/123').kind == 'site'
    assert decision(context=KindContext(canonical_url='https://x.com/example/status/123')).kind == 'site'


@pytest.mark.parametrize('path', ['/blog/entry','/post/entry','/posts/entry','/journal/entry','/articles/entry','/notes/entry','/news/entry','/2019/05/18/entry'])
def test_editorial_routes(path):
    ctx=KindContext(schema_types=('Article',))
    assert decision('https://example.org'+path,context=ctx).kind == 'blog'


def test_no_schema_rss_and_route_caps():
    ctx=KindContext(origin='rss',feed_url='https://writer.substack.com/feed',feed_title='Example newsletter')
    d=decision('https://writer.substack.com/blog/2019/05/18/entry',context=ctx)
    assert d.kind=='blog'
    assert d.details['family_trace']['families']['provenance']==5
    assert d.details['family_trace']['families']['route']==5
    assert d.details['family_trace']['families']['publisher']==4
    assert d.details['family_score']==14
    assert decision(context=KindContext(origin='rss',feed_url='https://example.org/feed')).reason=='article_subtype_fallback'


@pytest.mark.parametrize('path',['/2019/13/18/entry','/2019/02/30/entry','/2019/05/18/','/blog/','/news/','/p/item'])
def test_ambiguous_and_invalid_routes(path):
    assert decision('https://example.org'+path).kind=='site'


def test_raw_identity_survives_cleanup_and_reclassification():
    bean={'url':'https://rafelangston.com/','title':"Stories | Rafe's Blog", 'site_name':"Rafe's Blog",'language':'en',
          'content':'Stories and TTRPG stuff.', KIND_CONTEXT_KEY:KindContext(page_role='home',page_features=('dated_listing',))}
    cleanup_item(bean)
    assert bean[KIND_CONTEXT_KEY].raw_title=="Stories | Rafe's Blog"
    apply_kind_decision(bean,context=bean[KIND_CONTEXT_KEY])
    assert bean['kind']=='blog'
    assert bean[KIND_DECISION_KEY].details['family_score']>=5


@pytest.mark.parametrize('host,expected',[('blog.example.org','blog'),('example.blog','blog'),('myblogsoftware.example','site')])
def test_host_labels(host,expected):
    assert decision('https://'+host+'/entry',context=KindContext(schema_types=('Article',))).kind==expected


@pytest.mark.parametrize('bean,expected',[
    ({'url':'https://example.org/blog/talks','title':'Conferences I have spoken at','content':'A maintained list of conferences and appearances.'},'site'),
    ({'url':'https://example.org/blog/resources','title':'Resources','content':'An indexed collection of articles.'},'site'),
    ({'url':'https://example.org/blog/pdfcompress','title':'Online PDF compression tool','content':'Upload files and compress PDFs.'},'site'),
    ({'url':'https://example.org/blog/privacy','title':'Privacy'},'site'),
    ({'url':'https://example.org/blog/empty','title':'An entry','content':'[REDACTED 500 char]'},'blog'),
    ({'url':'https://example.org/blog/essay','title':'Why resource lists matter','content':'I think resource lists matter. '+ 'Here is my argument. '*8},'blog'),
])
def test_primary_role_overrides_route_but_not_missing_text(bean,expected):
    assert guess_content_type(bean)==expected


@pytest.mark.parametrize('kind,title,content,flags',[
    ('podcast','Daily Take Podcast episode 7','The podcast guest joins our conversation.',('primary_audio',)),
    ('video','Video: Internet Routing Security','The video is a talk from our conference.',('primary_video',)),
    ('audio','Daily Song: When the People Rise','Listen to the song recording.',('primary_audio',)),
    ('image','Geometric pattern artwork','A grid composition.',('primary_image',)),
    ('technical_documentation','Go tutorial part 12: Variadic Functions','This lesson explains function parameters and syntax.',()),
    ('research_paper','Our study of perception','We conducted experiments. Methods and results describe participants.',()),
    ('whitepaper','2026 Industry Report','Our methodology and findings establish the scope and conclusions.',()),
    ('game','Play online chess game','Start game using the arrow keys. Rules and score are shown.',('playable_game',)),
])
def test_specialized_forms_precede_blog_route(kind,title,content,flags):
    d=decision('https://example.org/blog/entry',title=title,content=content,context=KindContext(page_features=flags))
    assert d.kind==kind
    assert d.details['specialized_scores'][kind]['gate_passed']
    assert d.details['specialized_scores'][kind]['score']>=6


@pytest.mark.parametrize('title,content',[
    ('A podcast review','I review a podcast I heard last week.'),
    ('Research project','This project examines an interesting topic.'),
    ('Whitepaper is live!','Read the announcement and download the report elsewhere.'),
    ('Guns of Eschaton review','I played the game for a week and review its mechanics.'),
    ('Video games and me','I enjoy video games.'),
    ('Untitled',''),
])
def test_topic_or_announcement_not_specialized(title,content):
    assert decision('https://example.org/blog/entry',title=title,content=content).kind=='blog'


def test_forum_native_identity_beats_photo_attachment():
    d=decision('https://www.physicsforums.com/threads/random-photos.994801',title='Random Photos',content='An image artwork with a discussion.',context=KindContext(page_features=('primary_image',)))
    assert d.kind=='post'


def test_podcast_identity_beats_video_recording():
    d=decision('https://example.org/blog/entry',title='Video: Podcast episode 5', content='The podcast guest joins our conversation. Watch the video recording of the interview.',context=KindContext(page_features=('primary_video','primary_audio')))
    assert d.kind=='podcast'


def test_specialized_conflict_abstains():
    d=decision('https://example.org/blog/entry',title='Our study: Industry Report', content='We conducted experiments. Methods and results are included with methodology and findings for participants.')
    assert d.kind=='site'
    assert d.rule_id=='conflicting_evidence'


def test_release_and_news_can_outscore_blog_route():
    ctx=KindContext(origin='rss',feed_url='https://issuer.org/feed', policy=KindPolicy(mode='non_news',kind_hint='press_release',hosts=('issuer.org',)))
    d=decision('https://issuer.org/blog/launch',title='Acme launches version 2',content='This release adds new features and availability today.',context=ctx)
    assert d.kind=='press_release'
    assert d.details['subtype_scores']['press_release']['score']==9
    d=decision('https://example.org/blog/story',title='New software launched By Reuters',content='According to the company, the software launched today with a new license.')
    assert d.kind=='news'
    assert d.details['subtype_scores']['news']['score']==8


def test_native_paper_and_procurement_preserved():
    assert decision('https://arxiv.org/abs/2501.00001',title='Daily horoscope for Aries').kind=='research_paper'
    assert decision('https://sam.gov/opp/123',title='Wordle answers today').kind=='procurement_notice'


def test_evidence_does_not_consume_labels_or_saved_rationales():
    a={'url':'https://example.org/blog/a','title':'My entry'}
    b={**a,'kind':'job','kind_rationale':'This is a role in a company.'}
    assert guess_content_type(a,explain=True)==guess_content_type(b,explain=True)


def test_serializable_deterministic_trace():
    from dataclasses import asdict
    bean={'url':'https://example.org/blog/entry','title':'Entry'}
    first=guess_content_type(bean,explain=True)
    assert asdict(first)==asdict(guess_content_type(bean,explain=True))
    assert json.loads(json.dumps(asdict(first)))['details']['winning_margin']==5

@pytest.mark.parametrize('url,kind',[
    ('http://relay.fm/radar/332','podcast'),
    ('https://se-radio.net/2023/01/episode-547-identity','podcast'),
    ('https://www.youtube.com/live/khxsea4pg18','video'),
    ('https://www.youtube.com/watch?v=khxsea4pg18','video'),
    ('https://www.bbc.co.uk/iplayer/episode/m0035ckw','video'),
    ('https://www.bbc.co.uk/sounds/play/live:bbc_world_service_west_africa','audio'),
])
def test_reviewed_primary_media_routes(url,kind):
    ctx=KindContext(page_features=('primary_audio',))
    assert decision(url,context=ctx).kind==kind


def test_media_route_indexes_and_lookalikes():
    for url in ['https://relay.fm/radar','https://youtube.com/@creator','https://youtube.com/watch?v=short',
                'https://youtube.com.evil/watch?v=khxsea4pg18','https://bbc.co.uk/iplayer','https://bbc.co.uk/sounds']:
        assert decision(url).kind=='site'


def test_mastodon_requires_platform_identity():
    url='https://social.example/@alice/12345'
    assert decision(url).kind=='site'
    assert decision(url,context=KindContext(page_features=('mastodon_platform',))).kind=='post'


def test_comment_feed_does_not_establish_editorial_family():
    ctx=KindContext(origin='rss',feed_url='https://example.org/comments/feed')
    assert decision(context=ctx).kind=='site'


def test_non_english_reporting_and_news_credit_with_missing_body():
    assert decision('https://english.news.cn/20261204/item/c.html',title='Hong Kong stocks close lower-Xinhua').kind=='news'
    assert decision('https://news.cn/item',title='港股4日跌1.17% 收报22272.52点-新华网').kind=='news'


def test_specialized_observations_are_retained_even_when_gate_fails():
    d=decision('https://example.org/blog/entry',title='Research project',content='A study is planned.')
    assert d.details['specialized_scores']['research_paper']['gate_passed'] is False


def test_primary_page_evidence_and_round_trip(monkeypatch):
    from datacollectors.scrapers import _extract_page_kind_evidence, AsyncWebScraper
    from utils.dates import now
    html='''<html><head><title>Video: Our lecture | Research Blog</title>
    <meta property="og:site_name" content="Research Blog">
    <meta name="description" content="Our technical publication"></head>
    <body><main><h1>Video: Our lecture</h1><p>The video recording of our conference lecture.</p>
    <video src="talk.mp4"></video></main></body></html>'''
    ev=_extract_page_kind_evidence('https://example.org/blog/lecture',html)
    assert 'primary_video' in ev['page_features']
    item={'url':'https://example.org/blog/lecture','collected':now(),'language':'en'}
    result={**ev,'title':'Video: Our lecture','meta_title':'Video: Our lecture | Research Blog',
            'site_name':'Research Blog','description':'Our technical publication',
            'content':'The video recording of our conference lecture.'}
    scraper=object.__new__(AsyncWebScraper)
    out=scraper._prep_page_result(item,result)
    assert out['kind']=='video'
    assert out[KIND_CONTEXT_KEY].raw_title=='Video: Our lecture | Research Blog'
    assert out[KIND_CONTEXT_KEY].raw_site_description=='Our technical publication'


def test_primary_schema_media_does_not_bind_sidebar():
    from datacollectors.scrapers import _extract_page_kind_evidence
    html='''<main><h1>A product</h1><p>A product for customers.</p></main>
    <script type="application/ld+json">{"@type":"WebPage","url":"https://example.org/p", "mainEntity":{"@type":"Product","name":"A product"}}</script>
    <aside><script type="application/ld+json">{"@type":"VideoObject","name":"A recommendation"}</script><video src="other.mp4"></video></aside>'''
    ev=_extract_page_kind_evidence('https://example.org/p',html)
    assert 'VideoObject' not in ev['schema_types']
    assert 'primary_video' not in ev['page_features']


def test_rss_raw_title_and_audio_enclosure(monkeypatch):
    import feedparser
    from datacollectors.apicollectors import _build_rss_item
    feed=feedparser.FeedParserDict(feed={'title':'Our Podcast','link':'https://example.org'})
    entry=feedparser.FeedParserDict(title='Episode 9 | Our Podcast',id='episode-9',link='https://example.org/blog/episode',
            summary='Our guest joins this episode to discuss a new technique.',language='en',
            links=[{'rel':'enclosure','type':'audio/mpeg','href':'https://example.org/a.mp3'}])
    out=_build_rss_item(feed,'https://example.org/feed','https://example.org',entry,'site')
    assert out['kind']=='podcast'
    assert out[KIND_CONTEXT_KEY].native_item_id=='episode-9'
    assert 'primary_audio' in out[KIND_CONTEXT_KEY].page_features


def test_archived_scoring_replay_uses_archived_module(tmp_path,monkeypatch):
    import asyncio
    from datacollectors.content_kind.journal import KindEvidenceJournal,EVENTS_KEY
    from factory.replay_content_kind import replay
    import datacollectors.content_kind.scoring as current
    bean={'url':'https://writer.substack.com/p/entry','title':'Unmarked story'}
    apply_kind_decision(bean,context=KindContext(origin='rss',feed_url='https://writer.substack.com/feed',audit_enabled=True))
    journal=KindEvidenceJournal(tmp_path,sample_rate=1,reserve_bytes=0)
    asyncio.run(journal.append_batch(bean[EVENTS_KEY]));journal.close()
    monkeypatch.setattr(current,'DEFAULT_CONFIG',replace(current.DEFAULT_CONFIG, editorial_threshold=100))
    result,=replay(tmp_path)
    assert result['status']=='replayed' and result['new']['kind']=='blog'
    result,=replay(tmp_path,current=True)
    assert result['new']['kind']=='site'


def test_specific_native_conflict_abstains():
    d=decision('https://arxiv.org/abs/2501.00001',context=KindContext(original_url='https://x.com/a/status/123'))
    assert d.kind=='site' and d.reason=='conflicting'

@pytest.mark.parametrize('url,title,body,kind',[
 ('http://relay.fm/radar/214','214: From Subscribe to Follow','Discussion of terminology changes.','podcast'),
 ('https://blog.ipspace.net/2024/12/video-internet-routing-security','Video: Internet Routing Security','My talk from a conference is now [available on YouTube](https://www.youtube.com/watch?v=MMsQVl-r-z4). [Watch the video](https://www.youtube.com/watch?v=MMsQVl-r-z4)','video'),
 ('https://analognowhere.com/_/lagrhn','chessboard','![pic](https://analognowhere.com/_/lagrhn/lagrhn.png)','image'),
 ('https://bookofshapes.com/patterns/hatch_cells','Hatch Cells','A grid of hatched cells whose lines meet at the sides.','image'),
 ('https://www.x-cmd.com/blog/261023','x-cmd v0.10.13 Released','Adds a new subcommand and improvements.','press_release'),
 ('https://chuks.org/blog/chuks-v030','Chuks v0.3.0: A Step to 1.0','Chuks 0.3.0 is out. Install or update this stable release.','press_release'),
 ('https://investors.dexcom.com/news/news-details/2026/q3/default.aspx','Dexcom Reports Third Quarter 2026 Financial Results','','earnings_report'),
 ('https://jobs.ashbyhq.com/zeit-ai/92c655b7-3369-4a8d-8bff-07c53beda593','Product Engineer','Build agent workflows end to end.','job'),
 ('https://gallery.selfboot.cn/en/games/2048','Free 2048 Game Online','Play the classic 2048 game online. Start playing now and get to the 2048 tile to win.','game'),
 ('https://samwho.dev/big-o','Big O','A visual introduction to big O notation. It describes the performance of a function.','technical_documentation'),
])
def test_corpus_derived_observable_representations(url,title,body,kind):
    assert decision(url,title=title,content=body).kind==kind


@pytest.mark.parametrize('url,title,body',[
 ('https://www.x-cmd.com/blog/gantt','AI-generated Gantt charts','A tutorial about turning task breakdowns into Markdown charts.'),
 ('https://chuks.org/blog/loops','Loop Engineering in Chuks','We explore the reasoning behind this design choice.'),
 ('https://www.x-cmd.com.evil.org/blog/1','x-cmd v0.10.13 Released','Adds a new subcommand and improvements.'),
])
def test_issuer_prior_is_not_domain_wide_kind_or_substring(url,title,body):
    assert decision(url,title=title,content=body).kind=='blog'


def test_artwork_prior_does_not_invent_missing_image():
    assert decision('https://analognowhere.com/_/empty',title='Untitled').kind=='site'
    assert decision('https://bookofshapes.com/patterns',title='Patterns').kind=='site'


def test_episode_title_must_agree_with_reviewed_route_without_other_form_evidence():
    assert decision('http://relay.fm/radar/214',title='999: Different item',content='Unrelated text.').kind=='site'


def test_metadata_only_page_keeps_uncleaned_title_and_media(monkeypatch):
    import datacollectors.scrapers as scraper
    monkeypatch.setattr(scraper,'_parse_html_body',lambda *a: None)
    monkeypatch.setattr(scraper,'_parse_jsonld_body',lambda *a: None)
    out=scraper._parse_page('https://example.org/blog/talk','<html><head><title>Talk | Example Blog</title></head><body><main><video src="a.mp4"></video></main></body></html>')
    assert out['raw_document_title']=='Talk | Example Blog'
    assert out['extraction_status']=='metadata_only'
    assert 'primary_video' in out['page_features']


def test_rss_generic_homepage_is_not_automatically_publication():
    ctx=KindContext(origin='rss',feed_url='https://example.org/feed',policy=KindPolicy(mode='reporting'))
    assert decision('https://example.org/',title='Home',context=ctx).kind=='site'


def test_restore_context_does_not_inject_new_fields_into_old_archive():
    from types import SimpleNamespace
    from dataclasses import dataclass
    from datacollectors.content_kind.models import restore_context
    @dataclass
    class OldContext:
        origin: str='unknown'
        policy: KindPolicy=KindPolicy()
        source_rules: tuple=()
        audit_enabled: bool=False
    old=SimpleNamespace(__package__='datacollectors.content_kind',KindPolicy=KindPolicy,KindContext=OldContext)
    assert restore_context({'origin':'rss'},old).origin=='rss'


def test_observed_final_destination_can_establish_identity_but_canonical_cannot():
    ctx=KindContext(final_url='https://arxiv.org/abs/2501.00001')
    d=decision('https://short.example/abc',context=ctx)
    assert d.kind=='research_paper' and 'final_url' in d.evidence_fields
    assert decision('https://short.example/abc',context=KindContext(canonical_url=ctx.final_url)).kind=='site'
    assert decision('https://short.example/abc',context=KindContext(final_url='https://writer.substack.com/p/entry')).kind=='blog'


def test_incompatible_observed_document_destinations_abstain():
    assert decision('https://arxiv.org/abs/2501.00001',context=KindContext(final_url='https://www.courtlistener.com/opinion/123')).kind=='site'


def test_observed_final_reporting_destination_uses_scoped_policy():
    ctx=KindContext(origin='rss',feed_url='https://news.example/feed', final_url='https://news.example/reporting/item',
                    policy=KindPolicy(mode='mixed',hosts=('news.example',),news_paths=('/reporting',)))
    assert decision('https://short.example/abc',context=ctx,title='Reported event').kind=='news'
    assert decision('https://short.example/abc',context=replace(ctx,final_url=None,canonical_url=ctx.final_url),title='Reported event').kind=='blog'

@pytest.mark.parametrize('role',['listing','profile','utility','home'])
def test_episode_listings_do_not_gain_episode_kind(role):
    ctx=KindContext(origin='rss',feed_url='https://example.org/feed',page_role=role,
                    policy=KindPolicy(mode='non_news',kind_hint='podcast',hosts=('example.org',)),page_features=('primary_audio',))
    assert decision('https://example.org/podcasts',title='Podcast episode 3',content='Our podcast guest joins our conversation.',context=ctx).kind!='podcast'


def test_issuer_policy_cannot_classify_external_roundup_as_issuer_results():
    ctx=KindContext(origin='rss',feed_url='https://issuer.example/feed',policy=KindPolicy(mode='non_news',kind_hint='press_release',hosts=('issuer.example',)))
    d=decision('https://external.example/blog/roundup',title='Healthcare Q4 2025 Earnings Roundup',content='Financial results and revenue for the sector.',context=ctx)
    assert d.kind=='blog'
    assert not d.details['specialized_scores']['earnings_report']['gate_passed']


def test_trace_credits_only_strongest_signal_per_family():
    from datacollectors.content_kind.scoring import Scores
    s=Scores({'structure':4})
    s.add('generic_article','structure',3,('schema_types',))
    s.add('specific_article','structure',4,('schema_types',))
    t=s.trace()
    assert t['score']==4
    assert [r['contribution'] for r in t['signals']]==[0,4]
    assert t['signals'][0]['excluded_reason']=='correlated_family_cap'


def test_explicit_configuration_is_isolated_and_immutable():
    from dataclasses import FrozenInstanceError
    from datacollectors.content_kind import classify, DEFAULT_CONFIG, ScoreConfig
    bean={'url':'https://example.org/blog/entry','title':'An entry'}
    candidate=replace(DEFAULT_CONFIG,editorial_threshold=100)
    assert classify(bean,config=candidate)=='site'
    assert classify(bean)=='blog'
    assert DEFAULT_CONFIG.editorial_threshold==5
    with pytest.raises(FrozenInstanceError):
        candidate.editorial_threshold=4
    with pytest.raises(TypeError):
        candidate.family_caps['route']=100
