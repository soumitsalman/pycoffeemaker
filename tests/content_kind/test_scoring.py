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
    assert d.details['clause'] == 'CK-020'
    assert d.status=='accepted'
    assert d.score>=8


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
    assert decision(url).kind is None


def test_social_redirect_login_and_external_embedding():
    ctx = KindContext(original_url='https://x.com/example/status/123', final_url='https://x.com/login')
    assert decision('https://x.com/login', context=ctx).kind == 'post'
    assert decision(content='Read https://x.com/example/status/123').kind is None
    assert decision(context=KindContext(canonical_url='https://x.com/example/status/123')).kind is None


@pytest.mark.parametrize('path', ['/blog/entry','/post/entry','/posts/entry','/journal/entry','/articles/entry','/notes/entry','/news/entry','/2019/05/18/entry'])
def test_editorial_routes(path):
    ctx=KindContext(schema_types=('Article',))
    assert decision('https://example.org'+path,context=ctx).kind is None


def test_no_schema_rss_and_route_caps():
    from datacollectors.content_kind.registry import load_kind_rules
    ctx=KindContext(origin='rss',feed_url='https://writer.substack.com/feed',
        source_rules=load_kind_rules('factory/content_kind_sources.yaml'),feed_title='Example newsletter')
    d=decision('https://writer.substack.com/blog/entry',context=ctx)
    assert d.kind is None and d.candidate_kind=='blog'
    assert d.score==4  # source 2 + generic route 2; no document form


@pytest.mark.parametrize('path',['/2019/13/18/entry','/2019/02/30/entry','/2019/05/18/','/blog/','/news/','/p/item'])
def test_ambiguous_and_invalid_routes(path):
    assert decision('https://example.org'+path).kind is None


def test_raw_identity_survives_cleanup_and_reclassification():
    bean={'url':'https://rafelangston.com/','title':"Stories | Rafe's Blog", 'site_name':"Rafe's Blog",'language':'en',
          'content':'Stories and TTRPG stuff.', KIND_CONTEXT_KEY:KindContext(page_role='home',page_features=('dated_listing',))}
    cleanup_item(bean)
    assert bean[KIND_CONTEXT_KEY].raw_title=="Stories | Rafe's Blog"
    apply_kind_decision(bean,context=bean[KIND_CONTEXT_KEY])
    assert bean['kind'] is None
    assert bean[KIND_CONTEXT_KEY].raw_site_name=="Rafe's Blog"
    assert bean[KIND_DECISION_KEY].status=='unknown'


def test_evidence_does_not_consume_labels_or_saved_rationales():
    a={'url':'https://example.org/blog/a','title':'My entry'}
    b={**a,'kind':'job','kind_rationale':'This is a role in a company.'}
    assert guess_content_type(a,explain=True)==guess_content_type(b,explain=True)


def test_serializable_deterministic_trace():
    from dataclasses import asdict
    bean={'url':'https://example.org/blog/entry','title':'A tutorial','content':'In this article I explain a tutorial. '*5}
    ctx=KindContext(policy=KindPolicy(mode='non_news',kind_hint='blog'))
    first=guess_content_type(bean,context=ctx,explain=True)
    assert first==guess_content_type(bean,context=ctx,explain=True)
    assert json.loads(json.dumps(asdict(first)))['score']==8


def test_primary_schema_media_does_not_bind_sidebar():
    from datacollectors.scrapers import _extract_page_kind_evidence
    html='''<main><h1>A product</h1><p>A product for customers.</p></main>
    <script type="application/ld+json">{"@type":"WebPage","url":"https://example.org/p", "mainEntity":{"@type":"Product","name":"A product"}}</script>
    <aside><script type="application/ld+json">{"@type":"VideoObject","name":"A recommendation"}</script><video src="other.mp4"></video></aside>'''
    ev=_extract_page_kind_evidence('https://example.org/p',html)
    assert 'VideoObject' not in ev['schema_types']
    assert 'primary_video' not in ev['page_features']


def test_specific_native_conflict_abstains():
    d=decision('https://arxiv.org/abs/2501.00001',context=KindContext(original_url='https://x.com/a/status/123'))
    assert d.kind is None and d.status=='conflict'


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
    assert d.kind=='research' and 'final_url' in d.evidence_fields
    assert decision('https://short.example/abc',context=KindContext(canonical_url=ctx.final_url)).kind is None
    assert decision('https://short.example/abc',context=KindContext(final_url='https://writer.substack.com/p/entry')).kind is None


def test_incompatible_observed_document_destinations_abstain():
    assert decision('https://arxiv.org/abs/2501.00001',context=KindContext(final_url='https://www.courtlistener.com/opinion/123')).kind is None


def test_trace_credits_only_strongest_signal_per_family():
    from datacollectors.content_kind.scoring import candidate_trace
    trace=candidate_trace({'signals':[{'family':'source','raw_points':2,'fields':['site_name'],'signal_id':'a'},
        {'family':'source','raw_points':2,'fields':['rss_feed'],'signal_id':'b'}]})
    assert trace['score']==2
    assert [s['contribution'] for s in trace['signals']]==[2,0]


def test_explicit_configuration_is_isolated_and_immutable():
    from dataclasses import FrozenInstanceError
    from datacollectors.content_kind.models import DEFAULT_CONFIG
    candidate=replace(DEFAULT_CONFIG,min_score=100)
    bean={'url':'https://pypi.org/project/requests/'}
    assert guess_content_type(bean)=='repository'
    assert guess_content_type(bean,config=candidate) is None
    assert DEFAULT_CONFIG.min_score==8
    with pytest.raises(FrozenInstanceError): candidate.min_score=4


def test_publisher_description_is_source_evidence_not_item_prose():
    from datacollectors.content_kind.registry import SourceRule
    from datacollectors.content_kind.scoring import features
    bean = {'url': 'https://example.org/item', 'title': 'An item', 'language': 'en',
            'description': 'An independent blog. In this article I explain a tutorial.'}
    context = KindContext()
    observed = features(bean, context)
    assert bean['description'] in observed['publisher']
    assert observed['body'] == ''
    assert 'tutorial' not in observed['text']
    rule = SourceRule(id='publisher_blog', kind='blog',
                      match={'description_regex': r'\bindependent blog\b'})
    assert rule.evidence(bean, context) == ('description',)
    cleanup_item(bean, preserve_kind_context=True)
    assert bean[KIND_CONTEXT_KEY].raw_description == bean['description']
    assert rule.evidence({'url': bean['url']}, bean[KIND_CONTEXT_KEY]) == ('description',)
