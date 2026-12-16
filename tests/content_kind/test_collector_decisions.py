"""CK-020 acceptance, source authority, provenance and null-kind regressions."""
import json
from dataclasses import replace,asdict
from pathlib import Path
from types import SimpleNamespace
import pytest
import yaml
from datacollectors.content_kind import classify,apply_kind_decision,KindContext,ScoreConfig
from datacollectors.content_kind.registry import load_kind_rules,normalize_url

RULES=load_kind_rules(Path(__file__).resolve().parents[2]/'factory/content_kind_sources.yaml')

def registry(tmp_path, rules=None, patterns=None):
    p=tmp_path/'rules.yaml';p.write_text(yaml.safe_dump({'version':2,'rules':rules or [],'patterns':patterns or []}))
    return load_kind_rules(p)

def force(id='forced',kind='news',**match):
    return {'id':id,'force':kind,'match':match,'reviewed_on':'2026-12-15','rationale':'fixture review'}

def test_unknown_vs_positive_site():
    assert classify({'url':'https://example.org/mystery','title':'Something'}) is None
    d=classify({'url':'https://example.org/about','title':'About us'},explain=True)
    assert (d.kind,d.status,d.score)==('site','accepted',8)
    assert classify({'url':'https://example.org/'}) is None


def test_force_bypasses_score_and_positive_site(tmp_path):
    rules=registry(tmp_path,[force(hosts=['example.org'])])
    d=classify({'url':'https://example.org/about','title':'About us'},context=KindContext(source_rules=rules),config=ScoreConfig(min_score=100),explain=True)
    assert (d.kind,d.status)==('news','forced')
    assert any(c['kind']=='site' for c in d.details['candidates'])


def test_tied_forces_and_specificity(tmp_path):
    rules=registry(tmp_path,[force('a',hosts=['example.org']),force('b','blog',hosts=['example.org'])])
    d=classify({'url':'https://example.org/a'},context=KindContext(source_rules=rules),explain=True)
    assert d.kind is None and d.status=='conflict'
    rules=registry(tmp_path,[force('a',hosts=['example.org']),force('b','blog',hosts=['example.org'],path_prefix='/blog')])
    assert classify({'url':'https://example.org/blog/a'},context=KindContext(source_rules=rules))=='blog'


def test_feed_force_requires_ingestion_preserves_queries(tmp_path):
    rules=registry(tmp_path,[force(rss_feeds=['https://EXAMPLE.org:443/feed?kind=news#anchor'])])
    bean={'url':'https://elsewhere.org/a','rss_feed':'https://example.org/feed?kind=news'}
    assert classify(bean,context=KindContext(source_rules=rules)) is None
    ctx=KindContext(origin='rss',feed_url='https://example.org/feed?kind=news',source_rules=rules)
    assert classify(bean,context=ctx)=='news'
    assert classify(bean,context=replace(ctx,feed_url='https://example.org/feed?kind=blog')) is None
    assert normalize_url('https://EXAMPLE.org:443/feed?q=x#frag')=='https://example.org/feed?q=x'


def test_source_pattern_feed_and_caps(tmp_path):
    patterns=[{'id':str(i),'kind':'blog','fields':['url','rss_feed','site_name'],'text_regex':'blog','points':2,'family':'source'} for i in range(3)]
    rules=registry(tmp_path,patterns=patterns)
    ctx=KindContext(origin='rss',feed_url='https://example.org/blog/feed',source_rules=rules)
    d=classify({'url':'https://example.org/blog/a','title':'A tutorial','content':'In this article we explain a tutorial. '*10},context=ctx,explain=True)
    assert d.kind=='blog' and d.score==8
    row=next(c for c in d.details['candidates'] if c['kind']=='blog')
    assert row['families']['source']==2
    assert sum(s['contribution'] for s in row['signals'] if s['family']=='source')==2


def test_defaults_never_force_and_stale_kind_cleared():
    item={'url':'https://example.org/mystery','title':'Something','kind':'news'}
    apply_kind_decision(item,context=KindContext(default_kind='news'))
    assert item['kind'] is None
    assert item['_kind_decision'].candidate_kind=='news'


@pytest.mark.parametrize('url',['https://pypi.org/project/requests/','https://github.com/psf/requests'])
def test_repository_detail_and_threshold(url):
    assert classify({'url':url},context=KindContext(source_rules=RULES))=='repository'
    d=classify({'url':url},config=ScoreConfig(min_score=100),explain=True)
    assert d.kind is None and d.candidate_kind=='repository'


@pytest.mark.parametrize('url',['https://github.com/psf','https://github.com/psf/requests/issues/1','https://pypi.org/help/','https://github.com.example.org/psf/requests'])
def test_repository_negative(url):
    assert classify({'url':url},context=KindContext(source_rules=RULES)) is None


def test_unknown_item_survives_split_and_json():
    from workers.collectororch import Collector,validate_bean_item,is_bean_storable
    bean={'url':'https://example.org/a','base_url':'https://example.org','title':'Title','created':'2026-12-15','collected':'2026-12-15','kind':None,'content_length':10000,'content':'text '*1000}
    assert validate_bean_item(bean)
    result,_,_=Collector._split_item(SimpleNamespace(),bean)
    assert result['kind'] is None and is_bean_storable(result)
    assert json.loads(json.dumps(result))['kind'] is None


def test_env_validation(monkeypatch):
    monkeypatch.setenv('CONTENT_KIND_MIN_SCORE','12');monkeypatch.setenv('CONTENT_KIND_MIN_MARGIN','4')
    assert ScoreConfig.from_env().min_score==12
    monkeypatch.setenv('CONTENT_KIND_MIN_SCORE','-1')
    with pytest.raises(ValueError): ScoreConfig.from_env()


def test_reclassification_after_more_content():
    ctx=KindContext(origin='rss',feed_url='https://example.org/blog/feed',source_rules=RULES)
    item={'url':'https://example.org/blog/a','title':'Tutorial'}
    apply_kind_decision(item,context=ctx);assert item['kind'] is None
    item['content']='In this article we explain a tutorial. '*10
    apply_kind_decision(item,context=ctx);assert item['kind']=='blog'


def test_registry_rejects_unsafe_configuration(tmp_path):
    with pytest.raises(ValueError): registry(tmp_path,[force(site_names=['BBC'])])
    with pytest.raises(ValueError): registry(tmp_path,[{'id':'invalid','hint':'course','match':{'hosts':['example.org']}}])

@pytest.mark.parametrize('title,expected', [('Wordle answers today','game'),('Daily horoscope for Aries','horoscope'),('Powerball winning numbers','game')])
def test_recurring_patterns_keep_identity_and_native_precedence(title,expected):
    bean={'url':'https://example.org/item','title':title}
    assert classify(bean)==expected
    assert classify(bean,context=KindContext(origin='reddit',is_self_post=True))=='post'
    assert classify(bean,context=KindContext(origin='sec_edgar'))=='sec_filing'


def test_official_detail_vs_collection():
    assert classify({'url':'https://www.sec.gov/Archives/edgar/data/123/0000123456/a10k.htm'})=='sec_filing'
    assert classify({'url':'https://www.sec.gov/Archives/edgar/'}) is None
    assert classify({'url':'https://arxiv.org/abs/2401.12345'})=='research'


def test_source_hint_cannot_create_document_form():
    from datacollectors.content_kind.models import KindPolicy
    ctx=KindContext(origin='rss',feed_url='https://issuer.org/feed',policy=KindPolicy(mode='non_news',kind_hint='financial_report'))
    assert classify({'url':'https://issuer.org/news/hello','title':'Welcome'},context=ctx) is None


def test_unknown_journal_reproduces(tmp_path):
    import asyncio
    from datacollectors.content_kind.journal import KindEvidenceJournal,EVENTS_KEY
    from factory.replay_content_kind import replay
    bean={'url':'https://example.org/unknown','title':'Nothing definitive'}
    ctx=KindContext(audit_enabled=True,source_rules=RULES,acceptance_min_score=12)
    apply_kind_decision(bean,context=ctx)
    journal=KindEvidenceJournal(tmp_path,sample_rate=1,reserve_bytes=0)
    asyncio.run(journal.append_batch(bean[EVENTS_KEY]));journal.close()
    row,=list(replay(tmp_path))
    assert row['status']=='replayed',row
    assert row['new']['kind'] is None and row['new']['status']=='unknown'


def test_optional_source_tags_preserved():
    item={'url':'https://example.org/a','title':'Unclear','tags':['rfi','blog','other']}
    apply_kind_decision(item,context=KindContext())
    assert item['kind'] is None and item['tags']==['rfi','blog','other']


def test_tie_is_unknown_even_with_zero_configured_margin(tmp_path):
    rules=registry(tmp_path,[{'id':'blog','hint':'blog','match':{'hosts':['example.org']}},
                            {'id':'news','hint':'news','match':{'hosts':['example.org']}}])
    item={'url':'https://example.org/articles/update','title':'A tutorial analysis',
          'content':'In this article I explain a tutorial. The company announced today according to officials who said more changes are planned. '*3}
    d=classify(item,context=KindContext(source_rules=rules),config=ScoreConfig(min_margin=0),explain=True)
    assert d.kind is None and d.score==8 and d.runner_up_score==8


def test_malformed_or_credential_urls_do_not_gain_official_identity():
    for url in ['https://user:pass@sec.gov/Archives/edgar/data/1/123/file.htm',
                'https://sec.gov:invalid/Archives/edgar/data/1/123/file.htm']:
        assert classify({'url':url}) is None


def test_rss_builder_carries_loaded_config_into_scraping(monkeypatch):
    import feedparser
    from datacollectors.apicollectors import RSSFeedCollector
    from datacollectors.scrapers import AsyncWebScraper
    from utils.dates import now
    monkeypatch.setattr('ftlangdetect.detect',lambda **kw:{'lang':'en'})
    feed=feedparser.FeedParserDict(feed={'title':'Example Blog','language':'en','link':'https://example.org'},
        entries=[feedparser.FeedParserDict(title='A tutorial',link='https://example.org/blog/entry',
                   summary='In this article I explain a tutorial. '*10)])
    items=RSSFeedCollector._extract_default_rss_entries(feed,'https://example.org/blog/feed','https://example.org',None,
        kind_options={'source_rules':RULES,'acceptance_min_score':100,'acceptance_min_margin':3})
    item,=items
    assert item['kind'] is None
    assert item['_kind_context'].acceptance_min_score==100
    updated=AsyncWebScraper._prep_page_result(None,item,{'content':'In this article I explain a tutorial. '*50,'meta_title':'A tutorial'})
    assert updated['kind'] is None
    assert updated['_kind_context'].source_rules==RULES
    assert updated['_kind_decision'].details['thresholds']['min_score']==100


def test_host_and_name_conditions_are_conjunctive(tmp_path):
    rules=registry(tmp_path,[force(hosts=['example.org'],site_names=['Daily News'])])
    assert classify({'url':'https://other.org/a','site_name':'Daily News'},context=KindContext(source_rules=rules)) is None
    assert classify({'url':'https://example.org/a','site_name':'Other'},context=KindContext(source_rules=rules)) is None
    assert classify({'url':'https://example.org/a','site_name':'Daily News'},context=KindContext(source_rules=rules))=='news'


def test_feed_patterns_do_not_trust_discovered_feed_links():
    bean={'url':'https://example.org/a','rss_feed':'https://example.org/press-releases/feed'}
    raw=classify(bean,context=KindContext(source_rules=RULES),explain=True)
    actual=classify(bean,context=KindContext(origin='rss',feed_url=bean['rss_feed'],source_rules=RULES),explain=True)
    assert raw.candidate_kind is None
    assert actual.candidate_kind=='announcement' and actual.kind is None


def test_registry_encoded_paths_and_explicit_subdomains(tmp_path):
    rules=registry(tmp_path,[force(hosts=['example.org'],include_subdomains=True,path_prefix='/docs')])
    assert classify({'url':'https://docs.example.org/%64ocs/api'},context=KindContext(source_rules=rules))=='news'
    assert classify({'url':'https://example.org.evil/%64ocs/api'},context=KindContext(source_rules=rules)) is None
    assert classify({'url':'https://docs.example.org/docs-fake/api'},context=KindContext(source_rules=rules)) is None


def test_real_cache_codec_and_multi_state_merge_preserve_unknown():
    from processingcache.pgcache import _create_rows,deserialize_data_rows
    from processingcache.base import encode_data
    item={'url':'https://example.org/a','title':'Unresolved','kind':None}
    row,=_create_rows('url','collected',[item])
    assert deserialize_data_rows([row[3]])==[item]
    merged,=deserialize_data_rows([[row[3],encode_data({'url':item['url'],'summary':'Additional fields'})]])
    assert merged['kind'] is None
    for blobs in ([row[3],encode_data({'kind':'news'})],[encode_data({'kind':'news'}),row[3]]):
        merged,=deserialize_data_rows([blobs])
        assert merged['kind']=='news'


def test_native_builders_use_same_loaded_threshold(monkeypatch):
    from datacollectors.apicollectors import _build_hackernews_item,_build_reddit_json_item,SECFilingCollector
    from types import SimpleNamespace
    import feedparser
    monkeypatch.setattr('ftlangdetect.detect',lambda **kw:{'lang':'en'})
    options={'source_rules':RULES,'acceptance_min_score':100,'acceptance_min_margin':3}
    hn=_build_hackernews_item({'id':1,'time':0,'type':'job','title':'Engineer'},'blog',kind_options=options)
    reddit=_build_reddit_json_item({'created_utc':0,'is_self':True,'permalink':'/r/example/comments/123/item','title':'A post','selftext':'Hello','author':'a'},'example','news',kind_options=options)
    feed=feedparser.FeedParserDict(feed={'title':'SEC filings','language':'en'})
    entry=feedparser.FeedParserDict(link='https://www.sec.gov/Archives/edgar/data/1/123/file.htm',title='10-K')
    sec=SECFilingCollector._build_filing_item(SimpleNamespace(kind_options=options),entry,feed,'https://sec.gov/feed','https://sec.gov','Filing body','10-K','123')
    for item in (hn,reddit,sec):
        assert item['kind'] is None
        assert item['_kind_context'].acceptance_min_score==100
        assert item['_kind_context'].source_rules==RULES


def test_journal_matches_resolve_feed_and_raw_publication_fields():
    from datacollectors.content_kind.journal import EVENTS_KEY
    item={'url':'https://example.org/a','title':'Unclear'}
    rule=__import__('datacollectors.content_kind.registry',fromlist=['SourceRule']).SourceRule(
        'feed',kind='news',behavior='force',match={'rss_feeds':['https://example.org/feed']})
    apply_kind_decision(item,context=KindContext(origin='rss',feed_url='https://example.org/feed',source_rules=(rule,),audit_enabled=True))
    event=item[EVENTS_KEY][0]
    assert {'field':'rss_feed','value':'https://example.org/feed'} in event['matches']


def test_issuer_earnings_keep_specific_kind_under_release_route():
    from datacollectors.content_kind import KindPolicy
    ctx=KindContext(origin='rss',feed_url='https://issuer.org/press/feed',policy=KindPolicy(mode='non_news',kind_hint='announcement'))
    item={'url':'https://issuer.org/press-releases/q2-results','title':'Acme Reports Second Quarter 2026 Earnings Results',
          'content':'Press release: Acme announces our results for the quarter. Revenue and net income increased. Investor relations contact details follow. '*3}
    d=classify(item,context=ctx,explain=True)
    assert d.kind=='financial_report' and d.status=='accepted' and d.score==8
    assert classify(item,context=ctx,config=ScoreConfig(min_score=9)) is None
