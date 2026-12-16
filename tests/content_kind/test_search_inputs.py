import json
import pytest
from datacollectors.content_kind.classifier import guess_content_type, KindContext, KindPolicy
from datacollectors.scrapers import _extract_jsonld_kind_evidence, _url_corresponds

@pytest.mark.parametrize('url', ['https://arxiv.org/html/2401.00001v1', 'https://arxiv.org/abs/hep-th/9901001'])
def test_arxiv_formats(url):
    assert guess_content_type({'url': url}) == 'research'

@pytest.mark.parametrize('schema,kind', [('ScholarlyArticle','research'),('TechArticle','documentation'),('APIReference','documentation'),('JobPosting','job')])
def test_page_bound_schema(schema,kind):
    node = {'@type': 'WebPage', 'url': 'https://example.org/detail', 'mainEntity': {'@type': schema, '@id': '#main', 'headline': 'Example'}}
    html = '<script type="application/ld+json">'+json.dumps(node)+'</script>'
    evidence = _extract_jsonld_kind_evidence(html, 'https://example.org/detail')
    assert schema in evidence['schema_types']
    ctx = KindContext(schema_types=evidence['schema_types'], page_role='detail')
    assert guess_content_type({'url':'https://example.org/detail','title':'Example'}, context=ctx) is None  # Bound schema alone supplies no independent form.


def test_path_case_and_unknown_or_listing():
    assert not _url_corresponds('https://example.org/Doc', 'https://example.org/doc')
    assert guess_content_type({'url':'https://example.org/product','tags':['guide','review']}) is None
    assert guess_content_type({'url':'https://example.org/podcasts'}, context=KindContext(page_role='listing')) is None
    assert guess_content_type({'url':'https://example.org/'}, context=KindContext(feed_url='https://example.org/rss',policy=KindPolicy(mode='reporting'))) is None


def test_registry_is_exact_scoped_and_conflicts(tmp_path):
    from datacollectors.content_kind.registry import load_kind_rules
    path = tmp_path / 'rules.yaml'
    path.write_text('''rules:
  - id: docs
    hosts: [example.org]
    kind: documentation
    path_prefix: /reference
    require: [detail_page]
''')
    rules = load_kind_rules(path)
    ctx = KindContext(page_role='detail', source_rules=rules)
    assert guess_content_type({'url':'https://example.org/reference/api'},context=ctx) is None
    assert guess_content_type({'url':'https://example.org/reference/api','content':'API reference: function parameters and return values. Example syntax. ' * 3},context=ctx)=='documentation'
    for url in ['https://example.org/reference-fake/api', 'https://example.org.evil/reference/api']:
        assert guess_content_type({'url':url},context=ctx) is None
    assert guess_content_type({'url':'https://example.org/reference'},context=KindContext(page_role='listing',source_rules=rules)) is None


def test_scoped_default_survives_reclassification():
    from datacollectors.content_kind.classifier import apply_kind_decision, KIND_CONTEXT_KEY
    bean = {'title': 'Unmarked editorial'}
    apply_kind_decision(bean, context=KindContext(), default_kind='blog')
    assert bean['kind'] is None
    apply_kind_decision(bean, context=bean[KIND_CONTEXT_KEY])
    assert bean['kind'] is None


def test_source_policy_needs_detail_identity_for_sitemap_pages():
    ctx = KindContext(origin='sitemap',feed_url='https://example.org/rss',policy=KindPolicy(mode='reporting'))
    assert guess_content_type({'url':'https://example.org/about','title':'About us','content':'About the publisher.'},context=ctx) == 'site'
    from dataclasses import replace
    assert guess_content_type({'url':'https://example.org/story','title':'A report'},context=replace(ctx,page_role='detail')) is None


def test_citation_metadata_requires_paper_identity_and_title_agreement():
    from dataclasses import replace
    ctx = KindContext(citations=(('citation_title','A study'),('citation_author','Ada'),('citation_publication_date','2026'),('citation_doi','10.1234/book')))
    bean = {'title':'A study','content':'A useful book chapter.'}
    assert guess_content_type(bean,context=ctx) is None
    ctx = replace(ctx,citations=ctx.citations+(('citation_journal_title','Journal of Studies'),))
    assert guess_content_type(bean,context=ctx) is None
    assert guess_content_type({'title':'Unrelated catalog','content':'Various books.'},context=ctx) is None


def test_legacy_pdf_and_exact_evidence_fields():
    assert guess_content_type({'url':'https://arxiv.org/pdf/hep-th/9901001v2.pdf'}) == 'research'
    decision = guess_content_type({'url':'https://example.org/article','summary':'Editorial argument'},context=KindContext(article_sections=('opinion',)),explain=True)
    assert decision.kind is None
    assert decision.status=='unknown'
