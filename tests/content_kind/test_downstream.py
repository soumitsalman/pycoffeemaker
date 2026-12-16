from dataclasses import replace
from unittest.mock import AsyncMock
import asyncio
import pytest

from datacollectors.content_kind.classifier import KindContext, apply_kind_decision
from datacollectors.scrapers import _extract_page_kind_evidence
from pybeansack.models import Bean
from utils.dates import now


@pytest.mark.parametrize('label', ['Request for Information','Request for Quotation','Request for Qualifications','Request for Proposals'])
def test_procurement_storage_keeps_subtypes_deferred(label):
    from datacollectors.content_kind.registry import SourceRule
    rule=SourceRule('reviewed',kind='procurement',behavior='force',match={'hosts':['example.org']})
    item={'url':'https://example.org/notice','title':label,'content':'Submit responses through the portal.',
          'created':now(),'collected':now(),'tags':['topic']}
    apply_kind_decision(item,context=KindContext(source_rules=(rule,)))
    stored=Bean(**{k:v for k,v in item.items() if not k.startswith('_')}).model_dump(mode='json')
    assert stored['kind']=='procurement'
    assert 'tags' not in stored
    assert item['tags']==['topic']


def test_misleading_hidden_schema_is_not_detail_evidence():
    html = '''<html><body><h1>Product catalog</h1><script type="application/ld+json">{"@type":"JobPosting","title":"Engineering position","url":"https://example.org/catalog"}</script></body></html>'''
    result = _extract_page_kind_evidence('https://example.org/catalog', html)
    assert result['schema_types'] == ()
    assert result['page_role'] != 'detail'


def test_visible_bound_nested_schema():
    html = '''<html><body><h1>Engineering position</h1><p>Submit your application for this position.</p><script type="application/ld+json">{"@type":"WebPage","url":"https://example.org/job","mainEntity":{"@type":"JobPosting","title":"Engineering position"}}</script></body></html>'''
    result = _extract_page_kind_evidence('https://example.org/job', html)
    assert 'JobPosting' in result['schema_types']
    assert result['page_role'] == 'detail'


def test_product_main_entity_prevents_related_job_type():
    html = '''<html><body><h1>Widget</h1><script type="application/ld+json">{"@type":"WebPage","url":"https://example.org/widget","mainEntity":{"@type":"Product","name":"Widget"},"relatedLink":{"@type":"JobPosting","title":"Engineer"}}</script></body></html>'''
    from datacollectors.scrapers import _extract_jsonld_kind_evidence
    assert _extract_jsonld_kind_evidence(html, 'https://example.org/widget')['schema_types'] == ()
