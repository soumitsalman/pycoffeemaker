import pytest
from datacollectors.content_kind.classifier import KindContext, apply_kind_decision, guess_content_type
from datacollectors.content_kind.procurement import procurement_evidence

@pytest.mark.parametrize('title,tag,meaning', [
    ('Request for Proposals: road resurfacing', 'rfp', None),
    ('Request for Information: digital modernization', 'rfi', None),
    ('Request for Quotation: replacement equipment', 'rfq', 'quotation'),
    ('Request for Qualifications: engineering services', 'rfq', 'qualifications'),
    ('RFQ: engineering services', 'rfq', 'unknown'),
])
def test_request_documents(title, tag, meaning):
    bean = {'title': title, 'url': 'https://vendor-portal.example/notices/123',
            'content': 'Submit responses through the buyer portal. Scope of work and evaluation criteria follow.',
            'tags': ['infrastructure']}
    apply_kind_decision(bean, context=KindContext())
    assert bean['kind'] is None
    evidence=procurement_evidence(bean)
    assert evidence.is_document and tag in evidence.subtype_tags
    assert evidence.rfq_meaning == meaning
    assert tag not in bean['tags']
    assert 'infrastructure' in bean['tags']

@pytest.mark.parametrize('title,content', [
    ('What is an RFP?', 'Submit proposals using our templates.'),
    ('City issues RFP for services', 'Responses are due next week.'),
    ('Request a quote', 'Our sales team will respond.'),
    ('RFI: radio frequency interference', 'Submit your feedback.'),
    ('RFP template', 'Scope of work and submission instructions.'),
])
def test_mentions_are_not_notices(title, content):
    bean = {'title': title, 'content': content, 'url': 'https://example.org/article'}
    assert guess_content_type(bean) != 'procurement'


def test_current_rfi_beats_future_rfp_and_owned_tag_is_replaced():
    bean = {'title': 'Request for Information', 'content': 'Submit responses to help develop a future RFP.', 'tags': ['other']}
    apply_kind_decision(bean, context=KindContext())
    assert procurement_evidence(bean).subtype_tags == ('rfi',)
    assert bean['tags'] == ['other']
    bean['title'] = 'Request for Qualifications'
    apply_kind_decision(bean, context=KindContext())
    assert procurement_evidence(bean).subtype_tags == ('rfq',)
    assert bean['tags'] == ['other']
    bean['title'] = 'Request for Information / Request for Proposals'
    apply_kind_decision(bean, context=KindContext())
    assert bean['kind'] is None
    assert bean['tags'] == ['other']


def test_article_opening_mention_is_not_a_request_heading():
    bean = {'title': 'City transport plans advance', 'url': 'https://example.org/article',
            'content': 'The city issued RFP No: TRANS-123. Submit responses through the portal, officials said.'}
    assert guess_content_type(bean) != 'procurement'


def test_current_heading_rfi_beats_future_rfp():
    bean = {'title': 'Request for Information in preparation for a future Request for Proposals',
            'content': 'Submit responses through the portal.'}
    apply_kind_decision(bean, context=KindContext())
    assert bean['kind'] is None
    assert procurement_evidence(bean).subtype_tags == ('rfi',)
    assert not bean['tags']


def test_untrusted_source_subtype_label_is_not_emitted_as_verified():
    bean = {'title': 'What is an RFP?', 'tags': ['rfp', 'business']}
    apply_kind_decision(bean, context=KindContext())
    assert bean['kind'] is None
    assert bean['tags'] == ['rfp', 'business']  # Source tags remain hints, not verified subtype assignments.
    assert 'rfp' in bean['_kind_context'].rss_tags
