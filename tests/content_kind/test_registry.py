"""CK-013: corpus-backed route identities exclude indexes and unrelated hosts."""
import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from datacollectors.content_kind.registry import load_kind_rules
from datacollectors.content_kind.classifier import KindContext,guess_content_type

ROOT=Path(__file__).resolve().parents[2]

@pytest.fixture
def rules():
    return load_kind_rules(ROOT/'factory/content_kind_sources.yaml')

@pytest.mark.parametrize('url,kind',[
    ('http://relay.fm/radar/332','podcast'),
    ('https://relay.fm/radar/1/','podcast'),
    ('https://se-radio.net/2026/12/se-radio-749-a-guest','podcast'),
    ('https://se-radio.net/2023/01/episode-547-a-guest/','podcast'),
    ('https://se-radio.net/se-radio-565-a-guest','podcast'),
    ('https://bookofshapes.com/patterns/hatch_cells','image'),
])
def test_imported_routes_resolve_with_sparse_metadata(rules,url,kind):
    d=guess_content_type({'url':url},context=KindContext(source_rules=rules),explain=True)
    assert d.kind==kind
    assert d.rule_id.startswith('source_rule:')

@pytest.mark.parametrize('url',[
    'https://relay.fm/','https://relay.fm/radar','https://relay.fm/radar/',
    'https://relay.fm/radar/archive','https://relay.fm/radar/332/comments',
    'https://relay.fm/other-show/332','https://relay.fm.evil.org/radar/332',
    'https://se-radio.net/','https://se-radio.net/2026/12/',
    'https://se-radio.net/2026/13/se-radio-1-test',
    'https://se-radio.net/se-radio-about','https://se-radio.net/category/podcast',
    'https://se-radio.net/2026/12/se-radio-749-test/comments',
    'https://not-se-radio.net/2026/12/se-radio-749-test',
    'https://bookofshapes.com/patterns','https://bookofshapes.com/patterns/',
    'https://bookofshapes.com/patterns/item/more','https://bookofshapes.com/patterns-fake/item',
    'https://bookofshapes.com.evil.org/patterns/item',
    'https://example.org/?next=https://relay.fm/radar/332',
])
def test_imported_rules_do_not_match_indexes_or_lookalikes(rules,url):
    assert not any(rule.matches(url,'unknown') for rule in rules)


def test_all_supporting_saved_items_match_their_imported_kind(rules):
    rows=json.loads((ROOT/'examples/classified-items.json').read_text())
    hosts={'relay.fm','se-radio.net','bookofshapes.com'}
    supporting=[r for r in rows if urlsplit(r['url']).hostname in hosts]
    assert supporting
    for row in supporting:
        matches=[rule for rule in rules if rule.matches(row['url'],'unknown')]
        assert matches and {rule.kind for rule in matches}=={row['kind']},row['url']


def test_scored_platform_prior_and_registry_assignment_have_different_contracts(rules):
    # CK-013/018: priors require form; reviewed detail routes can resolve sparse inputs.
    sparse={'url':'http://relay.fm/radar/332'}
    assert guess_content_type(sparse)=='site'
    assert guess_content_type(sparse,context=KindContext(source_rules=rules))=='podcast'
    # A flat caller can use title agreement without requiring a registry file read.
    assert guess_content_type({**sparse,'title':'332: A conversation'})=='podcast'
