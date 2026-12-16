import asyncio
from dataclasses import replace
import json
from pathlib import Path

from datacollectors.content_kind.classifier import KindContext, apply_kind_decision
from datacollectors.content_kind.journal import KindEvidenceJournal, EVENTS_KEY, read_records
from factory.replay_content_kind import replay


def event(title='Request for Qualifications'):
    bean = {'title': title, 'url': 'https://example.org/notice/1', 'content': 'Submit responses through the portal. Scope of work follows.'}
    apply_kind_decision(bean, context=KindContext(audit_enabled=True))
    return bean[EVENTS_KEY][0]


def rows(root, folder):
    return [r for p in (root / folder).rglob('*.jsonl.gz') for r in read_records(p)]


def test_durable_snapshot_and_archived_replay(tmp_path):
    journal = KindEvidenceJournal(tmp_path, sample_rate=1, reserve_bytes=0)
    journal.start()
    e = event()
    asyncio.run(journal.append_batch([e]))
    # Mutating the input object after acknowledgement must not mutate the journal.
    e['decision']['kind'] = 'site'
    journal.close()
    record, = rows(tmp_path, 'records')
    assert record['decision']['kind'] is None  # CK-020: request form without independent identity abstains.
    assert not record['decision']['details'].get('subtype_tags')  # Subtypes are deferred.
    result, = list(replay(tmp_path))
    assert result['status'] == 'replayed', result
    assert not result['kind_changed']
    assert not result['subtype_tags_changed']


def test_sampling_and_explicit_incompleteness(tmp_path):
    journal = KindEvidenceJournal(tmp_path, sample_rate=0, reserve_bytes=0)
    asyncio.run(journal.append_batch([event('Ordinary page')]))
    journal.close()
    record, = rows(tmp_path, 'records')
    assert record['snapshot']['incomplete_reason'] == 'not_sampled'
    result, = list(replay(tmp_path))
    assert result['status'] == 'skipped'


def test_disk_budget_degrades_or_fails_required(tmp_path):
    import pytest
    journal = KindEvidenceJournal(tmp_path / 'optional', max_bytes=10, reserve_bytes=0)
    asyncio.run(journal.append_batch([event()]))
    journal.close()
    assert journal.dropped == 1
    journal = KindEvidenceJournal(tmp_path / 'required', max_bytes=10, reserve_bytes=0, required=True)
    with pytest.raises(OSError): asyncio.run(journal.append_batch([event()]))
    journal.close()


def test_recover_partial_tail_and_skip_live_writer(tmp_path):
    journal = KindEvidenceJournal(tmp_path, reserve_bytes=0)
    asyncio.run(journal.append_batch([event()]))
    # Another writer must not recover a live writer's open segment.
    other = KindEvidenceJournal(tmp_path, reserve_bytes=0)
    other.start()
    assert list(tmp_path.rglob('*.open.jsonl'))
    other.close()
    # Simulate process death: close raw descriptors without sealing or final manifest.
    for _, stream, _ in journal.handles.values(): stream.close()
    journal._process_lock.close()
    path = next((tmp_path / 'records').rglob('*.open.jsonl'))
    with open(path, 'ab') as stream: stream.write(b'{"partial":')
    recovered = KindEvidenceJournal(tmp_path, reserve_bytes=0)
    recovered.start(); recovered.close()
    assert list(tmp_path.rglob('*.quarantine'))
    assert len(rows(tmp_path, 'records')) == 1


def test_secret_url_cannot_be_claimed_replay_complete(tmp_path):
    bean = {'url': 'https://user:pass@example.org/notice?token=secret&id=123', 'title': 'Request for Information', 'content': 'Submit responses.'}
    apply_kind_decision(bean, context=KindContext(audit_enabled=True))
    journal = KindEvidenceJournal(tmp_path, sample_rate=1, reserve_bytes=0)
    asyncio.run(journal.append_batch(bean[EVENTS_KEY])); journal.close()
    record, = rows(tmp_path, 'records')
    assert not record['snapshot']['replay_complete']
    assert record['snapshot']['incomplete_reason'] == 'redacted'
    assert 'secret' not in json.dumps(record)


def test_rotation_expiry_and_tampered_snapshot(tmp_path):
    import os
    import time
    journal = KindEvidenceJournal(tmp_path, sample_rate=1, rotate_bytes=64, reserve_bytes=0)
    asyncio.run(journal.append_batch([event(), event()]))
    journal.close()
    assert len(list((tmp_path / 'records').rglob('*.jsonl.gz'))) == 2
    path = next((tmp_path / 'snapshots').rglob('*.jsonl.gz'))
    import gzip
    data = list(read_records(path))
    data[0]['inputs']['bean']['title'] = 'Tampered'
    with gzip.open(path, 'wt') as stream:
        for row in data: stream.write(json.dumps(row)+'\n')
    assert any(row.get('reason') == 'input_hash_mismatch' for row in replay(tmp_path))
    for path in (tmp_path / 'snapshots').rglob('*.jsonl.gz'):
        os.utime(path, (time.time()-8*86400, time.time()-8*86400))
    next_journal = KindEvidenceJournal(tmp_path, reserve_bytes=0)
    next_journal.start(); next_journal.close()
    assert not list((tmp_path / 'snapshots').rglob('*.jsonl.gz'))
    assert rows(tmp_path, 'records')


def test_time_rotation_and_async_close(tmp_path):
    async def run():
        journal = KindEvidenceJournal(tmp_path, rotate_seconds=.02, reserve_bytes=0)
        await journal.append_batch([event()])
        maintenance = asyncio.create_task(journal.maintain())
        await asyncio.sleep(.06)
        assert list((tmp_path / 'records').rglob('*.jsonl.gz'))
        maintenance.cancel()
        try: await maintenance
        except asyncio.CancelledError: pass
        await journal.aclose()
        assert journal.closed
    asyncio.run(run())


def test_evaluation_does_not_reward_abstaining_everywhere():
    from factory.evaluate_content_kind import evaluate
    fixtures = [{'fixture_id': 'a', 'expected_kind': 'procurement_notice', 'expected_subtype_tags': ['rfi'],
                 'input': {'bean': {'title': 'Request for Information', 'content': 'Submit responses.'}}}]
    result = evaluate(fixtures, predictions={'a': {'kind': 'site'}})
    assert result['specific_kind_coverage'] == 0
    assert result['kind_metrics']['procurement']['recall'] == 0
    assert result['kind_metrics']['procurement']['precision'] is None
    result = evaluate(fixtures)
    assert result['correct_kind'] == 0
    assert result['unknown_rate'] == 1
    assert result['subtype_metrics']['rfi']['correct'] == 0


def test_collector_records_excluded_and_scraped_events(tmp_path, monkeypatch):
    from unittest.mock import AsyncMock
    from workers.collectororch import Collector
    from utils.dates import now
    monkeypatch.setenv('KIND_AUDIT_MODE', 'local')
    journal = KindEvidenceJournal(tmp_path, sample_rate=1, reserve_bytes=0)
    collector = object.__new__(Collector)
    collector.kind_journal = journal
    collector.kind_rules = ()
    collector._cache_chatters = AsyncMock()
    collector._cache_publishers = AsyncMock()
    collector._cache_beans = AsyncMock()
    collector._queue_scrape = AsyncMock()
    bean = {'title': 'Daily horoscope for Aries', 'url': 'https://example.org/horoscope',
            'base_url': 'https://example.org', 'domain_name': 'example', 'collected': now(),
            'created': now(), 'content': 'Short', 'content_length': 1}
    async def run():
        await collector._triage([bean])
        await journal.aclose()
    asyncio.run(run())
    record, = rows(tmp_path, 'records')
    assert record['decision']['kind'] == 'horoscope'
    assert all(not call.args[0] for call in collector._cache_beans.call_args_list)
    assert '_kind_events' not in bean


def test_collector_stops_producers_before_journal_close(tmp_path):
    from workers.collectororch import Collector
    class Resource:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
    collector = object.__new__(Collector)
    for name in ('rss_collector','govinfo_collector','reddit_collector','hn_collector','sec_filing_collector','webscraper','cache'):
        setattr(collector, name, Resource())
    collector.kind_rules = ()
    collector.kind_journal = KindEvidenceJournal(tmp_path, reserve_bytes=0)
    stopped = []
    async def failed(sources):
        await asyncio.sleep(.02)
        raise RuntimeError('producer failed')
    async def sibling():
        try: await asyncio.sleep(60)
        finally:
            assert not collector.kind_journal.closed
            stopped.append(True)
    collector._run_collectors = failed
    collector._run_raw_processing = sibling
    import pytest
    with pytest.raises(ExceptionGroup): asyncio.run(collector.run({}))
    assert stopped and collector.kind_journal.closed


def test_default_evidence_directory_selection(monkeypatch):
    monkeypatch.setenv('KIND_AUDIT_MODE', 'local')
    monkeypatch.delenv('KIND_AUDIT_DIR', raising=False)
    journal = KindEvidenceJournal.from_env()
    assert journal.directory == Path('.cache/collector')
    journal.close()


def test_tiny_sample_cannot_establish_precision_gate():
    from datacollectors.content_kind.metrics import wilson
    assert wilson(1, 1)[0] < .98
    assert wilson(0, 0) is None
    assert wilson(1000, 1000)[0] > .98


def test_calibration_notes_handle_unestimated_split_metrics():
    from factory.calibrate_content_kind import decision_notes
    empty={'rows':0,'publisher_groups':0,
           'baseline':{'accuracy':None,'specific_precision':None},
           'candidate':{'accuracy':None,'specific_precision':None}}
    report={'splits':{'train':empty,'validation':empty,'test':empty}}
    assert 'not estimable' in '\n'.join(decision_notes(report))
