"""Local, bounded classification evidence. No remote transport or cache writes."""
from __future__ import annotations

import asyncio
import copy
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
import gzip
import hashlib
import json
from importlib.metadata import version, PackageNotFoundError
import sys
import logging
import re
import os
from pathlib import Path
import shutil
import threading
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

EVENTS_KEY = '_kind_events'
LAST_EVENT_KEY = '_kind_last_event'
SCHEMA_VERSION = 1
CLASSIFIER_VERSION = 'content-kind-v4'
log = logging.getLogger('collectorworker')
_SECRET = {'token', 'access_token', 'api_key', 'apikey', 'key', 'signature', 'sig', 'password', 'secret', 'authorization'}
INPUT_FIELDS = ('url', 'title', 'content', 'summary', 'tags', 'author', 'created', 'site_name', 'description', 'base_url', 'domain_name', 'rss_feed')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def jsonable(value):
    if is_dataclass(value): return jsonable(asdict(value))
    if isinstance(value, dict): return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)): return [jsonable(v) for v in value]
    if isinstance(value, datetime): return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)): return value
    raise TypeError(f'Unsupported evidence value: {type(value).__name__}')


def sanitize(value):
    """Remove credentials from URL-valued fields; report loss of exact replay input."""
    changed = False
    def walk(obj):
        nonlocal changed
        if isinstance(obj, dict):
            result = {}
            for key, val in obj.items():
                if key.lower() in _SECRET:
                    result[key] = '[redacted]'; changed = True
                else: result[key] = walk(val)
            return result
        if isinstance(obj, list): return [walk(v) for v in obj]
        if isinstance(obj, str) and obj.startswith(('https://', 'http://')):
            try:
                parts = urlsplit(obj)
                pairs = parse_qsl(parts.query, keep_blank_values=True)
                if parts.username or parts.password or any(k.lower() in _SECRET for k, _ in pairs):
                    changed = True
                    host = parts.netloc.rsplit('@', 1)[-1]
                    query = urlencode([(k, '[redacted]' if k.lower() in _SECRET else v) for k, v in pairs])
                    return urlunsplit((parts.scheme, host, parts.path, query, parts.fragment))
            except ValueError:
                changed = True
                return '[invalid URL]'
        return obj
    return walk(value), changed


def runtime_fingerprint():
    packages = {}
    for name in ('lxml', 'aiohttp', 'html-to-markdown', 'python-dateutil', 'tldextract', 'python-datauri'):
        try: packages[name] = version(name)
        except PackageNotFoundError: packages[name] = None
    return {'python': list(sys.version_info[:2]), 'packages': packages}


def make_event(bean, context, decision, *, default_kind=None, feed_url=None, previous=None):
    inputs = {'bean': {k: bean[k] for k in INPUT_FIELDS if k in bean},
              'context': jsonable(context), 'default_kind': default_kind, 'feed_url': feed_url}
    inputs, redacted = sanitize(jsonable(inputs))
    result, _ = sanitize(jsonable(decision))
    event_id = str(uuid4())
    # CK-020: business field aliases resolve to the actual preserved source observations.
    observed=inputs['bean']; ctx=inputs['context']
    values={
        'title':ctx.get('raw_title') or observed.get('title'),
        'site_name':ctx.get('raw_site_name') or observed.get('site_name') or ctx.get('feed_title'),
        'description':ctx.get('raw_description') or observed.get('description') or ctx.get('feed_description'),
        'rss_feed':ctx.get('feed_url') if ctx.get('origin') in {'rss','govinfo'} else observed.get('rss_feed'),
    }
    return {'schema_version': SCHEMA_VERSION, 'event_id': event_id,
            'observed_at': datetime.now(timezone.utc).isoformat(),
            'stage': 'post_scrape' if context.extraction_status != 'unknown' else 'initial',
            'previous_event_id': previous,
            'document_key': digest(inputs['bean'].get('url', '')),
            'input_hash': digest(inputs), 'classifier_version': CLASSIFIER_VERSION,
            'extractor_version': 'kind-extractor-v2', 'decision': result,
            'procurement_candidate': bool(re.search(r'\b(?:rfp|rfq|rfi|request for (?:proposals?|quotations?|qualifications?|information))\b', str(inputs['bean'].get('title', '')), re.I)),
            'matches': [{'field': name, 'value': str(values.get(name, inputs['bean'].get(name, inputs['context'].get(name, result.get('details', {}).get(name, '')))))[:240]}
                        for name in result['evidence_fields']],
            'snapshot': {'inputs': inputs, 'replay_complete': not redacted,
                         'incomplete_reason': 'redacted' if redacted else None}}


def read_records(path):
    path = Path(path)
    opener = gzip.open if path.suffix == '.gz' else open
    with opener(path, 'rt', encoding='utf-8') as stream:
        for line in stream:
            if line.strip(): yield json.loads(line)


def classifier_sources(root):
    """CK-014/015: one inventory for archived execution and calibration provenance."""
    return (
        'utils/kinds.py',
        *[str(path.relative_to(root)) for path in sorted((root / 'datacollectors/content_kind').glob('*.py'))],
    )


class KindEvidenceJournal:
    """One process-owned writer; async callers wait for grouped local fsync."""
    def __init__(self, directory=None, *, sample_rate=.01, rotate_bytes=16*1024*1024,
                 rotate_seconds=60, max_bytes=1024*1024*1024, reserve_bytes=64*1024*1024,
                 record_days=30, snapshot_days=7, required=False, snapshot_bytes=4*1024*1024):
        if not 0 <= sample_rate <= 1: raise ValueError('sample_rate must be between zero and one')
        if min(rotate_bytes, rotate_seconds, max_bytes, snapshot_bytes) <= 0: raise ValueError('Journal limits must be positive')
        self.directory = Path(directory) if directory else None
        self.sample_rate, self.rotate_bytes, self.rotate_seconds = sample_rate, rotate_bytes, rotate_seconds
        self.max_bytes, self.reserve_bytes = max_bytes, reserve_bytes
        self.record_days, self.snapshot_days, self.required = record_days, snapshot_days, required
        self.snapshot_bytes = snapshot_bytes
        self.run_id = str(uuid4())
        self.writer_id = str(uuid4())
        self.lock = threading.Lock()
        self.async_lock = asyncio.Lock()
        self.handles = {}
        self.accepted = self.dropped = self.incomplete = 0
        self.closed = False
        self._started = False
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="kind-evidence") if directory else None
        self.rules_hash = None

    @classmethod
    def from_env(cls):
        mode = os.getenv('KIND_AUDIT_MODE', 'off')
        if mode not in {'off', 'local'}: raise ValueError('KIND_AUDIT_MODE must be off or local')
        return cls(os.getenv('KIND_AUDIT_DIR', '.cache/collector') if mode == 'local' else None,
                   sample_rate=float(os.getenv('KIND_AUDIT_SAMPLE_RATE', '.01')),
                   max_bytes=int(os.getenv('KIND_AUDIT_MAX_BYTES', str(1024**3))),
                   reserve_bytes=int(os.getenv('KIND_AUDIT_RESERVE_BYTES', str(64*1024**2))),
                   required=os.getenv('KIND_AUDIT_REQUIRED', 'false').lower() == 'true')

    def _atomic(self, path, data):
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(path.name + '.tmp')
        with open(temp, 'wb') as stream:
            stream.write(data); stream.flush(); os.fsync(stream.fileno())
        os.replace(temp, path)
        self._sync_dir(path.parent)

    @staticmethod
    def _sync_dir(directory):
        fd = os.open(directory, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)

    # CK-014/015: archive every executable scoring dependency for deterministic replay.
    def start(self, rules=()):
        if self.directory is None or self._started: return
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._expire()
            root = Path(__file__).resolve().parents[2]
            files = classifier_sources(root)
            required = sum((root / name).stat().st_size for name in files)
            self._capacity(required * 2 + 4096)
            self._recover()
            run = self.directory / 'runs' / self.run_id
            rules = jsonable(rules)
            self.rules_hash = digest(rules)
            self._atomic(run / 'rules.json', canonical(rules))
            # Preserve code needed to execute a historical classifier without Git.
            artifacts = {}
            for file in files:
                data = (root / file).read_bytes()
                self._atomic(run / 'artifacts' / file, data)
                artifacts[file] = hashlib.sha256(data).hexdigest()
            self.artifacts = artifacts
            self._manifest(False)
            self._started = True
        except OSError:
            if self.required: raise
            log.exception('kind evidence initialization degraded')

    def _manifest(self, complete):
        self._atomic(self.directory / 'runs' / self.run_id / 'manifest.json', canonical({
            'schema_version': 1, 'run_id': self.run_id, 'writer_id': self.writer_id,
            'complete': complete, 'rules_hash': self.rules_hash, 'artifacts': self.artifacts,
            'runtime': runtime_fingerprint(),
            'accepted': self.accepted, 'dropped': self.dropped, 'incomplete_snapshots': self.incomplete}))

    def _expire(self):
        now = time.time()
        for folder, days in [('records', self.record_days), ('snapshots', self.snapshot_days)]:
            for path in (self.directory / folder).rglob('*.jsonl.gz'):
                if now - path.stat().st_mtime > days * 86400: path.unlink()

    def _seal(self, path):
        if not path.exists() or not path.stat().st_size: return
        target = path.with_name(path.name.replace('.open.jsonl', '.jsonl') + '.gz')
        temp = target.with_name(target.name + '.tmp')
        with open(path, 'rb') as source, open(temp, 'wb') as raw:
            with gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as dest:
                shutil.copyfileobj(source, dest)
            raw.flush(); os.fsync(raw.fileno())
        os.replace(temp, target); self._sync_dir(target.parent)
        path.unlink(); self._sync_dir(path.parent)

    def _recover(self):
        # Only recover runs whose process lock can be acquired, never live writers.
        import fcntl
        for run in (self.directory / 'runs').glob('*'):
            with open(run / 'writer.lock', 'a+b') as lock:
                try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError: continue
                for folder in ('records', 'snapshots'):
                    for path in (self.directory / folder).glob(f'*/{run.name}/*.open.jsonl'):
                        good, tail = [], []
                        for line in path.read_bytes().splitlines(keepends=True):
                            try:
                                if not line.endswith(b'\n'): raise ValueError('Partial line')
                                json.loads(line); good.append(line)
                            except (ValueError, UnicodeDecodeError): tail.append(line)
                        if tail: self._atomic(path.with_suffix('.quarantine'), b''.join(tail))
                        self._atomic(path, b''.join(good))
                        self._seal(path)
        run = self.directory / 'runs' / self.run_id
        run.mkdir(parents=True, exist_ok=True)
        self._process_lock = open(run / 'writer.lock', 'a+b')
        fcntl.flock(self._process_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _capacity(self, extra):
        self._expire()
        used = sum(p.stat().st_size for p in self.directory.rglob('*') if p.is_file())
        free = shutil.disk_usage(self.directory).free
        if used + extra > self.max_bytes * .95 or free - extra < self.reserve_bytes:
            raise OSError('Kind evidence disk budget exceeded')
        if used + extra > self.max_bytes * .8: log.warning('kind evidence disk usage above 80%%')

    def _write(self, folder, value):
        data = canonical(value) + b'\n'
        current = self.handles.get(folder)
        if current and (current[1].tell() + len(data) > self.rotate_bytes or time.monotonic() - current[2] >= self.rotate_seconds):
            self._close_segment(folder)
            current = None
        if current is None:
            date = datetime.now(timezone.utc).strftime('%Y-%m-%d')
            directory = self.directory / folder / date / self.run_id
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / f'{uuid4()}.open.jsonl'
            current = (path, open(path, 'ab'), time.monotonic())
            self.handles[folder] = current
        current[1].write(data)

    def _close_segment(self, folder):
        path, stream, _ = self.handles.pop(folder)
        stream.flush(); os.fsync(stream.fileno()); stream.close()
        self._seal(path)

    def _append(self, events):
        if self.directory is None: return
        with self.lock:
            if self.closed: raise RuntimeError('Evidence journal is closed')
            if not self._started: self.start()
            if not self._started:
                self.dropped += len(events)
                return
            for original in events:
                try:
                    event = copy.deepcopy(original)
                    snapshot = event.pop('snapshot')
                    inputs = snapshot.pop('inputs')
                    reason = 'background'
                    previous_kind = event.pop('previous_kind', None)
                    changed = previous_kind is not None and previous_kind != event['decision']['kind']
                    chosen = int(event['document_key'][:16], 16) / 2**64 < self.sample_rate
                    if event['decision']['kind'] == 'procurement' or event.get('procurement_candidate'): reason, chosen = 'procurement_candidate', True
                    elif event['decision']['rule_id'] == 'conflicting_evidence': reason, chosen = 'conflict', True
                    elif changed: reason, chosen = 'changed_kind', True
                    if not chosen:
                        snapshot.update(replay_complete=False, incomplete_reason='not_sampled')
                    elif len(canonical(inputs)) > self.snapshot_bytes:
                        snapshot.update(replay_complete=False, incomplete_reason='snapshot_budget')
                    elif snapshot['replay_complete']:
                        snapshot_id = event['event_id']
                        self._capacity(2 * len(canonical(inputs)) + 4096)
                        self._write('snapshots', {'schema_version': 1, 'snapshot_id': snapshot_id,
                                                 'input_hash': event['input_hash'], 'inputs': inputs})
                        # Snapshot is durable before a record references it.
                        handle = self.handles['snapshots'][1]
                        handle.flush(); os.fsync(handle.fileno())
                        snapshot['snapshot_id'] = snapshot_id
                    if not snapshot['replay_complete']: self.incomplete += 1
                    event.update(snapshot=snapshot, run_id=self.run_id, writer_id=self.writer_id,
                                 rules_hash=self.rules_hash,
                                 sampling={'reason': reason, 'background_rate': self.sample_rate})
                    self._capacity(2 * len(canonical(event)) + 4096)
                    self._write('records', event)
                    self.accepted += 1
                except (OSError, ValueError, TypeError):
                    self.dropped += 1
                    if self.required: raise
                    log.exception('kind evidence record lost; audit degraded')
            try:
                for _, stream, _ in self.handles.values():
                    stream.flush(); os.fsync(stream.fileno())
            except OSError:
                self.dropped += len(events)
                if self.required: raise
                log.exception('kind evidence durability acknowledgement failed; audit degraded')

    def _maintenance(self):
        with self.lock:
            if self.closed: return
            self._expire()
            for folder, (_, _, opened) in list(self.handles.items()):
                if time.monotonic() - opened >= self.rotate_seconds:
                    self._close_segment(folder)

    async def maintain(self):
        if self.directory is None: return
        while not self.closed:
            await asyncio.sleep(min(1, self.rotate_seconds))
            async with self.async_lock:
                try: await self._run_writer(self._maintenance)
                except OSError:
                    if self.required: raise
                    log.exception('kind evidence maintenance degraded')

    async def _run_writer(self, function, *args):
        future = self.executor.submit(function, *args)
        try:
            while not future.done():
                await asyncio.sleep(.01)
        except asyncio.CancelledError:
            # Complete the accepted disk batch before cancellation leaves the boundary.
            while not future.done():
                await asyncio.sleep(.01)
            future.result()
            raise
        return future.result()

    async def append_batch(self, events):
        if not events or self.directory is None: return
        async with self.async_lock:
            await self._run_writer(self._append, events)

    async def aclose(self):
        if self.directory is None:
            self.close()
            return
        async with self.async_lock:
            await self._run_writer(self.close)


    def close(self):
        with self.lock:
            if self.closed: return
            try:
                for folder in list(self.handles): self._close_segment(folder)
                if self.directory and self._started: self._manifest(True)
            except OSError:
                if self.required: raise
                log.exception('kind evidence close degraded; retain local files for recovery')
            finally:
                if hasattr(self, '_process_lock'): self._process_lock.close()
                self.closed = True
                if self.executor: self.executor.shutdown(wait=False)
