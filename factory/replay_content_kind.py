"""Replay retained local classifier snapshots. Never writes processing-cache rows."""
import argparse
import hashlib
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import types

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollectors.content_kind.journal import digest, read_records, SCHEMA_VERSION, jsonable, runtime_fingerprint
from datacollectors.content_kind import models as _models


def archived_classifier(root, run_id):
    run = Path(root) / 'runs' / run_id
    manifest = json.loads((run / 'manifest.json').read_text())
    if manifest.get('runtime') != runtime_fingerprint():
        raise ValueError('Archived runtime differs; restore its Python/dependency versions')
    current_kinds = Path(__file__).resolve().parents[1] / 'utils/kinds.py'
    if hashlib.sha256(current_kinds.read_bytes()).hexdigest() != manifest['artifacts']['utils/kinds.py']:
        raise ValueError('Archived taxonomy differs; restore its utils/kinds.py environment')
    for file, expected in manifest['artifacts'].items():
        if hashlib.sha256((run / 'artifacts' / file).read_bytes()).hexdigest() != expected:
            raise ValueError('Archived artifact hash mismatch: ' + file)
    rules = json.loads((run / 'rules.json').read_text())
    if digest(rules) != manifest['rules_hash']: raise ValueError('Archived rule hash mismatch')
    package = '_kind_archive_' + run_id.replace('-', '_')
    entry = ('content_kind.classifier' if 'datacollectors/content_kind/classifier.py' in manifest['artifacts']
             else 'normalize')
    module_name = package + '.' + entry
    if module_name in sys.modules:
        return sys.modules[module_name]
    module = types.ModuleType(package)
    module.__path__ = [str(run / 'artifacts' / 'datacollectors')]
    sys.modules[package] = module
    if entry == 'content_kind.classifier':
        return importlib.import_module(module_name)
    spec = importlib.util.spec_from_file_location(module_name, run / 'artifacts/datacollectors/normalize.py')
    result = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = result
    spec.loader.exec_module(result)
    return result


def replay(directory, *, rules_path=None, current=False):
    from datacollectors.content_kind import classifier as normalize
    from datacollectors.content_kind.registry import load_kind_rules
    from dataclasses import replace
    root = Path(directory)
    snapshots = {}
    for path in (root / 'snapshots').rglob('*.jsonl*'):
        if path.name.endswith(('.jsonl', '.jsonl.gz')):
            for row in read_records(path): snapshots[row['snapshot_id']] = row
    seen = set()
    modules = {}
    for path in sorted((root / 'records').rglob('*.jsonl*')):
        if not path.name.endswith(('.jsonl', '.jsonl.gz')): continue
        for event in read_records(path):
            if event['event_id'] in seen: continue
            seen.add(event['event_id'])
            result = {'event_id': event['event_id'], 'old': event['decision'], 'status': 'skipped'}
            snapshot = snapshots.get(event.get('snapshot', {}).get('snapshot_id'))
            if event.get('schema_version') != SCHEMA_VERSION:
                result['reason'] = 'unsupported_schema'
            elif not event.get('snapshot', {}).get('replay_complete') or snapshot is None:
                result['reason'] = event.get('snapshot', {}).get('incomplete_reason') or 'missing_or_expired_snapshot'
            elif digest(snapshot['inputs']) != event['input_hash'] or snapshot['input_hash'] != event['input_hash']:
                result['reason'] = 'input_hash_mismatch'
            else:
                try:
                    run_id = event['run_id']
                    if run_id not in modules: modules[run_id] = archived_classifier(root, run_id)
                    archived = modules[run_id]
                    inputs = snapshot['inputs']
                    original = archived.guess_content_type(inputs['bean'], feed_url=inputs.get('feed_url'),
                        default_kind=inputs.get('default_kind'), context=_models.restore_context(inputs['context'], archived), explain=True)
                    original = jsonable(original)
                    if original != event['decision']:
                        result.update(status='mismatch', reason='archived_decision_not_reproduced', reproduced=original)
                    else:
                        module = normalize if current or rules_path else archived
                        ctx = _models.restore_context(inputs['context'], module)
                        if rules_path: ctx = replace(ctx, source_rules=load_kind_rules(rules_path))
                        decision = module.guess_content_type(inputs['bean'], feed_url=inputs.get('feed_url'),
                            default_kind=inputs.get('default_kind'), context=ctx, explain=True)
                        result.update(status='replayed', new=jsonable(decision))
                        result['kind_changed'] = result['old']['kind'] != decision.kind
                        result['subtype_tags_changed'] = result['old'].get('details', {}).get('subtype_tags', []) != decision.details.get('subtype_tags', [])
                except (ValueError, TypeError, OSError, KeyError, ImportError) as exc:
                    result['reason'] = 'unsupported_or_corrupt_artifacts: ' + str(exc)
            yield result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--rules')
    parser.add_argument('--current', action='store_true')
    args = parser.parse_args()
    with open(args.output, 'w') as stream:
        for row in replay(args.input, rules_path=args.rules, current=args.current):
            stream.write(json.dumps(row, sort_keys=True) + '\n')

if __name__ == '__main__': main()
