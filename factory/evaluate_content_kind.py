"""Evaluate labeled local JSONL fixtures; reports precision and coverage, never mutates cache."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from datacollectors.content_kind import apply_kind_decision
from datacollectors.content_kind import classifier as normalize
from datacollectors.content_kind.procurement import SUBTYPE_TAGS
from datacollectors.content_kind.models import restore_context


from datacollectors.content_kind.metrics import label_metrics, canonical_label


def evaluate(fixtures, *, predictions=None, split=None):
    # CK-020-QUALITY: None is abstention; report accepted/site precision separately.
    confusion, classes, tags = Counter(), {}, {}
    source_counts = Counter()
    total = specific = correct = missing = accepted = accepted_correct = forced = known_sites = known_sites_correct = 0
    disagreements = []
    for fixture in fixtures:
        if split and fixture.get('split') != split: continue
        ident = fixture['fixture_id']
        expected = canonical_label(fixture['expected_kind'])
        if predictions is not None and ident not in predictions:
            missing += 1
            continue
        if predictions is None:
            bean = dict(fixture['input']['bean'])
            ctx = restore_context(fixture['input'].get('context', {}), normalize)
            apply_kind_decision(bean, context=ctx, default_kind=fixture['input'].get('default_kind'))
            actual, actual_tags = bean['kind'], set(bean.get('tags') or ()) & SUBTYPE_TAGS
        else:
            prediction = predictions[ident]
            actual, actual_tags = prediction['kind'], set(prediction.get('subtype_tags', ()))
        expected_tags = set(fixture.get('expected_subtype_tags', ()))
        accepted += actual is not None
        accepted_correct += actual is not None and actual == expected
        known_sites += actual == 'site'
        known_sites_correct += actual == expected == 'site'
        forced += predictions is None and bean.get('_kind_decision') is not None and bean['_kind_decision'].status == 'forced'
        total += 1; correct += expected == actual; specific += actual not in {None, 'site'}
        confusion[(expected, actual)] += 1
        source_counts[fixture.get('label_source', 'unspecified')] += 1
        for kind in {expected, actual}:
            counts = classes.setdefault(kind, Counter())
            counts['expected'] += expected == kind
            counts['assigned'] += actual == kind
            counts['correct'] += expected == actual == kind
        for tag in expected_tags | actual_tags:
            counts = tags.setdefault(tag, Counter())
            counts['expected'] += tag in expected_tags
            counts['assigned'] += tag in actual_tags
            counts['correct'] += tag in expected_tags and tag in actual_tags
        if actual != expected or actual_tags != expected_tags:
            disagreements.append({'fixture_id': ident, 'expected_kind': expected, 'actual_kind': actual,
                                  'expected_tags': sorted(expected_tags), 'actual_tags': sorted(actual_tags)})
    return {'count': total,
            'accepted_precision': accepted_correct/accepted if accepted else None,
            'known_site_precision': known_sites_correct/known_sites if known_sites else None,
            'unknown_rate': (total-accepted)/total if total else 0,
            'force_rate': forced/total if total else 0, 'missing_prediction_count': missing, 'correct_kind': correct, 'specific_kind_coverage': specific/total if total else None,
            'kind_metrics': label_metrics(classes, recall_intervals=True), 'subtype_metrics': label_metrics(tags, recall_intervals=True),
            'confusion': [{'expected': a, 'actual': b, 'count': n} for (a,b), n in sorted(confusion.items(), key=lambda item: str(item[0]))],
            'label_sources': dict(source_counts), 'disagreements': disagreements,
            'production_precision_established': False}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', required=True)
    p.add_argument('--output', required=True)
    p.add_argument('--baseline', help='JSON object keyed by fixture_id with kind/subtype_tags predictions')
    p.add_argument('--split')
    args = p.parse_args()
    fixtures = [json.loads(line) for line in Path(args.input).read_text().splitlines() if line.strip()]
    report = {'current': evaluate(fixtures, split=args.split)}
    if args.baseline:
        report['baseline'] = evaluate(fixtures, predictions=json.loads(Path(args.baseline).read_text()), split=args.split)
    Path(args.output).write_text(json.dumps(report, indent=2)+'\n')

if __name__ == '__main__': main()
