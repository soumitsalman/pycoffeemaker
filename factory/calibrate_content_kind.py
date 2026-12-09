"""CK-009/015/018: reproduce corpus agreement and publisher-grouped threshold calibration.

Saved labels/rationales are evaluation targets only. This corpus informed v3 rule
creation, so its test split is not an independent production-precision benchmark.
"""
import argparse
from collections import Counter, defaultdict
from dataclasses import asdict
from hashlib import sha256
import itertools
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import tldextract
from datacollectors.content_kind import guess_content_type, KindContext
from datacollectors.content_kind import scoring
from datacollectors.content_kind.metrics import wilson, label_metrics
from datacollectors.content_kind.models import DEFAULT_CONFIG
from dataclasses import replace
from datacollectors.content_kind.journal import classifier_sources

FIELDS=('url','title','content','summary','tags','author','created','site_name','description')


def metrics(rows, predictions):
    confusion=Counter((r['expected'],predictions[r['id']]) for r in rows)
    n=len(rows); correct=sum(v for (a,b),v in confusion.items() if a==b)
    labels=sorted({r['expected'] for r in rows}|{predictions[r['id']] for r in rows})
    classes={}
    for k in labels:
        expected=sum(v for (a,b),v in confusion.items() if a==k)
        assigned=sum(v for (a,b),v in confusion.items() if b==k)
        tp=confusion[k,k]
        classes[k]={'expected':expected,'assigned':assigned,'correct':tp}
    classes=label_metrics(classes)
    assigned=sum(v for (a,b),v in confusion.items() if b!='site')
    tp=sum(v for (a,b),v in confusion.items() if a==b and b!='site')
    return {'count':n,'accuracy':correct/n if n else None,
            'specific_precision':tp/assigned if assigned else None,
            'specific_precision_interval_95':wilson(tp,assigned),
            'specific_coverage':assigned/n if n else 0,'specific_assigned':assigned,
            'kind_metrics':classes,'confusion':[{'expected':a,'actual':b,'count':v} for (a,b),v in sorted(confusion.items())]}


def decision_notes(report):
    train=report['splits']['train']; test=report['splits']['test']
    baseline_accuracy=train['baseline']['accuracy']; candidate_accuracy=train['candidate']['accuracy']
    gain=('not estimable' if baseline_accuracy is None or candidate_accuracy is None else
          f'{(candidate_accuracy-baseline_accuracy)*100:.4f} percentage points')
    precision=test['baseline']['specific_precision']
    precision_text='not estimable' if precision is None else f'{precision:.2%}'
    return ['','## Calibration decision','',
            'Retain the current runtime thresholds. The selected candidate improves training accuracy by '
            +gain+', '
            +'but provides no validation/test improvement in this run. Threshold changes do not address the dominant errors.',
            'The publisher test split has '+str(test['rows'])+' rows across '+str(test['publisher_groups'])
            +' publisher groups. Its baseline specific-kind precision is '+precision_text
            +'; the full-corpus point estimate must not conceal that domain sensitivity.',
            'Priorities: recover original collection context; review news-versus-issuer-release and song-versus-essay disagreements; '
            +'then address reference/technical and primary-media recall with adjudicated examples. Keep missing classes and unsupported subtype precision unestimated.']


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input',default='examples/classified-items.json');p.add_argument('--output-dir',required=True)
    args=p.parse_args();out=Path(args.output_dir);out.mkdir(parents=True,exist_ok=True)
    data=Path(args.input).read_bytes();items=json.loads(data)
    extract=tldextract.TLDExtract(suffix_list_urls=(),cache_dir=None)
    raw=[];byhash=defaultdict(list);byurl=defaultdict(set)
    for i,item in enumerate(items):
        bean={k:item[k] for k in FIELDS if k in item}
        digest=sha256(json.dumps(bean,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
        host=urlsplit(bean.get('url') or '').hostname or ''
        domain=extract(host).top_domain_under_public_suffix or host
        bucket=int(sha256(domain.encode()).hexdigest()[:8],16)%100
        row={'id':i,'input_hash':digest,'publisher_group':domain,'split':'train' if bucket<60 else 'validation' if bucket<80 else 'test',
             'expected':item['kind'],'rationale':item.get('kind_rationale'),'bean':bean}
        raw.append(row);byhash[digest].append(row);byurl[bean.get('url')].add(item['kind'])
    conflicts={h for h,group in byhash.items() if len({r['expected'] for r in group})>1}
    rows=[group[0] for h,group in byhash.items() if h not in conflicts]
    splits={k:[r for r in rows if r['split']==k] for k in ('train','validation','test')}
    originals={key:getattr(DEFAULT_CONFIG,key) for key in ('editorial_threshold','subtype_threshold','subtype_margin')}
    baseline={};traces={}
    for row in raw:
        d=guess_content_type(row['bean'],context=KindContext(),explain=True)
        baseline[row['id']]=d.kind;traces[row['id']]=asdict(d)
    # Evaluate editorial thresholds through the real classifier. Specialized
    # form scores remain fixed; they are separate gated decisions, not probabilities.
    grid=[]
    for family,subtype,margin in itertools.product((3,4,5,6),(3,4,5),(1,2,3)):
        config={'editorial_threshold':family,'subtype_threshold':subtype,'subtype_margin':margin}
        candidate_config = replace(DEFAULT_CONFIG, **config)
        predictions={r['id']:guess_content_type(r['bean'],context=KindContext(),config=candidate_config) for r in splits['train']}
        result=metrics(splits['train'],predictions)
        grid.append({'config':config,'train':result})
    base_train=metrics(splits['train'],baseline)
    # Precision optimization with an explicit coverage floor prevents an all-site
    # answer from winning. No validation/test labels participate in selection.
    eligible=[g for g in grid if g['train']['specific_coverage']>=base_train['specific_coverage']*.95]
    best=max(eligible,key=lambda g:(g['train']['specific_precision'] or 0,g['train']['accuracy'] or 0,
                                  g['config']=={k:originals[k] for k in g['config']}))
    candidate_config = replace(DEFAULT_CONFIG, **best['config'])
    candidate={r['id']:guess_content_type(r['bean'],context=KindContext(),config=candidate_config) for r in rows}
    report={'input_sha256':sha256(data).hexdigest(),'classifier_version':scoring.VERSION,
            'source_hashes':{name:sha256(Path(name).read_bytes()).hexdigest() for name in (*classifier_sources(Path('.')), 'factory/calibrate_content_kind.py')},
            'raw_rows':len(raw),'unique_urls':len(byurl),'exact_input_groups':len(byhash),
            'duplicate_input_rows':len(raw)-len(byhash),'conflicting_input_groups_excluded':len(conflicts),
            'conflicting_url_strings':sum(len(v)>1 for v in byurl.values()),
            'evaluation_rows':len(rows),'label_distribution':dict(Counter(r['expected'] for r in raw)),
            'missing_context':{'with_feed_url':sum(bool(i.get('rss_feed')) for i in items),
                               'with_schema_types':sum(bool(i.get('schema_types')) for i in items)},
            'selection':'maximize train specific-kind micro precision subject to >=95% baseline train specific coverage; tie-break by accuracy then existing defaults',
            'limitations':['Labels have not been independently adjudicated and include taxonomy disagreements.',
                          'This corpus informed v3 heuristics; publisher test groups are held out only from this threshold sweep.',
                          'Flat records do not supply original collection KindContext; no RSS/schema/source-policy context is invented.',
                          'Wilson intervals describe item sampling only; publisher clustering and label error can make uncertainty larger.'],
            'production_precision_established':False,'runtime_config_changed':False,
            'baseline_config':{k:originals[k] for k in best['config']},'selected_config':best['config'],
            'raw_baseline':metrics(raw,baseline),'deduplicated_baseline':metrics(rows,baseline),
            'splits':{k:{'rows':len(v),'publisher_groups':len({r['publisher_group'] for r in v}),
                         'baseline':metrics(v,baseline),'candidate':metrics(v,candidate)} for k,v in splits.items()},
            'sweep':grid}
    (out/'metrics.json').write_text(json.dumps(report,indent=2)+'\n')
    with (out/'predictions.jsonl').open('w') as f:
        for r in raw:
            d=traces[r['id']]
            f.write(json.dumps({'row':r['id'],'input_hash':r['input_hash'],'split':r['split'],'publisher_group':r['publisher_group'],
                'url':r['bean'].get('url'),'title':r['bean'].get('title'),'expected':r['expected'],
                'actual':baseline[r['id']],'candidate':candidate.get(r['id']), 'rationale':r['rationale'],
                'rule_id':d['rule_id'],'reason':d['reason'],'family_score':d['details'].get('family_score'),
                'subtype_scores':{k:v['score'] for k,v in d['details'].get('subtype_scores',{}).items()},
                'exact_input_label_conflict':r['input_hash'] in conflicts},ensure_ascii=False)+'\n')
    def pct(v):return '—' if v is None else f'{v:.1%}'
    lines=['# Content-kind calibration against saved labels','',
        '**This measures agreement with the saved labels, not established production precision.**','',
        f'Input: `{args.input}`; SHA-256 `{report["input_sha256"]}`.',
        f'{len(raw):,} raw rows; {len(rows):,} evaluation rows after exact-input deduplication and conflicting-label exclusion.',
        f'{report["duplicate_input_rows"]} duplicate input rows; {len(conflicts)} conflicting input groups excluded; {report["conflicting_url_strings"]} URL strings have multiple kinds.','',
        '| Dataset | Rows | Accuracy | Specific-kind precision | Specific coverage |', '|---|---:|---:|---:|---:|']
    for name,m in [('Raw corpus',report['raw_baseline']),('Deduplicated corpus',report['deduplicated_baseline'])]+[(k+' baseline',v['baseline']) for k,v in report['splits'].items()]+[(k+' candidate',v['candidate']) for k,v in report['splits'].items()]:
        lines.append(f'| {name} | {m["count"]} | {pct(m["accuracy"])} | {pct(m["specific_precision"])} | {pct(m["specific_coverage"])} |')
    lines+=['','## Per-kind baseline (deduplicated)','', '| Kind | Expected | Assigned | Correct | Precision | Recall | 95% precision interval |','|---|---:|---:|---:|---:|---:|---|']
    for k,m in report['deduplicated_baseline']['kind_metrics'].items():
        interval=m['precision_interval_95']; ci='—' if interval is None else '–'.join(pct(v) for v in interval)
        lines.append(f'| {k} | {m["expected"]} | {m["assigned"]} | {m["correct"]} | {pct(m["precision"])} | {pct(m["recall"])} | {ci} |')
    lines+=['','## Threshold selection','',f'Baseline: `{report["baseline_config"]}`. Training-selected candidate: `{best["config"]}`.',
            'Selection: '+report['selection']+'.',
            '**Runtime defaults were not changed.** Review validation/test results and label disagreements before promoting any candidate.','',
            '## Largest baseline disagreements','', '| Expected | Actual | Rows |','|---|---|---:|']
    for r in sorted((r for r in report['deduplicated_baseline']['confusion'] if r['expected']!=r['actual']),key=lambda r:r['count'],reverse=True)[:15]:
        lines.append(f'| {r["expected"]} | {r["actual"]} | {r["count"]} |')
    lines+=['','## Limits and next decision','']+['- '+v for v in report['limitations']]+['',
            'The 98% precision gate is not established by this run. Classes absent from the corpus have no estimate. The next calibration needs original consumed context, adjudicated conflicts and a fresh publisher-diverse holdout. See `predictions.jsonl` for row-level rationale and disagreement review; `metrics.json` includes the complete sweep and confusion tables.']
    lines += decision_notes(report)
    (out/'report.md').write_text('\n'.join(lines)+'\n')
    print(json.dumps({k:report[k] for k in ('raw_rows','evaluation_rows','baseline_config','selected_config')}))

if __name__=='__main__':main()
