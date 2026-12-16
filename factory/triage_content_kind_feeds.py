"""CK-020-TRIAGE: resumable read-only metadata/live feed review; explicit --apply writes groups."""
import argparse
import asyncio
from collections import defaultdict, Counter
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import re
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import aiohttp
import feedparser
import yaml
from datacollectors.content_kind import KindContext, classify
from datacollectors.content_kind.registry import load_kind_rules,normalize_url

GROUPS={'blog':'rss_blogs','news':'rss_news','announcement':'rss_press_releases','podcast':'rss_podcast','job':'rss_job'}

async def run(args):
    root=Path(args.output);root.mkdir(parents=True,exist_ok=True);(root/'live').mkdir(exist_ok=True)
    original=Path(args.baseline or args.feeds).read_text(); data=yaml.safe_load(original)
    inventory=[(g,url) for g,urls in data['sources'].items() if g.startswith('rss') for url in urls or []]
    metadata=json.loads(Path(args.publishers).read_text()); exact=defaultdict(list); normalized=defaultdict(list)
    for row in metadata:
        exact[row['rss_feed']].append(row); normalized[normalize_url(row['rss_feed'])].append(row)
    rules=load_kind_rules(args.rules); snapshots={}; sem=asyncio.Semaphore(args.concurrency)
    def votes(url,rows):
        found=set(); ids=[]
        for row in rows or [{}]:
            bean={'url':url,'base_url':row.get('base_url'),'site_name':row.get('site_name'),'description':row.get('description')}
            ctx=KindContext(origin='rss',feed_url=url,raw_site_name=row.get('site_name'),raw_description=row.get('description'))
            for rule in rules:
                if rule.behavior=='hint' and rule.evidence(bean,ctx): found.add(rule.kind);ids.append(rule.id)
        return found,list(dict.fromkeys(ids))
    async def fetch(url):
        key=hashlib.sha256(url.encode()).hexdigest();path=root/'live'/f'{key}.json'
        if path.exists(): return json.loads(path.read_text())
        if args.offline: return {'url':url,'status':'unverified','entries':[],'error':'No cached live snapshot'}
        async with sem:
            result={'url':url,'status':'unverified','entries':[]}
            for attempt in range(2):
                try:
                    async with session.get(url,timeout=aiohttp.ClientTimeout(total=args.timeout),allow_redirects=True,max_redirects=5) as response:
                        response.raise_for_status(); raw=await response.content.read(2_000_001)
                        if len(raw)>2_000_000: raise ValueError('Feed exceeds 2 MB review limit')
                        feed=feedparser.parse(raw)
                        if not feed.entries: raise ValueError('No feed entries')
                        result.update(status='fetched',title=feed.feed.get('title',''),description=feed.feed.get('subtitle',feed.feed.get('description','')),
                            final_url=str(response.url),entries=[{'url':e.get('link',''),'title':e.get('title',''),
                            'summary':re.sub('<[^>]+>',' ',e.get('summary',''))[:12000],
                            'content':re.sub('<[^>]+>',' ',e.get('content',[{}])[0].get('value',''))[:16000]}
                            for e in feed.entries[:5]])
                        break
                except Exception as exc:
                    result['error']=f'{type(exc).__name__}: {str(exc)[:180]}'
            path.write_text(json.dumps(result,ensure_ascii=False)); return result
    jobs={}
    for group,url in inventory:
        rows=exact.get(url) or normalized.get(normalize_url(url),[])
        v,_=votes(url,rows)
        # Unknown/mixed/missing metadata and any potential force review require live samples.
        if not rows or len(v)!=1 or not next(iter(v),None) in GROUPS or any(r.behavior=='force' and r.evidence({'url':url},KindContext(origin='rss',feed_url=url)) for r in rules):
            jobs[url]=None
    connector=aiohttp.TCPConnector(limit=args.concurrency,limit_per_host=2)
    async with aiohttp.ClientSession(connector=connector,headers={'User-Agent':'PyCoffeeMaker feed classification review/1.0'}) as session:
        urls=list(jobs)
        for start in range(0,len(urls),args.concurrency*4):
            batch=urls[start:start+args.concurrency*4]
            results=await asyncio.gather(*(fetch(url) for url in batch))
            snapshots.update(zip(batch,results))
            print(f'live reviewed {min(start+len(batch),len(urls))}/{len(urls)}',flush=True)
    report=[]; group_by_url={}
    for index,(group,url) in enumerate(inventory):
        rows=exact.get(url) or normalized.get(normalize_url(url),[])
        v,ids=votes(url,rows); live=snapshots.get(url); decisions=[]
        if live and live['status']=='fetched':
            live_votes,live_ids=votes(url,[{'site_name':live['title'],'description':live['description']}])
            v.update(live_votes);ids=list(dict.fromkeys(ids+live_ids))
            for entry in live['entries']:
                context=KindContext(origin='rss',feed_url=url,source_rules=rules,raw_site_name=live['title'],raw_description=live['description'])
                d=classify(entry,context=context,explain=True)
                decisions.append({'url':entry['url'],'kind':d.kind if d else None,'status':d.status if d else 'unknown',
                    'score':d.score if d else 0,'reason':d.reason if d else 'empty_input',
                    'policy_ids':d.details.get('policy_ids',[]) if d else []})
        accepted={d['kind'] for d in decisions if d['kind'] is not None}
        forces=[r for r in rules if r.behavior=='force' and r.evidence({'url':url},KindContext(origin='rss',feed_url=url))]
        force_kinds={r.kind for r in forces}
        inferred=next(iter(force_kinds)) if len(force_kinds)==1 else next(iter(v)) if len(v)==1 else None
        if not forces and accepted and (len(accepted)>1 or (inferred and accepted!={inferred})): inferred=None
        new=GROUPS.get(inferred,'rss'); group_by_url[url]=new
        reason='consistent_source_hints' if new!='rss' else 'conflicting_metadata_or_items' if len(v)>1 or len(accepted)>1 else 'insufficient_evidence'
        report.append({'index':index,'url':url,'normalized_feed':normalize_url(url),'old_group':group,'new_group':new,
            'metadata_match':'exact' if exact.get(url) else 'normalized' if rows else 'missing',
            'publisher_ids':[r['id'] for r in rows],'metadata_conflict':len({(r.get('site_name'),r.get('description')) for r in rows})>1,
            'patterns':ids,'candidate_kinds':sorted(v),'proposed_policy':{('force' if forces else 'hint'):inferred} if inferred else None,
            'force_rule_ids':[r.id for r in forces],
            'live_status':live['status'] if live else 'not_needed','live_error':live.get('error') if live else None,
            'sample_decisions':decisions,'reason':reason})
    (root/'review.jsonl').write_text(''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in report))
    samples=[d for r in report for d in r['sample_decisions']]
    sample_counts=Counter(d['status'] for d in samples)
    summary={'entries':len(report),'groups':dict(Counter(r['new_group'] for r in report)),
        'metadata':dict(Counter(r['metadata_match'] for r in report)),'live':dict(Counter(r['live_status'] for r in report)),
        'reviewed_force_rules':len([r for r in rules if r.behavior=='force']),
        'force_feed_entries':sum(bool(r['force_rule_ids']) for r in report),'moved_entries':sum(r['old_group']!=r['new_group'] for r in report),
        'sample_decisions':dict(sample_counts),'sample_count':len(samples),
        'unknown_rate':sum(d['kind'] is None for d in samples)/len(samples) if samples else None,
        'force_rate':sample_counts['forced']/len(samples) if samples else None,
        'accepted_precision':None,'known_site_precision':None,
        'pattern_coverage':dict(Counter(id for r in report for id in set(r['patterns']))),
        'feed_rule_coverage':{rule.id:sum(rule.id in (*r['patterns'],*r['force_rule_ids']) for r in report) for rule in rules},
        'sample_rule_coverage':{rule.id:sum(rule.id in d.get('policy_ids',[]) for d in samples) for rule in rules},
        'note':'Source hints are not adjudicated item labels. Failed live fetches remain unverified.'}
    from datacollectors.content_kind.journal import classifier_sources
    from datacollectors.content_kind.scoring import VERSION
    repo=Path(__file__).resolve().parents[1]
    summary['classifier_version']=VERSION
    summary['source_hashes']={name:hashlib.sha256((repo/name).read_bytes()).hexdigest() for name in (*classifier_sources(repo),'factory/content_kind_sources.yaml')}
    summary['original_inventory_sha256']=hashlib.sha256(original.encode()).hexdigest()
    summary['publisher_snapshot_sha256']=hashlib.sha256(Path(args.publishers).read_bytes()).hexdigest()
    (root/'summary.json').write_text(json.dumps(summary,indent=2))
    (root/'report.md').write_text('# RSS classification re-triage\n\n```json\n'+json.dumps(summary,indent=2)+'\n```\n\nEvery original occurrence is retained in review.jsonl. Source grouping supplies capped hints only. Force policies require explicit reviewed registry rules; they are not inferred automatically.\n')
    if args.apply:
        lines=Path(args.feeds).read_text().splitlines(keepends=True); starts=[i for i,l in enumerate(lines) if re.match(r'^  [a-zA-Z_]+:',l)]
        replacements=[]
        for pos,start in enumerate(starts):
            group=lines[start].split(':',1)[0].strip()
            if not group.startswith('rss'): continue
            end=starts[pos+1] if pos+1<len(starts) else len(lines)
            # Preserve all original feed occurrences, including same-group duplicates.
            urls=[url for _,url in inventory if group_by_url[url]==group]
            replacements.append((start,end,f'  {group}:  # CK-020: re-triaged weak source hints\n'+''.join(f'  - {u}\n' for u in urls)))
        for start,end,value in reversed(replacements): lines[start:end]=[value]
        updated=''.join(lines)
        parsed=yaml.safe_load(updated)
        before=Counter(url for _,url in inventory);after=Counter(u for g,us in parsed['sources'].items() if g.startswith('rss') for u in us or [])
        assert before==after,'Feed inventory changed'
        if not (root/'feeds.before.yaml').exists(): (root/'feeds.before.yaml').write_text(original)
        Path(args.feeds).write_text(updated)
    print(json.dumps(summary),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--feeds',default='factory/feeds.yaml');p.add_argument('--rules',default='factory/content_kind_sources.yaml')
    p.add_argument('--baseline',help='Original feed inventory for reproducible re-review');p.add_argument('--publishers',default='.cache/collector/content-kind-triage/publishers.json');p.add_argument('--output',default='.cache/collector/content-kind-triage')
    p.add_argument('--offline',action='store_true',help='Re-score cached snapshots without network');p.add_argument('--concurrency',type=int,default=24);p.add_argument('--timeout',type=float,default=8);p.add_argument('--apply',action='store_true')
    asyncio.run(run(p.parse_args()))
