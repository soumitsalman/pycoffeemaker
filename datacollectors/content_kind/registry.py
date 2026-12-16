"""CK-020: versioned source hints, patterns and explicit force assignments."""
from dataclasses import dataclass, field
from pathlib import Path
from functools import lru_cache
from urllib.parse import urlsplit, urlunsplit, unquote
import re
import yaml
from utils import kinds


def normalize_url(value):
    """CK-020-MATCH: validate types before bounded reuse of pure URL normalization."""
    return _normalized_url(value) if isinstance(value,str) else ""


@lru_cache(maxsize=8192)
def _normalized_url(value):
    # CK-020-MATCH: repeated rules reuse the same item/feed/base URL; no I/O or mutable inputs.
    try:
        p = urlsplit(value or '')
        if p.scheme.lower() not in {'http', 'https'} or not p.hostname or p.username or p.password:
            return ''
        host = p.hostname.encode('idna').decode().lower()
        port = p.port
        netloc = host if port is None or (p.scheme.lower(), port) in {('http',80),('https',443)} else f'{host}:{port}'
        return urlunsplit((p.scheme.lower(), netloc, p.path or '/', p.query, ''))
    except (ValueError, UnicodeError, TypeError):
        return ''


@dataclass(frozen=True)
class SourceRule:
    # Old field names remain deserializable for historical journal snapshots.
    id: str
    hosts: tuple[str, ...] = ()
    kind: str = ''
    path_prefix: str = ''
    path_regex: str = ''
    exclude_exact_paths: tuple[str, ...] = ()
    require: tuple[str, ...] = ()
    reviewed_on: str = ''
    behavior: str = 'hint'
    priority: int = 0
    fields: tuple[str, ...] = ('url',)
    points: int = 2
    family: str = 'source'
    match: dict = field(default_factory=dict)
    rationale: str = ''
    pattern: bool = False

    def evidence(self, bean, ctx):
        """AND conditions, OR alternatives; rss_feed means actual ingestion only."""
        m = self.match or {k: v for k,v in {'hosts':self.hosts,'path_prefix':self.path_prefix,
                                          'path_regex':self.path_regex}.items() if v}
        url = normalize_url(bean.get('url'))
        feed = normalize_url(ctx.feed_url) if ctx.origin in {'rss','govinfo'} else ''
        p = urlsplit(url)
        p = p._replace(path=unquote(p.path))
        if p.path in self.exclude_exact_paths or ('detail_page' in self.require and ctx.page_role != 'detail'):
            return ()
        source = {'url':url, 'base_url':normalize_url(bean.get('base_url')),
                  'rss_feed':feed, 'site_name':ctx.raw_site_name or bean.get('site_name') or ctx.feed_title or '',
                  'description':ctx.raw_description or bean.get('description') or ctx.feed_description or '',
                  'domain_name':bean.get('domain_name') or ''}
        if self.pattern:
            found=[]
            for name in self.fields:
                value=source[name]
                parsed=urlsplit(value) if name in {'url','base_url','rss_feed'} else None
                if parsed: parsed=parsed._replace(path=unquote(parsed.path))
                if not value: continue
                if m.get('hosts') and (not parsed or parsed.hostname not in m['hosts']): continue
                if m.get('host_regex') and (not parsed or not re.search(m['host_regex'],parsed.hostname or '',re.I)): continue
                if m.get('path_regex') and (not parsed or not re.search(m['path_regex'],parsed.path,re.I)): continue
                if m.get('text_regex') and not re.search(m['text_regex'],value,re.I): continue
                found.append(name)
            return tuple(found)
        found=[]
        for name, value in m.items():
            if name=='urls': ok=url in [normalize_url(v) for v in value]; fields=('url',)
            elif name=='rss_feeds': ok=bool(feed) and feed in [normalize_url(v) for v in value]; fields=('rss_feed',)
            elif name=='base_urls': ok=source['base_url'] in [normalize_url(v) for v in value]; fields=('base_url',)
            elif name=='hosts':
                host=p.hostname or ''
                ok=host in value or (m.get('include_subdomains',False) and any(host.endswith('.'+h) for h in value)); fields=('url',)
            elif name=='include_subdomains': continue
            elif name=='path_prefix': ok=p.path==value.rstrip('/') or p.path.startswith(value.rstrip('/')+'/'); fields=('url',)
            elif name=='path_regex': ok=bool(re.fullmatch(value,p.path)); fields=('url',)
            elif name in {'site_names','domain_names'}:
                f='site_name' if name=='site_names' else 'domain_name'; ok=source[f].casefold() in [v.casefold() for v in value]; fields=(f,)
            elif name=='description_regex': ok=bool(re.search(value,source['description'],re.I)); fields=('description',)
            else: return ()
            if not ok: return ()
            found.extend(fields)
        return tuple(dict.fromkeys(found))

    @property
    def specificity(self):
        m=self.match or {'hosts':self.hosts,'path_prefix':self.path_prefix,'path_regex':self.path_regex}
        level=4 if m.get('urls') else 3 if m.get('rss_feeds') else 2 if m.get('base_urls') or m.get('path_prefix') or m.get('path_regex') else 1
        return (self.priority,level,len(m.get('path_prefix','')))

    def matches(self,url,page_role):
        # Historical replay callers use the old two-argument interface.
        from .models import KindContext
        return bool(self.evidence({'url':url},KindContext(page_role=page_role)))


def load_kind_rules(path):
    """CK-020-CONFIG: reject malformed policies at startup; no runtime I/O."""
    data=yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(data,dict): raise ValueError('Registry must be a mapping')
    if data.get('version',1) not in {1,2} or set(data)-{'version','rules','patterns'}:
        raise ValueError('Unsupported content-kind registry version/fields')
    canonical={v for k,v in vars(kinds).items() if k.isupper() and isinstance(v,str)}
    result=[]; seen=set()
    for pattern,entries in ((False,data.get('rules',[])),(True,data.get('patterns',[]))):
        if not isinstance(entries,list): raise ValueError('Rules/patterns must be lists')
        for entry in entries:
            if not isinstance(entry,dict) or not isinstance(entry.get('id'),str) or not entry['id'].strip():
                raise ValueError('Each rule requires a nonempty ID')
            if not pattern and data.get('version')==2 and sum(key in entry for key in ('force','hint'))!=1:
                raise ValueError('Version 2 rules require exactly one of force/hint')
            allowed={'id','hosts','kind','family','path_prefix','path_regex','exclude_exact_paths','require','reviewed_on','force','hint','match','priority','rationale','fields','points','text_regex','host_regex'}
            if set(entry)-allowed: raise ValueError('Unknown content-kind rule fields')
            ident=entry['id']; behavior='force' if 'force' in entry else 'hint'
            kind=entry.get(behavior,entry.get('kind',entry.get('family')))
            if ident in seen or kind not in canonical or ('force' in entry and 'hint' in entry):
                raise ValueError('Duplicate rule ID, conflicting behavior or invalid kind')
            match=entry.get('match') or {k:entry[k] for k in ('hosts','path_prefix','path_regex') if k in entry}
            if pattern:
                match={k:entry[k] for k in ('path_regex','text_regex','host_regex','hosts') if k in entry}
                # Regex keys are permitted only in pattern entries.
                if behavior=='force': raise ValueError('Patterns cannot force')
            if not isinstance(match,dict) or not match: raise ValueError('Empty/invalid source rule')
            valid={'hosts','urls','rss_feeds','base_urls','path_prefix','path_regex','include_subdomains','site_names','domain_names','description_regex'}
            if pattern: valid={'hosts','path_regex','text_regex','host_regex'}
            if set(match)-valid: raise ValueError('Unsupported match field')
            if behavior=='force' and not any(match.get(k) for k in ('hosts','urls','rss_feeds','base_urls')):
                raise ValueError('Force requires URL/feed/host scope')
            if behavior=='force' and (not entry.get('rationale') or not entry.get('reviewed_on')):
                raise ValueError('Force requires review evidence')
            if 'include_subdomains' in match and type(match['include_subdomains']) is not bool:
                raise ValueError('include_subdomains must be boolean')
            for k,v in match.items():
                if k.endswith('regex'): re.compile(v)
                if k in {'hosts','urls','rss_feeds','base_urls','site_names','domain_names'} and (not isinstance(v,list) or not v or not all(isinstance(x,str) for x in v)):
                    raise ValueError('Match alternatives must be nonempty string lists')
            for host in match.get('hosts',[]):
                if not re.fullmatch(r'[a-z0-9.-]+',host) or '*' in host: raise ValueError('Invalid host')
            for k in ('urls','rss_feeds','base_urls'):
                if any(not normalize_url(v) for v in match.get(k,[])): raise ValueError('Invalid URL')
            if match.get('path_prefix') and not match['path_prefix'].startswith('/'): raise ValueError('Invalid path prefix')
            fields=tuple(entry.get('fields',['url']))
            if set(fields)-{'url','base_url','rss_feed','site_name','description','domain_name'}: raise ValueError('Unsupported pattern field')
            points=entry.get('points',2); priority=entry.get('priority',0)
            if type(points) is not int or not 0<=points<=2 or type(priority) is not int: raise ValueError('Invalid policy points/priority')
            if entry.get('family','source')!='source' and pattern: raise ValueError('Patterns share source cap')
            require=tuple(entry.get('require',()))
            if set(require)-{'detail_page'}: raise ValueError('Unsupported requirements')
            result.append(SourceRule(ident,kind=kind,match=match,behavior=behavior,priority=priority,
                fields=fields,points=points,pattern=pattern,require=require,
                exclude_exact_paths=tuple(entry.get('exclude_exact_paths',())),
                reviewed_on=str(entry.get('reviewed_on','')),rationale=entry.get('rationale','')))
            seen.add(ident)
    return tuple(result)
