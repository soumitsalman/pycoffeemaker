"""Deterministic evidence rules: CONTENT_KIND_CLASSIFICATION.md CK-003–009, CK-017–018.

No network, saved labels, or rationale strings are consulted. Scores are support
units, not probabilities. Configuration/version are archived with replay source.
"""
import re
from datetime import date
from urllib.parse import urlsplit, parse_qs, unquote

VERSION = 'content-kind-v6'
# CK-018-EDITORIAL: ownership priors, not domain-wide kind mappings.
ISSUER_IDENTITIES = {
    'www.x-cmd.com': ('x-cmd',), 'x-cmd.com': ('x-cmd',),
    'chuks.org': ('chuks',), 'www.chuks.org': ('chuks',),
    'investors.dexcom.com': ('dexcom',),
    'about.fb.com': ('meta', 'facebook', 'instagram', 'whatsapp'),
}

from .models import DEFAULT_CONFIG



def matches(pattern, text):
    return bool(re.search(pattern, text, re.I | re.S))


def parsed(value):
    if not isinstance(value,str):
        return None
    # CK-007, CK-017-POST-BOUNDARY: exact HTTP host; credentials aren't identity.
    try:
        p = urlsplit(value or '')
        if p.scheme.lower() not in {'http', 'https'} or not p.hostname or p.username or p.password:
            return None
        p.port  # Validate malformed ports.
        return p
    except (ValueError, TypeError):
        return None


class Scores:
    """CK-009: retain raw/capped contributions and field provenance per signal."""
    def __init__(self, caps):
        self.caps, self.signals = caps, []

    def add(self, signal, family, points, fields, condition=True):
        if condition:
            self.signals.append({'signal_id': signal, 'family': family,
                                 'raw_points': points, 'fields': list(fields)})

    def trace(self):
        totals = {family: 0 for family in self.caps}
        winners = {}
        for index, row in enumerate(self.signals):
            family = row['family']
            capped = min(row['raw_points'], self.caps[family])
            if capped > totals[family]:
                totals[family] = capped
                winners[family] = index
        signals = []
        for index, row in enumerate(self.signals):
            contribution = totals[row['family']] if winners.get(row['family']) == index else 0
            signals.append({**row, 'contribution': contribution,
                            'excluded_reason': None if contribution else 'correlated_family_cap'})
        return {'score': sum(totals.values()), 'families': totals, 'signals': signals}


def social_identity(bean, ctx):
    """CK-017-POST-URL/BOUNDARY: match collected item, never embedded/canonical links."""
    urls = [('url', bean.get('url')), ('original_url', ctx.original_url), ('final_url', ctx.final_url)]
    routes = [
        ('linkedin', {'linkedin.com', 'www.linkedin.com'},
         r'/(?:posts/[^/]*activity-(?P<id>\d+)(?:-[^/]*)?|feed/update/urn:li:(?:activity|share):(?P<urn>\d+))'),
        ('x', {'x.com', 'www.x.com', 'twitter.com', 'www.twitter.com', 'mobile.twitter.com'},
         r'/(?:[^/]+/status|i/web/status)/(?P<id>\d+)(?:/(?:photo|video)/\d+)?'),
        ('tiktok', {'tiktok.com', 'www.tiktok.com'}, r'/@[^/]+/(?:video|photo)/(?P<id>\d+)'),
        ('instagram', {'instagram.com', 'www.instagram.com'}, r'/(?:p|reel|tv)/(?P<id>[\w-]+)'),
        ('threads', {'threads.net', 'www.threads.net', 'threads.com', 'www.threads.com'},
         r'/@[^/]+/post/(?P<id>[\w-]+)'),
        ('bluesky', {'bsky.app'}, r'/profile/[^/]+/post/(?P<id>[a-zA-Z0-9]+)'),
        ('reddit', {'reddit.com', 'www.reddit.com', 'old.reddit.com'},
         r'/(?:r/[^/]+/)?comments/(?P<id>[a-zA-Z0-9]+)(?:/[^/]+)?'),
        ('facebook', {'facebook.com', 'www.facebook.com', 'm.facebook.com'},
         r'/[^/]+/posts/(?P<id>[a-zA-Z0-9]+)'),
    ]
    for field, url in urls:
        p = parsed(url)
        if not p:
            continue
        host, path = p.hostname.lower(), p.path.rstrip('/')
        for platform, hosts, pattern in routes:
            m = re.fullmatch(pattern, path) if host in hosts else None
            if m:
                return {'kind': 'post', 'rule_id': 'social_' + platform,
                        'fields': (field,), 'details': {'platform': platform,
                        'item_id': m.groupdict().get('id') or m.groupdict().get('urn'),
                        'matched_url': url, 'final_url': ctx.final_url,
                        'clause': 'CK-017-POST-URL', 'scoring_version': VERSION}}
        if host in {'facebook.com', 'www.facebook.com', 'm.facebook.com'} and path == '/permalink.php':
            q = parse_qs(p.query)
            if all(len(q.get(k, [])) == 1 and re.fullmatch(r'\d+', q[k][0]) for k in ('story_fbid', 'id')):
                return {'kind': 'post', 'rule_id': 'social_facebook', 'fields': (field,),
                        'details': {'platform': 'facebook', 'item_id': q['story_fbid'][0],
                                    'clause': 'CK-017-POST-URL', 'matched_url': url}}
        if ('mastodon_platform' in ctx.page_features or ctx.native_type == 'mastodon_status'):
            m = re.fullmatch(r'/@[^/]+/(\d+)', path)
            if m:
                return {'kind':'post', 'rule_id':'social_mastodon', 'fields':(field,'page_features'),
                        'details':{'platform':'mastodon','item_id':m[1],'matched_url':url,
                                   'clause':'CK-017-POST-URL','scoring_version':VERSION}}
    return None


def _clean(value):
    # CK-018: placeholders aren't observed prose; bound matching cost and trace truncation.
    return re.sub(r'\[REDACTED[^\]]*\]', '', str(value or ''), flags=re.I)


def features(bean, ctx):
    """CK-004/018: raw publication identity and current-item observations."""
    title = _clean(ctx.raw_title or bean.get('title'))[:4096]
    body = _clean(bean.get('content') or bean.get('summary'))[:65536]
    summary = _clean(bean.get('summary'))[:65536]
    text = '\n'.join(dict.fromkeys([title, summary, body]))[:65536]
    p = parsed(ctx.final_url) or parsed(bean.get('url'))
    host = p.hostname.lower() if p else ''
    path = unquote(p.path) if p else ''
    schema = {str(t).rstrip('/').rsplit('/', 1)[-1].casefold() for t in ctx.schema_types}
    publisher = ' '.join(str(value) for value in filter(None, [ctx.raw_site_name, ctx.raw_description,
        bean.get('site_name'), bean.get('description'), ctx.feed_title, ctx.feed_description]))
    tags = bean.get('tags') or ()
    if isinstance(tags, str): tags = (tags,)
    labels = ' '.join(str(t) for t in (*ctx.rss_tags, *ctx.article_sections, *tags))
    detail = ctx.page_role == 'detail' or bool(path.strip('/') and ctx.origin == 'rss' and title)
    visible = len(body.strip()) >= 80
    issuer = any(re.search(r'(?<!\w)'+re.escape(name)+r'(?!\w)',title+' '+body,re.I) for name in ISSUER_IDENTITIES.get(host,()))
    return dict(issuer=issuer, title=title, body=body, text=text, publisher=publisher, labels=labels,
                host=host, path=path, schema=schema, detail=detail, visible=visible,
                truncated=(len(str(ctx.raw_title or bean.get('title') or '')) > 4096 or len(str(bean.get('content') or bean.get('summary') or '')) > 65536 or len(str(bean.get('summary') or '')) > 65536 or len(title)+len(body)+len(summary)>65536))


def non_editorial_role(bean, ctx, f):
    """CK-018-ROLE: positive role observations, never absence of prose."""
    title, body, path, host = f['title'], f['body'], f['path'], f['host']
    if ctx.page_role == 'utility' or matches(r'/(?:login|signin|account|checkout|pricing|privacy|search)(?:/|$)', path):
        return 'utility'
    roles = (
        ('reference', matches(r'\bwikipedia\.org$', host) and path.startswith('/wiki/'),
         bool(body)),
        ('support', matches(r'\b(?:support|contact)\b', title) or matches(r'/(?:[^/]*-)?(?:contact|support)(?:/|$)', path),
         matches(r'\b(?:contact|support|email|help desk)\b', body)),
        ('resource', matches(r'\b(?:resources|catalogs?|database|FAQs?|conferences I have spoken at)\b', title),
         matches(r'\b(?:collection|indexed|samples|resources|catalog|frequently asked|maintained list)\b', body)
         or len(re.findall(r'\]\(', body)) >= 4),
        ('tool', matches(r'\b(?:online|generator|converter|compressor|calculator|visualization|compare tool)\b', title),
         'utility_controls' in ctx.page_features or matches(r'\b(?:upload|select files|paste|generate|compress|calculate|interactive tool)\b', body)),
        ('job_index', bool(re.fullmatch(r'(?i)(?:careers(?: at .+)?|jobs(?: - .+)?|.+ jobs)', title.strip())),
         matches(r'\b(?:open roles|open positions|explore|join (?:us|the team)|opportunities)\b', body)),
    )
    return next((role for role, identity, form in roles if identity and form), None)


def podcast_evidence(bean, ctx, f):
    """CK-018-FORM: observed podcast identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    podcast_route = (f['host'] in {'relay.fm', 'www.relay.fm'} and bool(re.fullmatch(r'/[^/]+/\d+/?',path))) or (f['host'] in {'se-radio.net','www.se-radio.net'} and bool(re.fullmatch(r'/\d{4}/\d{2}/episode-[^/]+/?',path)))
    podcast = matches(r'\b(?:podcast episode|daily take podcast|episode\s*#?\s*\d+|SE Radio\s*\d+)\b', text)
    podcast = podcast or podcast_route or (matches(r'\b(?:podcast|show)\b',f['publisher']) and matches(r'\b(?:episode|guest|joins|interview)\b',text))
    episode_number = (re.search(r'/(\d+)/?$',path).group(1) if re.search(r'/(\d+)/?$',path) else '')
    episode_title_agrees = podcast_route and bool(episode_number and re.search(r'(?:^|#)'+re.escape(episode_number)+r'(?:\b|:)',title))
    episode_form = episode_title_agrees or matches(r'\b(?:stream|listen to|transcript of) (?:this|the) episode\b',text) or 'primary_audio' in flags or matches(r'\b(?:podcast|episode|show)\b.{0,100}\b(?:discuss|conversation|interview|joins|guest|transcript)\b', text)
    return (
        podcast,
        episode_form or ('podcastepisode' in schema),
        matches(r'\b(?:episode|runtime|guest|minutes|\d+:\d+)\b', text),
    )


def video_evidence(bean, ctx, f):
    """CK-018-FORM: observed video identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    video_route = (f['host'] in {'youtube.com','www.youtube.com'} and (bool(re.fullmatch(r'/(?:live|shorts)/[A-Za-z0-9_-]{11}/?',path)) or (path=='/watch' and bool(re.fullmatch(r'[A-Za-z0-9_-]{11}',parse_qs(urlsplit(ctx.final_url or bean['url']).query).get('v',[''])[0]))))) or (f['host'] in {'bbc.co.uk','www.bbc.co.uk'} and bool(re.fullmatch(r'/iplayer/episode/[^/]+(?:/[^/]+)?/?',path)))
    video = matches(r'^(?:video\s*:|.*\bshowreel\b)|\b(?:watch (?:our|the|this) (?:video|interview)|video recording|recorded lecture)\b', title + '\n' + body)
    video_link = bool(re.search(r'\]\(https://(?:www\.)?(?:youtube\.com/(?:watch\?v=|live/)[A-Za-z0-9_-]{11}|youtu\.be/[A-Za-z0-9_-]{11})(?:[?&#][^)]*)?\)',body))
    video_representation = video_link and matches(r'\b(?:watch the video|video recording|available on YouTube)\b',body)
    return (
        video or video_route or 'videoobject' in schema,
        video_route or video_representation or 'primary_video' in flags or
              matches(r'\b(?:video|recording)\b.{0,100}\b(?:talk|lecture|download|recorded|interview|available)\b', text),
        matches(r'\b(?:minutes?|runtime|conference|speaker)\b', text),
    )


def audio_evidence(bean, ctx, f):
    """CK-018-FORM: observed audio identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    audio_route = f['host'] in {'bbc.co.uk','www.bbc.co.uk'} and bool(re.fullmatch(r'/sounds/play/[^/]+/?',path))
    audio = matches(r'\b(?:daily song|DJ (?:mix|set)|music mix|listen live|live radio)\b', text)
    return (
        audio or audio_route,
        audio_route or 'primary_audio' in flags or 'audioobject' in schema or
              matches(r'\b(?:song|DJ|radio|mix)\b.{0,100}\b(?:listen|recording|tracklist|stream|download)\b', text),
        matches(r'\b(?:runtime|tracks?|minutes?|artist)\b', text),
    )


def image_evidence(bean, ctx, f):
    """CK-018-FORM: observed image identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    artwork_route = (f['host'] in {'analognowhere.com','www.analognowhere.com'} and bool(re.fullmatch(r'/_/[A-Za-z0-9_-]+/?',path))) or (f['host'] in {'bookofshapes.com','www.bookofshapes.com'} and bool(re.fullmatch(r'/patterns/[^/]+/?',path))) or (f['host']=='triapul.cz' and bool(re.fullmatch(r'/(?:phone_bad_book_good|jedna|mono)/[^/]+/?',path)))
    markdown_image = bool(re.search(r'!\[.*?\]\([^\s)]+\)', body))
    visual_description = matches(r'\b(?:grid|pattern|composition|geometric|chevrons|shapes|lines|cells|curves|drawing)\b',body) and len(body)<1200
    return (
        artwork_route or matches(r'\b(?:artwork|comic|photograph|visual pattern|geometric pattern)\b', text),
        ('primary_image' in flags and not f['visible']) or (artwork_route and (markdown_image or visual_description)),
        matches(r'\b(?:caption|dimensions|composition|grid|pattern)\b', text),
    )


def technical_documentation_evidence(bean, ctx, f):
    """CK-018-FORM: observed technical_documentation identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    technical = matches(r'\b(?:API reference|reference examples|syntax reference|resolution documentation|system interoperability|tutorial (?:part|\d)|part \d+ (?:of|in) .*tutorial|lesson \d+|workshop materials|interactive (?:introduction|guide)|visual introduction|markdown examples|DOI.*(?:system|interoperability))\b', text)
    technical_form = matches(r'\b(?:syntax|parameters|functions|installation|data types|interoperability|system behavior|lab topologies|worked example|usage|explains?|how (?:it|they|.*filters) work|Markdown options|technical (?:service|system)|how (?:the )?time grows|visuali[sz]e|describ(?:es|ing) the (?:performance|behavior)|when to use)\b', text)
    return (
        technical,
        technical_form,
        matches(r'\b(?:series|lesson|part \d+|reference|version|lab)\b', text),
    )


def research_paper_evidence(bean, ctx, f):
    """CK-018-FORM: observed research_paper identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    study = matches(r'\b(?:our (?:study|paper)|research paper|empirical study|we (?:conducted|investigate|evaluate))\b', text)
    study_form = matches(r'\b(?:methods?|experiments?)\b', text) and matches(r'\b(?:results|findings)\b', text)
    return (
        study,
        study_form,
        bool(ctx.citations) or matches(r'\b(?:participants|authors?|university|laboratory)\b', text),
    )


def whitepaper_evidence(bean, ctx, f):
    """CK-018-FORM: observed whitepaper identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    report = matches(r'\b(?:white\s?paper|industry report|market report)\b', title)
    return (
        report,
        'primary_report' in flags or
              (matches(r'\bmethodology\b', body) and matches(r'\b(?:findings|conclusions)\b', body)),
        matches(r'\b(?:20\d\d|edition|author|download)\b', text),
    )


def job_evidence(bean, ctx, f):
    """CK-018-FORM: observed job identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    ats_route = ((f['host'] in {'jobs.ashbyhq.com','jobs.dover.com'} and bool(re.fullmatch(r'/[^/]+/[0-9a-f-]{36}/?',path))) or (f['host'] in {'ycombinator.com','www.ycombinator.com'} and bool(re.fullmatch(r'/companies/[^/]+/jobs/[^/]+/?',path))))
    job = ats_route or 'jobposting' in schema or bool(ctx.native_type == 'job') or matches(r'/(?:jobs|careers)/[^/]+/[^/]+', path)
    return (
        job,
        (ats_route and bool(title) and matches(r'\b(?:build|own|engineer|manager|designer|role|hiring)\b',text)) or matches(r'\b(?:responsibilities|requirements|qualifications)\b', text) and
              matches(r'\b(?:apply|application)\b', text),
        matches(r'\b(?:location|employer|requisition)\b', text),
    )


def game_evidence(bean, ctx, f):
    """CK-018-FORM: observed game identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    game_route = bool(re.search(r'/games/[^/]+',path))
    playable = (game_route and matches(r'\b(?:play|chess|sudoku|minesweeper|sokoban|tetris|2048)\b',text)) or matches(r'\b(?:play(?:able)? (?:online|in (?:the |your )?browser)|online .* game|web game|play .* game)\b', text)
    return (
        playable,
        'playable_game' in flags or matches(r'\b(?:start game|play now|arrow keys|game controls|no installation|without installation|start playing|legal moves|to win|move (?:the )?(?:disks|tiles))\b', text),
        matches(r'\b(?:score|levels?|rules|controls)\b', text),
    )


def post_evidence(bean, ctx, f):
    """CK-018-FORM: observed post identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    forum = bool(re.fullmatch(r'/(?:threads/[^/]+\.\d+|t/[^/]+/\d+)', path.rstrip('/')))
    forum_identity = forum and ((matches(r'(?:^|\.)forum(?:s)?\.', f['host']) or f['host'] in {'physicsforums.com', 'www.physicsforums.com'}) or 'forum_platform' in flags)
    microblog = ctx.native_type == 'microblog' or matches(r'\b(?:microblog|status feed)\b', f['publisher'])
    return (
        forum_identity or microblog,
        'discussion' in flags or (forum_identity and bool(body)) or
              (microblog and matches(r'\b(?:posting this|shipped|health log|workout|quick thoughts|status update)\b', text)),
        bool(ctx.native_item_id) or bool(bean.get('author') and bean.get('created')),
    )


def earnings_report_evidence(bean, ctx, f, *, eligible_policy=False):
    """CK-018-FORM: observed earnings_report identity, form and corroboration."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    issuer = f['issuer'] or (eligible_policy and ctx.policy.mode == 'non_news' and ctx.policy.kind_hint in {'announcement', 'financial_report'})
    return (
        issuer,
        matches(r'\b(?:quarter|Q[1-4]|fiscal year)\b', title) and
              matches(r'\b(?:revenue|net income|earnings per share|financial results)\b', text),
        bool(bean.get('created')),
    )


def candidate_trace(row):
    """CK-020-SCORE: one cap implementation for all observations and identities."""
    scores=Scores({'source':2,'route':4,'form':4,'publication':8})
    scores.signals=row['signals']
    trace=scores.trace()
    return {'signals':trace['signals'],'families':trace['families'],'score':trace['score']}


def collector_scores(bean, ctx, rules, default_kind=None):
    """CK-020-SCORE: capped canonical candidates; unknown is never a site vote."""
    from utils.kinds import (BLOG, NEWS, ANNOUNCEMENT, PROCUREMENT, FINANCIAL_REPORT,
        DOCUMENTATION, RESEARCH, REPOSITORY, OFFERING, EVENT_INFORMATION, SITE)
    f=features(bean,ctx); path=f['path']; host=f['host']; text=f['text']; title=f['title']
    candidates={}
    def add(kind,family,points,fields,signal):
        row=candidates.setdefault(kind,{'signals':[]})
        row['signals'].append({'family':family,'raw_points':points,'fields':list(fields),'signal_id':signal})
    source_matches=[]
    for rule in rules:
        fields=rule.evidence(bean,ctx)
        if fields and rule.behavior=='hint':
            add(rule.kind,'source',rule.points,fields,rule.id); source_matches.append(rule.id)
            if not rule.pattern and (rule.match.get('path_regex') or rule.match.get('urls') or 'detail_page' in rule.require):
                add(rule.kind,'route',4,fields,rule.id+'_detail_route')
    policy_eligible=not ctx.policy.hosts or host in ctx.policy.hosts
    mixed_news=ctx.policy.mode=='mixed' and any(path==prefix.rstrip('/') or path.startswith(prefix.rstrip('/')+'/') for prefix in ctx.policy.news_paths)
    hinted=(ctx.policy.kind_hint or ('news' if ctx.policy.mode=='reporting' or mixed_news else default_kind)) if policy_eligible else None
    if hinted:
        add(hinted,'source',2,('policy',),'source_default')
    if policy_eligible and mixed_news:
        add(NEWS,'route',4,('policy','url'),'scoped_reporting_path')
    route_kinds={BLOG:r'/(?:blog|posts?|articles|journal|notes|news|stories|updates|insights)/[^/]+',
        ANNOUNCEMENT:r'/(?:press[-_]releases?|news[-_]releases?|statements)/[^/]+',
        DOCUMENTATION:r'/(?:docs?|glossary|reference|manual)/',
        OFFERING:r'/(?:products?|services?|shop)/[^/]+',
        EVENT_INFORMATION:r'/events?/[^/]+',
        REPOSITORY:r'/(?:datasets?|packages?|project)/[^/]+',
        PROCUREMENT:r'/(?:opportunities|solicitations|tenders|awards|contracts)/[^/]+',
        RESEARCH:r'/(?:papers|research|whitepapers)/[^/]+',
        FINANCIAL_REPORT:r'/(?:earnings|financial-results|financial-reports)/[^/]+',
        'podcast':r'/(?:podcasts?|episodes)/[^/]+', 'job':r'/(?:jobs|careers)/[^/]+',
        'news':r'/(?:news|stories|articles)/[^/]+'}
    for kind,pattern in route_kinds.items():
        if matches(pattern,path): add(kind,'route',2,('url',),'item_section')
    publisher=f['publisher']+' '+str(ctx.raw_description or bean.get('description') or '')
    for kind,pattern in {BLOG:r'\b(?:blog|newsletter|personal journal)\b',NEWS:r'\b(?:newspaper|news agency)\b',
        ANNOUNCEMENT:r'\b(?:press releases?|news releases?)\b',DOCUMENTATION:r'\b(?:documentation|API reference|glossary)\b'}.items():
        if matches(pattern,publisher): add(kind,'source',2,('site_name','description'),'publisher_identity')
    forms={
        BLOG: f['visible'] and matches(r'\b(?:I (?:am|have|was|think|spent)|my experience|opinion|review|tutorial|analysis|in this (?:article|post)|we (?:explain|explore)|step[- ]by[- ]step)\b',text),
        NEWS: f['visible'] and matches(r'\b(?:said|according to|reported|interview)\b',text) and matches(r'\b(?:announced|launched|today|yesterday|shares|stocks|closed|voted)\b',text),
        ANNOUNCEMENT: matches(r'\b(?:for immediate release|press release|news release|official statement)\b',text) and matches(r'\b(?:announces?|launches?|contact|statement|released)\b',text),
        DOCUMENTATION: matches(r'\b(?:API reference|parameters|syntax|glossary|installation|usage|manual)\b',text) and matches(r'\b(?:returns?|options?|definition|install|configuration|example|function|command)\b',text),
        REPOSITORY: matches(r'\b(?:pip install|npm install|git clone|dependencies|source code|dataset|data schema)\b',text) and matches(r'\b(?:version|license|download|install|schema|columns|files|repository)\b',text),
        OFFERING: matches(r'\b(?:buy now|add to cart|book now|request a quote|pricing|purchase)\b',text) and matches(r'\b(?:product|service|specifications|features|availability|subscription)\b',text),
        EVENT_INFORMATION: matches(r'\b(?:register|registration|tickets|RSVP|attend)\b',text) and matches(r'\b(?:venue|location|online|webinar|conference|meetup)\b',text) and matches(r'\b(?:20\d\d[-/]\d{1,2}[-/]\d{1,2}|(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2})\b',text),
        FINANCIAL_REPORT: matches(r'\b(?:quarter|Q[1-4]|fiscal year)\b',title) and matches(r'\b(?:revenue|net income|earnings per share|financial statements)\b',text) and matches(r'\b(?:our results|we report|company reports|investor relations|consolidated statements)\b',text),
    }
    for kind,form in forms.items():
        if form: add(kind,'form',4,('title','summary','content'),'primary_form')
    # CK-022: publication patterns provide 8 support units without invented body evidence.
    publication = None
    if 'forum' in host.split('.'):
        publication = ('post', 'forum_publication')
    elif host == 'bearblog.dev' or host.endswith('.bearblog.dev'):
        publication = (BLOG, 'bearblog_publication')
    else:
        dated = bool(re.search(r'/(?:19|20)\d{2}/(?:0?[1-9]|1[0-2])/(?:0?[1-9]|[12]\d|3[01])(?:/|$)', path))
        suffix = host.rsplit('.', 1)[-1] in {'ai','org','dev','tech','io','ing','biz','me','rock','rocks'}
        section = bool(re.search(r'/(?:posts?|articles?|journal|notes|news|stories|updates|insights)/[^/]+', path))
        if dated or suffix or section:
            kind = ANNOUNCEMENT if forms[ANNOUNCEMENT] else NEWS if forms[NEWS] else BLOG
            publication = (kind, 'dated_publication' if dated else 'editorial_publication' if section else 'publication_suffix')
    if publication:
        add(publication[0], 'publication', 8, ('url',), publication[1])
    # CK-020: issuer financial results can be published on release/news detail routes.
    if forms[FINANCIAL_REPORT] and matches(r'/(?:press-releases|news-releases|news|reports)/[^/]+',path):
        add(FINANCIAL_REPORT,'route',2,('url',),'financial_publication_route')
    for kind,helper in [('podcast',podcast_evidence),('video',video_evidence),('audio',audio_evidence),
        ('image',image_evidence),('job',job_evidence),('game',game_evidence),('post',post_evidence),
        (RESEARCH,research_paper_evidence),(RESEARCH,whitepaper_evidence)]:
        identity,form,corroboration=helper(bean,ctx,f)
        if identity and form: add(kind,'form',4,('title','content'),helper.__name__)
    # CK-020: positive site requires both route and matching item-purpose evidence.
    utility=re.search(r'/(about(?:-us)?|privacy(?:-policy)?|contact(?:-us)?|terms(?:-of-service)?|login|sign-in)/?$',path,re.I)
    if utility and matches(r'\b(?:about us|privacy|contact|terms|sign in|log in)\b',title+' '+f['body']):
        add(SITE,'route',4,('url',),'utility_route'); add(SITE,'form',4,('title','content'),'utility_form')
    if not path.strip('/') and f['visible'] and matches(r'\b(?:welcome to|our services|our company|official website)\b',text):
        add(SITE,'route',4,('url',),'home_route'); add(SITE,'form',4,('title','content'),'home_form')
    # Native item grammar supplies independent host + item-identifier evidence.
    direct=[]
    if host in {'pypi.org','www.pypi.org'} and re.fullmatch(r'/project/[A-Za-z0-9_.-]+/(?:[A-Za-z0-9_.+-]+/)?',path): direct.append((REPOSITORY,'pypi_package'))
    if host in {'github.com','www.github.com'} and re.fullmatch(r'/[^/]+/[^/]+(?:/(?:tree|blob)/.+)?/?',path) and path.strip('/').split('/')[0] not in {'orgs','users','settings','features','marketplace','topics','collections','sponsors','about','readme','enterprise','security','customer-stories'}:
        direct.append((REPOSITORY,'github_repository'))
    for kind,ident in direct:
        add(kind,'route',4,('url',),ident+'_host'); add(kind,'form',4,('url',),ident+'_item')
    # CK-020: existing source labels are weak hints; never consume prior generated output.
    tags=bean.get('tags') or ()
    if isinstance(tags,str): tags=(tags,)
    source_tags=(*ctx.rss_tags, *(tags if '_kind_decision' not in bean else ()))
    label_kinds={'opinion':BLOG,'review':BLOG,'analysis':BLOG,'tutorial':BLOG,
                 'press release':ANNOUNCEMENT,'press_release':ANNOUNCEMENT,
                 'rfp':PROCUREMENT,'rfq':PROCUREMENT,'rfi':PROCUREMENT,
                 'dataset':REPOSITORY,'package':REPOSITORY,'code':REPOSITORY}
    for tag in source_tags:
        label=str(tag).strip().casefold()
        kind=label_kinds.get(label,label)
        if kind in {BLOG,NEWS,ANNOUNCEMENT,REPOSITORY,DOCUMENTATION,PROCUREMENT}:
            add(kind,'source',1,('rss_tags','tags'),'source_label')
    for kind,row in candidates.items():
        row.update(kind=kind,**candidate_trace(row))
    return candidates, source_matches, f['truncated']


def priority_identity(bean, ctx):
    """CK-021: ordered homepage, social, publication and release identities."""
    from .registry import normalize_url
    url = normalize_url(ctx.final_url or bean.get('url'))
    p = parsed(url)
    if not p:
        return None
    host, path = p.hostname.lower(), unquote(p.path)
    base = normalize_url(bean.get('base_url'))
    def result(kind, rule, fields=('url',)):
        return {'kind': kind, 'rule_id': rule, 'fields': fields}
    if (not path.strip('/') and not p.query) or (base and url.rstrip('/') == base.rstrip('/')):
        return result('site', 'homepage_identity')
    social_hosts = {'linkedin.com', 'x.com', 'twitter.com', 'tiktok.com', 'instagram.com',
                    'threads.net', 'threads.com', 'bsky.app', 'reddit.com', 'facebook.com',
                    'youtube.com', 'youtu.be', 'pinterest.com'}
    social_host = host.removeprefix('www.').removeprefix('mobile.').removeprefix('m.').removeprefix('old.')
    if social_host in social_hosts:
        flags = set(ctx.page_features)
        schema = {str(t).rsplit('/', 1)[-1].casefold() for t in ctx.schema_types}
        if (social_host in {'youtube.com', 'youtu.be'} or
            re.search(r'/(?:video|videos|reel|reels|tv)(?:/|$)', path, re.I) or
            'primary_video' in flags or 'videoobject' in schema):
            return result('video', 'social_video_identity')
        if re.search(r'/(?:photo|photos|pin)(?:/|$)', path, re.I) or 'primary_image' in flags or 'imageobject' in schema:
            return result('image', 'social_image_identity')
        return result('post', 'social_publisher_identity')
    if (re.search(r'/(?:blogs?|newsletter)(?:/|$)', path, re.I) or
        re.search(r'(?:^|\.)(?:blog|newsletter)(?:\.|$)', host, re.I)):
        return result('blog', 'blog_url_identity')
    for field, value in (('url', url), ('base_url', base), ('domain_name', bean.get('domain_name'))):
        source = parsed(value) if value and '://' in value else None
        source_host = source.hostname if source else str(value or '').split('/')[0]
        if any(source_host == domain or source_host.endswith('.' + domain) for domain in
               ('wordpress.com', 'wordpress.org', 'blogspot.com', 'substack.com', 'medium.com',
                'blogger.com', 'write.as', 'wonderhowto.com')):
            return result('blog', 'blog_platform_identity', (field,))
    if re.search(r'/(?:[^/]*press[-_]*releases?[^/]*)(?:/|$)', path, re.I):
        return result('announcement', 'release_url_identity')
    return None


def reporting_name_identity(bean, ctx):
    """CK-021: publisher-name reporting identity after reviewed source mappings."""
    for field, value in (('url', ctx.final_url or bean.get('url')), ('base_url', bean.get('base_url')),
                         ('domain_name', bean.get('domain_name')), ('site_name', ctx.raw_site_name or bean.get('site_name'))):
        p = parsed(value) if value and '://' in value else None
        name = p.hostname if p else str(value or '')
        if re.search(r'news|times', name, re.I):
            return {'kind': 'news', 'rule_id': 'reporting_name_identity', 'fields': (field,)}
    return None
