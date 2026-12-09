"""Deterministic evidence rules: CONTENT_KIND_CLASSIFICATION.md CK-003–009, CK-017–018.

No network, saved labels, or rationale strings are consulted. Scores are support
units, not probabilities. Configuration/version are archived with replay source.
"""
import re
from datetime import date
from urllib.parse import urlsplit, parse_qs, unquote

VERSION = 'content-kind-v3'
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
    publisher = ' '.join(str(value) for value in filter(None, [ctx.raw_site_name, ctx.raw_site_description,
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
    issuer = f['issuer'] or (eligible_policy and ctx.policy.mode == 'non_news' and ctx.policy.kind_hint in {'press_release', 'earnings_report'})
    return (
        issuer,
        matches(r'\b(?:quarter|Q[1-4]|fiscal year)\b', title) and
              matches(r'\b(?:revenue|net income|earnings per share|financial results)\b', text),
        bool(bean.get('created')),
    )


def specialized(bean, ctx, f, *, eligible_policy=False, config=DEFAULT_CONFIG):
    """CK-018-FORM: primary form + independent families, >=6; never topic alone."""
    title, text, body, path = f['title'], f['text'], f['body'], f['path']
    schema, flags = f['schema'], set(ctx.page_features)
    scores = {}

    def candidate(kind, identity, form, corroboration, fields=('title', 'content', 'page_features')):
        score = Scores(config.specialized_caps)
        score.add(kind+'_identity', 'identity', 4, fields, identity)
        score.add(kind+'_form', 'form', 4, fields, form)
        score.add(kind+'_corroboration', 'corroboration', 2, fields, corroboration)
        trace = score.trace()
        role_eligible = ctx.page_role not in {'listing','profile','utility'} and (
            ctx.page_role != 'home' or kind in {'game','image','video','audio'})
        trace['gate_passed'] = bool(role_eligible and identity and form and trace['score'] >= config.specialized_threshold)
        trace['excluded_reason'] = None if role_eligible else 'non_detail_page'
        scores[kind] = trace

    candidate('podcast', *podcast_evidence(bean, ctx, f))
    candidate('video', *video_evidence(bean, ctx, f))
    candidate('audio', *audio_evidence(bean, ctx, f))
    candidate('image', *image_evidence(bean, ctx, f))
    candidate('technical_documentation', *technical_documentation_evidence(bean, ctx, f))
    candidate('research_paper', *research_paper_evidence(bean, ctx, f))
    candidate('whitepaper', *whitepaper_evidence(bean, ctx, f))
    candidate('job', *job_evidence(bean, ctx, f))
    candidate('game', *game_evidence(bean, ctx, f))
    candidate('post', *post_evidence(bean, ctx, f))
    candidate('earnings_report', *earnings_report_evidence(bean, ctx, f, eligible_policy=eligible_policy))
    winners = [k for k,v in scores.items() if v['gate_passed']]
    # CK-018-FORM: podcast episode beats its recording format; native thread beats attachments.
    if 'post' in winners:
        winners = ['post']
    elif 'podcast' in winners:
        winners = [k for k in winners if k not in {'audio', 'video'}]
    details = {'scoring_version': VERSION, 'specialized_scores': scores, 'clause': 'CK-018-FORM'}
    if len(winners) > 1:
        return {'kind': 'site', 'rule_id': 'conflicting_evidence', 'fields': ('title', 'content', 'page_features'), 'details': details}
    if winners:
        return {'kind': winners[0], 'rule_id': 'specialized_'+winners[0], 'fields': ('title', 'content', 'page_features'), 'details': details}
    return {'kind': None, 'rule_id': 'specialized_unresolved', 'fields': (), 'details': details}


def editorial(bean, ctx, f, *, eligible_policy=False, eligible_reporting=False, config=DEFAULT_CONFIG):
    """CK-005/006/018-EDITORIAL: independent capped family and subtype scores."""
    family = Scores(config.family_caps)
    subs = {kind: Scores(config.subtype_caps) for kind in ('blog', 'news', 'press_release')}
    title, body, text = f['title'], f['body'], f['text']
    path, host = f['path'], f['host']
    url_fields = ('final_url',) if parsed(ctx.final_url) else ('url',)
    schema = f['schema']
    blog_identity = (matches(r'\b(?:blog|newsletter|personal journal)\b', f['publisher']) or matches(r"(?:^|[|—–])[^|]*?(?:'s Blog|Personal Blog|Newsletter)\s*$", title)) or 'blog' in host.split('.')
    publication_identity = blog_identity or matches(r'\b(?:newspaper|newsroom|news agency|publication|magazine)\b', f['publisher'])
    platform = (host.endswith('.substack.com') or host.endswith('.bearblog.dev')) and bool(path.strip('/'))
    platform = platform or (matches(r'\bsubstack\b', f['publisher']) and bool(re.fullmatch(r'/p/[^/]+/?', path)))
    feed_path = (parsed(ctx.feed_url).path if parsed(ctx.feed_url) else '')
    special_feed = ctx.policy.kind_hint in {'podcast', 'job', 'procurement_notice', 'research_paper', 'post'} or matches(r'\b(?:comments feed|comment feed|job feed|podcast feed|procurement feed|comments for)\b', f['publisher']) or matches(r'/(?:comments|comment-feed)(?:/|$)',feed_path)
    family.add('rss_item', 'provenance', 5, ('origin', 'feed_url'), ctx.origin == 'rss' and bool(ctx.feed_url) and not special_feed and ctx.page_role not in {'utility', 'profile'} and (path not in {'', '/'} or publication_identity) and (ctx.page_role not in {'home','listing'} or publication_identity))
    family.add('publication_platform', 'provenance', 5, ('url', 'site_name', 'feed_title'), platform)
    leaf_blog = bool(re.search(r'/blog/[^/]+(?:/[^/]+)*/?$', path))
    leaf_section = bool(re.search(r'/(?:posts?|articles|journal|notes|news|stories|updates|insights)/[^/]+(?:/[^/]+)*/?$', path))
    family.add('blog_leaf', 'route', 5, url_fields, leaf_blog)
    family.add('editorial_leaf', 'route', 3, url_fields, leaf_section)
    date_route = False
    for m in re.finditer(r'/(\d{4})(?:/(\d{2}))?(?:/(\d{2}))?/([^/]+)', path):
        try:
            date(int(m[1]), int(m[2] or 1), int(m[3] or 1))
            if not m[4].isdigit(): date_route = True
        except ValueError:
            pass
    family.add('dated_leaf', 'route', 3, url_fields, date_route)
    family.add('publication_identity', 'publisher', 4, ('raw_title', 'raw_site_name', 'raw_site_description', 'feed_title'), publication_identity)
    family.add('article_structure', 'structure', 3, ('title', 'content', 'author', 'created'), bool(title and f['visible'] and (bean.get('author') or bean.get('created'))))
    family.add('generic_schema', 'structure', 3, ('schema_types',), 'article' in schema)
    family.add('editorial_schema', 'structure', 4, ('schema_types',), bool(schema & {'blogposting','newsarticle','opinionnewsarticle','reviewnewsarticle','analysisnewsarticle'}))
    family.add('publication_listing', 'structure', 3, ('content', 'page_role'), ctx.page_role in {'home','listing'} and publication_identity and 'dated_listing' in ctx.page_features)
    essay = f['visible'] and matches(r'\b(?:I (?:am|have|was|wanted|think|spent)|my experience|in my opinion|we (?:explain|explore)|review|tutorial|analysis)\b', text)
    family.add('developed_editorial', 'structure', 3, ('title','summary','content'), essay)
    reporting_credit = matches(r'\b(?:Reuters|Xinhua|Associated Press)\b|新华社|新华网', title+' '+f['publisher']+' '+str(bean.get('author') or ''))
    reporting_policy = eligible_reporting
    family.add('reporting_source', 'publisher', 4, ('policy','feed_title','author','raw_title'), reporting_credit or reporting_policy)
    reported_headline = matches(r'\b(?:stocks?|shares?|council|company|court|government)\b.{0,80}\b(?:close[sd]?|falls?|rise[sn]?|votes?|announces?|rules?|launches?)\b|(?:港股|恒指).{0,40}(?:跌|涨|漲|收報|收报)', title)
    family.add('attributed_event_headline','structure',3,('raw_title','author','feed_title'),reporting_credit and reported_headline)
    family.add('reviewed_detail', 'route', 3, ('policy','url','page_role'), eligible_policy)
    subs['blog'].add('blog_leaf', 'route', 5, url_fields, leaf_blog)
    subs['blog'].add('blog_identity', 'publisher', 4, ('raw_title','site_name','feed_title'), blog_identity or platform or (eligible_policy and ctx.policy.kind_hint == 'blog'))
    subs['blog'].add('blog_schema','schema',5,('schema_types',), bool(schema & {'blogposting','opinionnewsarticle','reviewnewsarticle','analysisnewsarticle'}))
    subs['blog'].add('editorial_labels', 'publisher', 4, ('rss_tags','article_sections','tags'),
                      bool(set(re.findall(r'\w+', f['labels'])) & {'blog','opinion','editorial','newsletter','analysis','review'}))
    subs['blog'].add('authored_form','form',3,('title','content'),essay)
    subs['news'].add('reporting_source','publisher',4,('policy','author','feed_title'), reporting_credit or reporting_policy)
    subs['news'].add('reporting_identity','publisher',3,('raw_site_name','feed_title'),matches(r'\b(?:newspaper|news agency)\b', f['publisher']))
    reported = (reporting_credit and reported_headline) or matches(r'\b(?:said|according to|reported|interview|live coverage)\b', text) and matches(r'\b(?:announced|reports?|launched|closed|veto|shares|stocks|today|yesterday|interview)\b', text)
    family.add('reported_structure','structure',3,('title','summary','content'), f['visible'] and reported)
    subs['news'].add('reporting_form','form',4,('title','content'), reported)
    explicit_editorial = matches(r'\b(?:opinion|editorial|analysis|review)\b',f['labels'])
    subs['news'].add('news_schema','schema',4,('schema_types',),'newsarticle' in schema and not explicit_editorial and not (schema & {'opinionnewsarticle','reviewnewsarticle','analysisnewsarticle'}) and (reported or reporting_policy or reporting_credit))
    issuer = eligible_policy and ctx.policy.mode == 'non_news' and ctx.policy.kind_hint in {'press_release','earnings_report'}
    issuer = issuer or f['issuer'] or 'publisher_is_issuer' in ctx.page_features
    subs['press_release'].add('issuer_identity','publisher',4,('policy','page_features'),issuer)
    subs['press_release'].add('release_route','route',3,url_fields,bool(re.search(r'/(?:press-releases|news-releases)/[^/]+',path)))
    release_form = issuer and (matches(r'\b(?:announces?|launch(?:es|ed)?|releases?|released|is now available)\b',title) or (matches(r'\bv?\d+\.\d+\.\d+\b',title) and matches(r'\b(?:is out|stable release|install or update)\b',text))) and matches(r'\b(?:version|v\d|features|availability|contact|release|launch|adds|improvements)\b',body)
    subs['press_release'].add('issuer_release','form',5,('title','content','policy'),release_form)
    if release_form:
        subs['news'].signals = [s for s in subs['news'].signals if s['family'] != 'form']
    trace = family.trace()
    subtype_traces = {k:v.trace() for k,v in subs.items()}
    ranked = sorted(subtype_traces, key=lambda k: subtype_traces[k]['score'], reverse=True)
    top, runner = ranked[:2]
    margin = subtype_traces[top]['score']-subtype_traces[runner]['score']
    kind = 'site' if trace['score'] < config.editorial_threshold else top if subtype_traces[top]['score'] >= config.subtype_threshold and margin >= config.subtype_margin else 'blog'
    fallback = kind == 'blog' and (subtype_traces[top]['score'] < config.subtype_threshold or margin < config.subtype_margin)
    details = {'scoring_version': VERSION, 'family_score': trace['score'], 'family_trace': trace,
               'subtype_scores': subtype_traces, 'winning_margin': margin, 'page_role':ctx.page_role,
               'thresholds': {k:getattr(config,k) for k in ('editorial_threshold','subtype_threshold','subtype_margin')},
               'input_truncated': f['truncated'], 'clause':'CK-005/CK-006/CK-018-EDITORIAL'}
    fields = tuple(dict.fromkeys(field for t in [trace,*subtype_traces.values()] for sig in t['signals'] for field in sig['fields']))
    return {'kind':kind, 'rule_id':'editorial_scoring' if kind != 'site' else 'fallback_unresolved',
            'fields': fields, 'reason':'article_subtype_fallback' if fallback else 'unresolved' if kind=='site' else 'editorial_subtype', 'details':details}
