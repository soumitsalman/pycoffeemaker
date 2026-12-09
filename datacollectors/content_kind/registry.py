# CK-013/CK-017-BASE: reviewed exact-host route rules and validation.
"""Validated, explicit host/route rules; loaded by the caller, never during guessing."""
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit
import re
import yaml
from utils import kinds

@dataclass(frozen=True)
class SourceRule:
    id: str
    hosts: tuple[str, ...]
    kind: str
    path_prefix: str = ''
    path_regex: str = ''
    exclude_exact_paths: tuple[str, ...] = ()
    require: tuple[str, ...] = ()
    reviewed_on: str = ''

    def matches(self, url, page_role):
        try:
            parsed = urlsplit(url)
            host = (parsed.hostname or '').encode('idna').decode().lower()
        except (ValueError, UnicodeError):
            return False
        path = parsed.path or '/'
        if parsed.scheme not in {'http', 'https'} or host not in self.hosts or path in self.exclude_exact_paths:
            return False
        if 'detail_page' in self.require and page_role != 'detail':
            return False
        prefix = self.path_prefix.rstrip('/')
        return ((not prefix or path == prefix or path.startswith(prefix + '/'))
                and (not self.path_regex or re.fullmatch(self.path_regex, path) is not None))


def load_kind_rules(path):
    data = yaml.safe_load(Path(path).read_text()) or {}
    canonical = {v for k, v in vars(kinds).items() if k.isupper() and isinstance(v, str)}
    result, seen = [], set()
    for entry in data.get('rules', []):
        allowed = {'id', 'hosts', 'kind', 'family', 'path_prefix', 'path_regex', 'exclude_exact_paths', 'require', 'reviewed_on'}
        if set(entry) - allowed: raise ValueError('Unknown content-kind rule fields')
        ident, kind = entry['id'], entry.get('kind', entry.get('family'))
        if ident in seen or kind not in canonical: raise ValueError('Duplicate rule ID or invalid kind')
        hosts = tuple(entry['hosts'])
        if not hosts or any(re.fullmatch(r'[a-z0-9.-]+', h) is None or '*' in h for h in hosts):
            raise ValueError('Rules require exact lowercase hosts')
        prefix, pattern = entry.get('path_prefix', ''), entry.get('path_regex', '')
        if not prefix and not pattern: raise ValueError('Rules require an explicit route')
        if prefix and (not prefix.startswith('/') or '?' in prefix or '#' in prefix): raise ValueError('Invalid route prefix')
        if pattern: re.compile(pattern)
        required = tuple(entry.get('require', ()))
        if set(required) - {'detail_page'}: raise ValueError('Unsupported rule requirements')
        result.append(SourceRule(ident, hosts, kind, prefix, pattern, tuple(entry.get('exclude_exact_paths', ())), required, str(entry.get('reviewed_on', ''))))
        seen.add(ident)
    return tuple(result)
