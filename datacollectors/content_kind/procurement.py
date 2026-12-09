# CK-011/CK-017-PROCUREMENT_NOTICE: issued request identity and subtype evidence.
"""Procurement document evidence, independent of topic/relevance and deadlines."""
from dataclasses import dataclass
import re

SUBTYPE_TAGS = frozenset({'rfp', 'rfq', 'rfi'})
_REQUEST = re.compile(r'\b(?:(request\s+for\s+(proposals?|quotations?|quotes?|qualifications?|information))|(RFP|RFQ|RFI))\b', re.I)
_NOTICE = re.compile(r'\b(?:notice|solicitation|RFP|RFQ|RFI)\s*(?:id|number|no\.?)\s*[:#-]?\s*([A-Z0-9][A-Z0-9._/-]*\d[A-Z0-9._/-]*)', re.I)
_RESPONSE = re.compile(r'\b(?:submit|submission|respond|responses?|proposals?\s+due|quotes?\s+due|statements?\s+of\s+qualifications|evaluation\s+criteria|scope\s+of\s+work|seeks?\s+(?:proposals|information|qualifications|quotations))\b', re.I)
_NOT_DOCUMENT = re.compile(r'\b(?:what\s+is|how\s+to|guide\s+to|templates?|software|glossary|announces?|issues?|issued|wins?|awarded|reports?\s+on)\b', re.I)
_NOT_PROCUREMENT = re.compile(r'\b(?:radio[- ]frequency\s+interference|freedom\s+of\s+information|construction\s+clarification|request\s+for\s+inspection)\b', re.I)

@dataclass(frozen=True)
class ProcurementEvidence:
    is_document: bool = False
    subtype_tags: tuple[str, ...] = ()
    rfq_meaning: str | None = None
    notice_id: str | None = None
    response_deadline: str | None = None
    evidence_fields: tuple[str, ...] = ()
    request_label: str | None = None


def _types(text):
    found = set()
    meanings = set()
    labels = []
    for match in _REQUEST.finditer(text):
        word = (match.group(2) or '').lower()
        kind = (match.group(3) or ('rfi' if word == 'information' else 'rfp' if word.startswith('proposal') else 'rfq')).lower()
        found.add(kind)
        if kind == 'rfq' and word:
            meanings.add('qualifications' if word.startswith('qualification') else 'quotation')
        labels.append(match.group())
    return found, meanings, labels


def procurement_evidence(bean, *, trusted_document=False):
    """Require primary-request identity; mentions/tags and deadlines cannot establish it."""
    title = str(bean.get('title') or '')
    body = str(bean.get('content') or '')
    opening = '\n'.join(body.splitlines()[:12])[:1600]
    title_types, meanings, labels = _types(title)
    # A current request's heading outranks incidental earlier/future requests in its body.
    heading = title if title_types else next((line for line in opening.splitlines() if _REQUEST.match(line.lstrip('# *'))), '')
    controlling_heading = re.split(r'\b(?:in preparation for|prior to|ahead of|future|previous|following an earlier)\b', heading, maxsplit=1, flags=re.I)[0]
    kinds, heading_meanings, heading_labels = _types(controlling_heading)
    meanings = heading_meanings
    labels = labels or heading_labels
    notice = _NOTICE.search(title + '\n' + opening)
    response = _RESPONSE.search(body)
    negative = _NOT_PROCUREMENT.search(title + '\n' + opening)
    editorial = _NOT_DOCUMENT.search(title)
    is_document = bool(trusted_document or (kinds and not editorial and not negative and (notice or response)))
    if not is_document:
        return ProcurementEvidence()
    subtype = tuple(sorted(kinds)) if len(kinds) == 1 else ()
    fields = []
    if heading: fields.append('title' if heading == title else 'content')
    if notice: fields.append('notice_id')
    if response: fields.append('submission_instructions')
    deadline = re.search(r'\b(?:responses?|proposals?|quotes?)\s+due\s*[:\-]?\s*([^\n.]{1,100})', body, re.I)
    return ProcurementEvidence(
        True, subtype, next(iter(meanings)) if len(meanings) == 1 else 'unknown' if 'rfq' in kinds else None,
        notice.group(1) if notice else None, deadline.group(1).strip() if deadline else None,
        tuple(fields), labels[0] if labels else None,
    )
