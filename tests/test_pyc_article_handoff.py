"""Regression cases for article embedding input and Cupboard event publication."""
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from nlp.models import NewsDigest
from processingcache.base import encode_data
from processingcache.pgcache import deserialize_data_rows
from utils import VECTOR_LEN
from workers.classificationworker import ClassificationWorker
from workers.porterorch import CupboardPorter


STAMP = datetime(2026, 12, 20, tzinfo=timezone.utc)


def test_embedding_input_keeps_each_field_once_and_preserves_order():
    body = " ".join(["lighthouse"] + ["coastal", "harbor", "bridge", "access"] * 55)
    first = dict(url="https://wire.example.org/a", title="Harbor briefing",
                 created=STAMP, content=body)
    second = dict(first, url="https://wire.example.org/b", title="Rail briefing",
                  created=STAMP.replace(day=19))
    worker = object.__new__(ClassificationWorker)
    worker.embedder = Mock()
    worker.embedder.embed_documents.return_value = [[1.0] * VECTOR_LEN, [0.5] * VECTOR_LEN]
    updates = worker.embed_beans([first, second])
    worker.embedder.embed_documents.assert_called_once_with([
        f"CREATED: 2026-12-20\nTITLE: Harbor briefing\nCONTENT: {body}\n",
        f"CREATED: 2026-12-19\nTITLE: Rail briefing\nCONTENT: {body}\n",
    ])
    assert [u["url"] for u in updates] == [first["url"], second["url"]]


def test_each_metadata_change_alone_reaches_the_embedder():
    article = dict(site_name="Wire", title="Harbor briefing", created=STAMP, content="Pier open.")
    worker = object.__new__(ClassificationWorker)
    worker.embedder = Mock()
    worker.embedder.embed_documents.return_value = [[1.0] * VECTOR_LEN] * 3
    worker.embed_beans([dict(article, url="a"), dict(article, url="b", title="Rail briefing"),
                        dict(article, url="c", created=STAMP.replace(day=19))])
    worker.embedder.embed_documents.assert_called_once_with([
        "SITE NAME: Wire\nCREATED: 2026-12-20\nTITLE: Harbor briefing\nCONTENT: Pier open.\n",
        "SITE NAME: Wire\nCREATED: 2026-12-20\nTITLE: Rail briefing\nCONTENT: Pier open.\n",
        "SITE NAME: Wire\nCREATED: 2026-12-19\nTITLE: Harbor briefing\nCONTENT: Pier open.\n",
    ])


def test_oom_split_skips_failed_and_invalid_vectors_without_reordering():
    worker = object.__new__(ClassificationWorker)
    worker.embedder = Mock()
    valid = [1.0] * VECTOR_LEN
    oom = RuntimeError("CUDA out of memory")
    worker.embedder.embed_documents.side_effect = [oom, [valid, valid[:-1]], oom]
    updates = worker.embed_beans([dict(url=u, content=u) for u in ("a", "b", "c")])
    assert updates == [{"url": "a", "embedding": valid}]


def test_missing_body_keeps_available_metadata():
    item = dict(site_name="Wire", title="Harbor briefing", content=None)
    assert ClassificationWorker.bean_content(item) == "SITE NAME: Wire\nTITLE: Harbor briefing\n"
    assert ClassificationWorker.bean_content({}) == ""


@pytest.mark.parametrize("fields, expected", [
    ({"kind": None}, "bridge_opening"),
    ({}, "bridge_opening"),
    ({"kind": "news"}, "bridge_opening"),
    ({"kind": "procurement"}, "procurement"),
])
def test_event_type_survives_cache_merge_and_publishing(fields, expected):
    digest = NewsDigest(briefing="The bridge reopened.", event_type="bridge_opening",
                        impact_level="low").model_dump()
    states = [dict(fields, created=STAMP), {"classifications": {"kind": "news"}},
              {"digest": digest}]
    bean, = deserialize_data_rows([[encode_data(row) for row in states]])
    sip, = CupboardPorter._prep_events([bean])
    assert sip.kind == "event"
    assert sip.digest["event_type"] == expected
    assert expected in sip.tags


@pytest.mark.parametrize("fields", [{}, {"kind": None}, {"kind": ""}, {"kind": "unrecognized"}])
def test_no_event_type_is_invented(fields):
    bean = dict(fields, created=STAMP, digest={"briefing": "Local update."},
                classifications={"kind": "news"})
    sip, = CupboardPorter._prep_events([bean])
    assert sip.digest.get("event_type") is None
    assert "news" not in (sip.tags or [])
