"""CK-004/009/013: classification data, immutable scoring configuration and serialization."""
from dataclasses import dataclass, field
import importlib
from utils.kinds import BLOG, PODCAST, JOB, ANNOUNCEMENT

KIND_CONTEXT_KEY = "_kind_context"
KIND_DECISION_KEY = "_kind_decision"

@dataclass(frozen=True, order=True)
class KindPolicy:
    # CK-013/CK-017-BASE: reviewed source policy and compatibility hints.
    mode: str = "unknown"
    source_group: str | None = None
    kind_hint: str | None = None
    hosts: tuple[str, ...] = ()
    news_paths: tuple[str, ...] = ()


RSS_GROUP_POLICIES = {
    "rss": KindPolicy(mode="unknown"),
    "rss_news": KindPolicy(mode="reporting"),
    "rss_blogs": KindPolicy(mode="non_news", kind_hint=BLOG),
    "rss_press_releases": KindPolicy(mode="non_news", kind_hint=ANNOUNCEMENT),
    "rss_podcast": KindPolicy(mode="non_news", kind_hint=PODCAST),
    "rss_job": KindPolicy(mode="non_news", kind_hint=JOB),
}


@dataclass(frozen=True)
class KindContext:
    # CK-004/CK-009: consumed classification evidence and provenance.
    origin: str = "unknown"
    source_group: str | None = None
    feed_url: str | None = None
    publisher_url: str | None = None
    feed_title: str | None = None
    feed_description: str | None = None
    # CK-004: preserve publisher identity before cleanup; CK-018 item observations.
    raw_title: str | None = None
    raw_site_name: str | None = None
    raw_description: str | None = None
    native_item_id: str | None = None
    page_features: tuple[str, ...] = ()
    policy: KindPolicy = KindPolicy()
    native_type: str | None = None
    is_self_post: bool = False
    rss_tags: tuple[str, ...] = ()
    schema_types: tuple[str, ...] = ()
    article_sections: tuple[str, ...] = ()
    original_url: str | None = None
    final_url: str | None = None
    canonical_url: str | None = None
    page_role: str = "unknown"
    extraction_status: str = "unknown"
    citations: tuple[tuple[str, str], ...] = ()
    og_type: str | None = None
    source_rules: tuple = ()
    audit_enabled: bool = False
    default_kind: str | None = None
    acceptance_min_score: int = 8
    acceptance_min_margin: int = 3


@dataclass(frozen=True)
class KindDecision:
    # CK-003/CK-009: final kind, reason and replayable evidence.
    kind: str | None
    rule_id: str
    evidence_fields: tuple[str, ...]
    tier: str = field(default="corroborated", compare=False)
    reason: str = field(default="specific_document", compare=False)
    details: dict = field(default_factory=dict, compare=False)
    status: str = "accepted"
    candidate_kind: str | None = None
    score: int = 0
    runner_up_score: int = 0
    margin: int = 0




@dataclass(frozen=True)
class ScoreConfig:
    """CK-020-SCORE: immutable acceptance support/margin thresholds."""
    min_score: int = 8
    min_margin: int = 3
    @classmethod
    def from_env(cls):
        # CK-020-SCORE: read once at collector startup; scores are not probabilities.
        import os
        return cls(min_score=int(os.getenv("CONTENT_KIND_MIN_SCORE", "8")),
                   min_margin=int(os.getenv("CONTENT_KIND_MIN_MARGIN", "3")))

    def __post_init__(self):
        if type(self.min_score) is not int or self.min_score < 1 or type(self.min_margin) is not int or self.min_margin < 0:
            raise ValueError("Invalid content-kind acceptance thresholds")

DEFAULT_CONFIG = ScoreConfig()


def restore_context(data, module=None):
    """CK-015: deserialize current or archived context without adding new fields."""
    if module is None:
        from . import classifier as module
    package = module.__package__
    registry_name = package + ('.registry' if package.endswith('.content_kind') else '.kindpolicy')
    SourceRule = importlib.import_module(registry_name).SourceRule
    values = dict(data)
    values['policy'] = module.KindPolicy(**values.get('policy', {}))
    values['source_rules'] = tuple(SourceRule(**rule) for rule in values.get('source_rules', ()))
    values['audit_enabled'] = False
    for key in ('rss_tags','schema_types','article_sections','citations','page_features'):
        if key in values:
            values[key] = tuple(tuple(v) if isinstance(v,list) else v for v in values[key])
    return module.KindContext(**values)
