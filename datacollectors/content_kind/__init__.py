"""Authoritative kind classification API (CONTENT_KIND_CLASSIFICATION.md)."""
from .models import KindContext, KindDecision, KindPolicy, ScoreConfig, DEFAULT_CONFIG, restore_context
from .classifier import guess_content_type, apply_kind_decision

classify = guess_content_type
apply = apply_kind_decision
