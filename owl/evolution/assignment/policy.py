"""Versioned deterministic Top-K ranking policy."""

from __future__ import annotations

import hashlib
import json

from .models import RankingPolicyVersion


def canonical_hash(value: object) -> str:
    encoded = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def default_ranking_policy() -> RankingPolicyVersion:
    payload = {
        "policy_id": "t9-top-k",
        "version": 1,
        "algorithm": "t6-score-deterministic-top-k",
        "default_k": 3,
        "minimum_candidate_count": 1,
        "authorization_ttl_seconds": 300,
        "cold_start_score": 75.0,
    }
    return RankingPolicyVersion(**payload, policy_hash=canonical_hash(payload))
