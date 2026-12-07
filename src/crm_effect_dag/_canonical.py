"""Canonical JSON hashing and keyed pseudonymization helpers."""

from __future__ import annotations

import hashlib
import hmac
import json
from typing import Any


def canonical_json_dumps(value: Any) -> str:
    """Serialize JSON data deterministically and reject NaN or Infinity."""
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError("Value must contain finite JSON primitives only") from exc


def sha256_canonical(value: Any) -> str:
    """Return lowercase SHA-256 hex digest over canonical JSON."""
    encoded = canonical_json_dumps(value).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def hmac_pseudonym(key: bytes, *, namespace: str, value: str) -> str:
    """Return lowercase keyed HMAC-SHA256 pseudonym for PII-safe receipts."""
    if not isinstance(key, (bytes, bytearray)) or len(key) < 16:
        raise ValueError("pseudonym_key must be bytes of at least 16 bytes")
    if not namespace:
        raise ValueError("namespace must be non-empty")
    message = f"{namespace}:{value}".encode()
    return hmac.new(bytes(key), message, hashlib.sha256).hexdigest()


def require_non_empty_text(value: Any, *, field: str, lower: bool = False) -> str:
    """Validate and trim a required string field."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    trimmed = value.strip()
    return trimmed.lower() if lower else trimmed
