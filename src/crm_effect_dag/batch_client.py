"""Schema-tolerant, quota-guarded, deduplicating CRM batch client."""

from __future__ import annotations

import hashlib
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from crm_effect_dag._canonical import require_non_empty_text

SALESFORCE_CHUNK_SIZE = 200
HUBSPOT_CHUNK_SIZE = 100
DEFAULT_CHUNK_SIZE = 100
DEFAULT_IDEMPOTENCY_TTL_SECONDS = 300.0
DEFAULT_QUOTA_FLOOR_PCT = 5.0

PROVIDER_DEFAULT_CHUNK_SIZES: dict[str, int] = {
    "salesforce": SALESFORCE_CHUNK_SIZE,
    "hubspot": HUBSPOT_CHUNK_SIZE,
}

PROVIDER_DEFAULT_ID_FIELDS: dict[str, str] = {
    "salesforce": "Id",
    "hubspot": "id",
}


class _CacheMissingType:
    def __repr__(self) -> str:
        return "_CACHE_MISSING"


CACHE_MISSING = _CacheMissingType()


class BatchClientError(RuntimeError):
    """Base error raised by BatchingCRMClient."""


class QuotaNearExhaustedError(BatchClientError):
    """Raised when daily API quota remaining drops below the circuit-breaker floor."""


@dataclass(frozen=True)
class RateLimitState:
    """Last observed daily API quota snapshot for a CRM provider."""

    daily_remaining_pct: float
    last_reset_at: datetime | None = None
    next_safe_at: datetime | None = None


@dataclass(frozen=True)
class WriteResult:
    """Outcome of a schema-filtered, deduplicated CRM record write."""

    record_id: str
    success: bool
    fields_written: dict[str, Any] = field(default_factory=dict)
    dropped_fields: tuple[str, ...] = ()
    suppressed_idempotent: bool = False
    error: str = ""


@dataclass(frozen=True)
class CacheKey:
    """Compound key for request-scoped sparse record projections."""

    provider: str
    object_type: str
    record_id: str
    field_set_hash: str


class RequestScopedCache:
    """Read-through cache scoped to a single orchestration unit."""

    def __init__(self) -> None:
        self._store: dict[CacheKey, dict[str, Any]] = {}
        self._hits = 0
        self._misses = 0

    def get(self, key: CacheKey) -> Any:
        if key in self._store:
            self._hits += 1
            return dict(self._store[key])
        self._misses += 1
        return CACHE_MISSING

    def put(self, key: CacheKey, value: Mapping[str, Any]) -> None:
        self._store[key] = dict(value)

    def get_or_fetch(
        self,
        key: CacheKey,
        fetcher: Callable[[], Mapping[str, Any]],
    ) -> dict[str, Any]:
        cached = self.get(key)
        if cached is not CACHE_MISSING:
            return cached
        fresh = dict(fetcher())
        self._store[key] = fresh
        return dict(fresh)

    def stats(self) -> dict[str, int]:
        return {
            "hits": self._hits,
            "misses": self._misses,
            "entries": len(self._store),
        }


@runtime_checkable
class BatchCRMBackend(Protocol):
    """Provider-neutral transport contract backing BatchingCRMClient."""

    def describe_fields(self, object_type: str) -> Sequence[str]: ...

    def read_batch(
        self,
        object_type: str,
        ids: Sequence[str],
        fields: Sequence[str],
    ) -> Mapping[str, Mapping[str, Any]]: ...

    def write_record(
        self,
        object_type: str,
        *,
        record_id: str | None,
        fields: Mapping[str, Any],
        idempotency_key: str | None = None,
    ) -> Mapping[str, Any]: ...


def field_set_hash(fields: Sequence[str]) -> str:
    """Return deterministic 12-hex-char fingerprint for a sparse field set."""
    canonical = ",".join(sorted(set(fields))).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()[:12]


class BatchingCRMClient:
    """Chunked, schema-tolerant, cached, deduplicating, quota-guarded CRM client."""

    def __init__(
        self,
        *,
        provider: str,
        backend: BatchCRMBackend,
        chunk_size: int | None = None,
        id_field: str | None = None,
        quota_floor_pct: float = DEFAULT_QUOTA_FLOOR_PCT,
        write_dedupe_ttl_seconds: float = DEFAULT_IDEMPOTENCY_TTL_SECONDS,
        guard_reads: bool = True,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.provider = require_non_empty_text(provider, field="provider", lower=True)
        if not isinstance(backend, BatchCRMBackend):
            raise BatchClientError("backend does not satisfy BatchCRMBackend protocol")
        self._backend = backend

        resolved_chunk = (
            chunk_size
            if chunk_size is not None
            else PROVIDER_DEFAULT_CHUNK_SIZES.get(self.provider, DEFAULT_CHUNK_SIZE)
        )
        if resolved_chunk < 1:
            raise ValueError("chunk_size must be at least 1")
        self.chunk_size = resolved_chunk

        self.id_field = (
            id_field
            if id_field is not None
            else PROVIDER_DEFAULT_ID_FIELDS.get(self.provider, "id")
        )
        if not 0.0 <= quota_floor_pct <= 100.0:
            raise ValueError("quota_floor_pct must be between 0.0 and 100.0")
        if write_dedupe_ttl_seconds < 0.0:
            raise ValueError("write_dedupe_ttl_seconds must be non-negative")

        self.quota_floor_pct = quota_floor_pct
        self.write_dedupe_ttl_seconds = write_dedupe_ttl_seconds
        self.guard_reads = guard_reads
        self._clock = clock or time.monotonic

        self._describe_cache: dict[str, frozenset[str]] = {}
        self._rate_limit = RateLimitState(daily_remaining_pct=100.0)
        self._write_dedupe: OrderedDict[tuple[str, str, str], tuple[float, WriteResult]] = (
            OrderedDict()
        )
        self._counters: dict[str, int] = {
            "reads": 0,
            "writes": 0,
            "batches": 0,
            "describes": 0,
            "cache_hits": 0,
            "cache_misses": 0,
            "deduped_writes": 0,
            "stripped_fields": 0,
        }

    def describe(self, object_type: str) -> frozenset[str]:
        """Return memoized field names exposed by the org for object_type."""
        cached = self._describe_cache.get(object_type)
        if cached is not None:
            return cached
        try:
            self._counters["describes"] += 1
            raw_fields = self._backend.describe_fields(object_type)
        except Exception:
            return frozenset()
        known = frozenset(str(name).strip() for name in raw_fields if str(name).strip())
        self._describe_cache[object_type] = known
        return known

    def filter_fields(
        self,
        object_type: str,
        fields: Sequence[str],
    ) -> tuple[list[str], list[str]]:
        """Intersect requested fields with describe(object_type) to avoid INVALID_FIELD."""
        deduped = list(dict.fromkeys(str(name).strip() for name in fields if str(name).strip()))
        known = self.describe(object_type)
        if not known:
            return deduped, []
        kept = [name for name in deduped if name in known]
        dropped = [name for name in deduped if name not in known]
        if dropped:
            self._counters["stripped_fields"] += len(dropped)
        return kept, dropped

    def filter_payload(
        self,
        object_type: str,
        payload: Mapping[str, Any],
    ) -> tuple[dict[str, Any], list[str]]:
        """Strip unknown org custom fields from a write payload cleanly."""
        known = self.describe(object_type)
        if not known:
            return dict(payload), []
        kept: dict[str, Any] = {}
        dropped: list[str] = []
        for field_name, value in payload.items():
            if field_name in known:
                kept[field_name] = value
            else:
                dropped.append(field_name)
        if dropped:
            self._counters["stripped_fields"] += len(dropped)
        return kept, dropped

    def batch_read(
        self,
        *,
        object_type: str,
        ids: Sequence[str],
        fields: Sequence[str],
        cache: RequestScopedCache | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Read records in provider-sized chunks with schema filtering and request caching."""
        unique_ids = list(dict.fromkeys(str(rid).strip() for rid in ids if str(rid).strip()))
        if not unique_ids:
            return {}

        kept_fields, _ = self.filter_fields(object_type, fields)
        if self.id_field and self.id_field not in kept_fields:
            kept_fields = [self.id_field, *kept_fields]
        fhash = field_set_hash(kept_fields)

        out: dict[str, dict[str, Any]] = {}
        miss_ids: list[str] = []
        if cache is None:
            miss_ids = unique_ids
        else:
            for record_id in unique_ids:
                key = CacheKey(
                    provider=self.provider,
                    object_type=object_type,
                    record_id=record_id,
                    field_set_hash=fhash,
                )
                cached = cache.get(key)
                if cached is CACHE_MISSING:
                    miss_ids.append(record_id)
                else:
                    out[record_id] = cached
                    self._counters["cache_hits"] += 1
            self._counters["cache_misses"] += len(miss_ids)

        if not miss_ids:
            return out

        if self.guard_reads:
            self._guard_quota()

        for start in range(0, len(miss_ids), self.chunk_size):
            batch_ids = miss_ids[start : start + self.chunk_size]
            self._counters["batches"] += 1
            self._counters["reads"] += len(batch_ids)
            response = self._backend.read_batch(object_type, batch_ids, kept_fields)
            for rid, record in response.items():
                record_dict = dict(record)
                out[str(rid)] = record_dict
                if cache is not None:
                    cache.put(
                        CacheKey(
                            provider=self.provider,
                            object_type=object_type,
                            record_id=str(rid),
                            field_set_hash=fhash,
                        ),
                        record_dict,
                    )
        return out

    def write_record(
        self,
        *,
        object_type: str,
        fields: Mapping[str, Any],
        record_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> WriteResult:
        """Write one record after quota gating, 5-minute write dedupe, and schema filtering."""
        self._guard_quota()
        now = self._clock()
        self._evict_expired_writes(now)

        dedupe_key: tuple[str, str, str] | None = None
        if idempotency_key is not None:
            dedupe_key = (object_type, record_id or "", idempotency_key)
            existing = self._write_dedupe.get(dedupe_key)
            if existing is not None:
                _, prior_result = existing
                self._counters["deduped_writes"] += 1
                return WriteResult(
                    record_id=prior_result.record_id,
                    success=prior_result.success,
                    fields_written=dict(prior_result.fields_written),
                    dropped_fields=prior_result.dropped_fields,
                    suppressed_idempotent=True,
                    error="suppressed_idempotent",
                )

        filtered_fields, dropped = self.filter_payload(object_type, fields)
        self._counters["writes"] += 1
        response = self._backend.write_record(
            object_type,
            record_id=record_id,
            fields=filtered_fields,
            idempotency_key=idempotency_key,
        )
        returned_id = str(
            response.get("external_id") or response.get("id") or record_id or ""
        ).strip()
        success = bool(response.get("success", bool(returned_id)))
        error = str(response.get("error") or ("" if success else "provider_write_failed"))
        result = WriteResult(
            record_id=returned_id,
            success=success,
            fields_written=filtered_fields,
            dropped_fields=tuple(dropped),
            suppressed_idempotent=False,
            error=error,
        )
        if dedupe_key is not None and success:
            self._write_dedupe[dedupe_key] = (now, result)
        return result

    def update_rate_limit(
        self,
        daily_remaining_pct: float,
        *,
        last_reset_at: datetime | None = None,
        next_safe_at: datetime | None = None,
    ) -> None:
        """Refresh the observed daily quota percentage for circuit breaking."""
        self._rate_limit = RateLimitState(
            daily_remaining_pct=float(daily_remaining_pct),
            last_reset_at=last_reset_at,
            next_safe_at=next_safe_at,
        )

    def rate_limit_state(self) -> RateLimitState:
        return self._rate_limit

    def call_counters(self) -> dict[str, int]:
        return dict(self._counters)

    def _evict_expired_writes(self, now: float) -> None:
        while self._write_dedupe:
            oldest_key = next(iter(self._write_dedupe))
            recorded_at, _ = self._write_dedupe[oldest_key]
            if now - recorded_at > self.write_dedupe_ttl_seconds:
                self._write_dedupe.pop(oldest_key, None)
            else:
                break

    def _guard_quota(self) -> None:
        if self._rate_limit.daily_remaining_pct < self.quota_floor_pct:
            raise QuotaNearExhaustedError(
                f"{self.provider} daily_remaining_pct={self._rate_limit.daily_remaining_pct:.2f}% "
                f"is below circuit-breaker floor {self.quota_floor_pct:.2f}%"
            )


class InMemoryCRMBackend:
    """Offline schema-enforcing mock CRM backend for tests and demos."""

    def __init__(
        self,
        *,
        schemas: Mapping[str, Sequence[str]],
        id_field: str = "Id",
    ) -> None:
        self._schemas: dict[str, frozenset[str]] = {
            obj: frozenset(cols) for obj, cols in schemas.items()
        }
        self._id_field = id_field
        self._records: dict[str, dict[str, dict[str, Any]]] = {
            obj: {} for obj in self._schemas
        }
        self._by_idempotency: dict[tuple[str, str], str] = {}
        self._sequence = 0
        self.read_batch_calls: list[tuple[str, list[str], list[str]]] = []
        self.write_calls: list[tuple[str, str | None, dict[str, Any], str | None]] = []
        self.describe_calls: list[str] = []

    def describe_fields(self, object_type: str) -> Sequence[str]:
        self.describe_calls.append(object_type)
        if object_type not in self._schemas:
            raise KeyError(f"unknown object_type: {object_type}")
        return sorted(self._schemas[object_type])

    def seed_record(self, object_type: str, record_id: str, fields: Mapping[str, Any]) -> None:
        store = self._records.setdefault(object_type, {})
        record = dict(fields)
        record[self._id_field] = record_id
        store[record_id] = record

    def read_batch(
        self,
        object_type: str,
        ids: Sequence[str],
        fields: Sequence[str],
    ) -> Mapping[str, Mapping[str, Any]]:
        self.read_batch_calls.append((object_type, list(ids), list(fields)))
        known = self._schemas.get(object_type)
        if known is not None:
            unknown = [f for f in fields if f not in known]
            if unknown:
                raise ValueError(f"INVALID_FIELD on {object_type}: {', '.join(unknown)}")
        store = self._records.get(object_type, {})
        out: dict[str, dict[str, Any]] = {}
        for rid in ids:
            rec = store.get(rid)
            if rec is None:
                continue
            out[rid] = {field_name: rec.get(field_name) for field_name in fields}
        return out

    def write_record(
        self,
        object_type: str,
        *,
        record_id: str | None,
        fields: Mapping[str, Any],
        idempotency_key: str | None = None,
    ) -> Mapping[str, Any]:
        self.write_calls.append((object_type, record_id, dict(fields), idempotency_key))
        known = self._schemas.get(object_type)
        if known is not None:
            unknown = [f for f in fields if f not in known]
            if unknown:
                raise ValueError(f"INVALID_FIELD on {object_type}: {', '.join(unknown)}")
        store = self._records.setdefault(object_type, {})
        if record_id is None and idempotency_key is not None:
            existing_id = self._by_idempotency.get((object_type, idempotency_key))
            if existing_id is not None:
                record_id = existing_id
        if record_id is None:
            self._sequence += 1
            prefix = object_type[:3].lower()
            record_id = f"{prefix}-{self._sequence:04d}"
        current = dict(store.get(record_id, {}))
        current.update(fields)
        current[self._id_field] = record_id
        store[record_id] = current
        if idempotency_key is not None:
            self._by_idempotency[(object_type, idempotency_key)] = record_id
        return {"id": record_id, "external_id": record_id, "success": True, "action": "upsert"}

    def lookup_idempotency_id(self, object_type: str, idempotency_key: str) -> str | None:
        return self._by_idempotency.get((object_type, idempotency_key))
