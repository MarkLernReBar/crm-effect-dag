"""Behavioral tests for BatchingCRMClient chunking, schema filtering, caching, and quota."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from crm_effect_dag import (
    BatchingCRMClient,
    CacheKey,
    InMemoryCRMBackend,
    QuotaNearExhaustedError,
    RequestScopedCache,
    field_set_hash,
)


class MonotonicFakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_salesforce_chunks_450_ids_into_200_200_50() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name")}, id_field="Id")
    ids = [f"001{i:05d}" for i in range(450)]
    for rid in ids:
        backend.seed_record("Account", rid, {"Name": f"Company {rid}"})

    client = BatchingCRMClient(provider="salesforce", backend=backend)
    rows = client.batch_read(object_type="Account", ids=ids, fields=["Name"])

    assert len(rows) == 450
    batch_sizes = [len(call[1]) for call in backend.read_batch_calls]
    assert batch_sizes == [200, 200, 50]
    assert client.call_counters()["batches"] == 3
    assert client.call_counters()["reads"] == 450


def test_hubspot_chunks_250_ids_into_100_100_50() -> None:
    backend = InMemoryCRMBackend(schemas={"contacts": ("id", "email")}, id_field="id")
    ids = [f"hs-{i:04d}" for i in range(250)]
    for rid in ids:
        backend.seed_record("contacts", rid, {"email": f"u{rid}@example.com"})

    client = BatchingCRMClient(provider="hubspot", backend=backend)
    rows = client.batch_read(object_type="contacts", ids=ids, fields=["email"])

    assert len(rows) == 250
    batch_sizes = [len(call[1]) for call in backend.read_batch_calls]
    assert batch_sizes == [100, 100, 50]


def test_describe_is_memoized_per_object_type() -> None:
    backend = InMemoryCRMBackend(
        schemas={"Account": ("Id", "Name"), "Contact": ("Id", "Email")},
        id_field="Id",
    )
    client = BatchingCRMClient(provider="salesforce", backend=backend)

    assert client.describe("Account") == frozenset({"Id", "Name"})
    assert client.describe("Account") == frozenset({"Id", "Name"})
    assert client.describe("Contact") == frozenset({"Id", "Email"})
    assert backend.describe_calls == ["Account", "Contact"]
    assert client.call_counters()["describes"] == 2


def test_batch_read_strips_unknown_org_fields_and_preserves_id() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name")}, id_field="Id")
    backend.seed_record("Account", "001A", {"Name": "Northwind"})
    client = BatchingCRMClient(provider="salesforce", backend=backend)

    rows = client.batch_read(
        object_type="Account",
        ids=["001A"],
        fields=["Name", "HasOptedOutOfFax", "Legacy_Score__c"],
    )
    assert rows["001A"] == {"Id": "001A", "Name": "Northwind"}
    assert backend.read_batch_calls[0][2] == ["Id", "Name"]
    assert client.call_counters()["stripped_fields"] == 2

    only_id_rows = client.batch_read(
        object_type="Account",
        ids=["001A"],
        fields=["CompletelyUnknown__c"],
    )
    assert only_id_rows["001A"] == {"Id": "001A"}


def test_write_record_strips_unknown_custom_fields_and_reports_dropped() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name", "Website")}, id_field="Id")
    client = BatchingCRMClient(provider="salesforce", backend=backend)

    result = client.write_record(
        object_type="Account",
        fields={
            "Name": "Northwind",
            "Website": "northwind.example",
            "Missing_Custom__c": "drop-me",
        },
        idempotency_key="write-1",
    )
    assert result.success is True
    assert result.fields_written == {"Name": "Northwind", "Website": "northwind.example"}
    assert result.dropped_fields == ("Missing_Custom__c",)


def test_describe_failure_falls_through_without_caching_empty() -> None:
    class FlakyDescribeBackend:
        def __init__(self) -> None:
            self.calls = 0

        def describe_fields(self, object_type: str) -> Sequence[str]:
            _ = object_type
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("temporary describe outage")
            return ("Id", "Name")

        def read_batch(
            self,
            object_type: str,
            ids: Sequence[str],
            fields: Sequence[str],
        ) -> Mapping[str, Mapping[str, Any]]:
            _ = (object_type, fields)
            return {rid: {"Id": rid, "Name": "Ok"} for rid in ids}

        def write_record(
            self,
            object_type: str,
            *,
            record_id: str | None,
            fields: Mapping[str, Any],
            idempotency_key: str | None = None,
        ) -> Mapping[str, Any]:
            _ = (object_type, fields, idempotency_key)
            return {"id": record_id or "rec-1", "success": True}

    backend = FlakyDescribeBackend()
    client = BatchingCRMClient(provider="salesforce", backend=backend)
    assert client.describe("Account") == frozenset()
    assert client.describe("Account") == frozenset({"Id", "Name"})
    assert backend.calls == 2


def test_request_scoped_cache_dedupes_same_projection_and_misses_on_wider_projection() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name", "Industry")}, id_field="Id")
    backend.seed_record("Account", "001A", {"Name": "Northwind", "Industry": "Logistics"})
    backend.seed_record("Account", "001B", {"Name": "Contoso", "Industry": "Energy"})

    client = BatchingCRMClient(provider="salesforce", backend=backend)
    cache = RequestScopedCache()

    first = client.batch_read(
        object_type="Account",
        ids=["001A"],
        fields=["Name"],
        cache=cache,
    )
    assert first["001A"]["Name"] == "Northwind"
    assert len(backend.read_batch_calls) == 1

    second = client.batch_read(
        object_type="Account",
        ids=["001A", "001B"],
        fields=["Name"],
        cache=cache,
    )
    assert set(second) == {"001A", "001B"}
    assert backend.read_batch_calls[1][1] == ["001B"]
    assert client.call_counters()["cache_hits"] == 1

    wider = client.batch_read(
        object_type="Account",
        ids=["001A"],
        fields=["Name", "Industry"],
        cache=cache,
    )
    assert wider["001A"]["Industry"] == "Logistics"
    assert len(backend.read_batch_calls) == 3
    assert field_set_hash(["Id", "Name"]) != field_set_hash(["Id", "Name", "Industry"])


def test_write_dedupe_suppresses_duplicates_within_5_minutes_and_allows_after_ttl() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name")}, id_field="Id")
    clock = MonotonicFakeClock()
    client = BatchingCRMClient(
        provider="salesforce",
        backend=backend,
        write_dedupe_ttl_seconds=300.0,
        clock=clock,
    )

    first = client.write_record(
        object_type="Account",
        record_id="001A",
        fields={"Name": "Northwind"},
        idempotency_key="idem-patch-1",
    )
    assert first.success is True
    assert first.suppressed_idempotent is False
    assert len(backend.write_calls) == 1

    clock.advance(299.0)
    suppressed = client.write_record(
        object_type="Account",
        record_id="001A",
        fields={"Name": "Northwind"},
        idempotency_key="idem-patch-1",
    )
    assert suppressed.success is True
    assert suppressed.suppressed_idempotent is True
    assert suppressed.record_id == "001A"
    assert len(backend.write_calls) == 1
    assert client.call_counters()["deduped_writes"] == 1

    clock.advance(2.0)
    fresh = client.write_record(
        object_type="Account",
        record_id="001A",
        fields={"Name": "Northwind Renamed"},
        idempotency_key="idem-patch-1",
    )
    assert fresh.suppressed_idempotent is False
    assert len(backend.write_calls) == 2


def test_quota_circuit_breaker_trips_below_5_percent_and_allows_pure_cache_hits() -> None:
    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name")}, id_field="Id")
    backend.seed_record("Account", "001A", {"Name": "Northwind"})
    backend.seed_record("Account", "001B", {"Name": "Contoso"})
    client = BatchingCRMClient(provider="salesforce", backend=backend)
    cache = RequestScopedCache()

    client.batch_read(object_type="Account", ids=["001A"], fields=["Name"], cache=cache)

    client.update_rate_limit(4.9)
    assert client.rate_limit_state().daily_remaining_pct == 4.9

    with pytest.raises(QuotaNearExhaustedError):
        client.write_record(object_type="Account", fields={"Name": "Blocked"})

    with pytest.raises(QuotaNearExhaustedError):
        client.batch_read(object_type="Account", ids=["001B"], fields=["Name"], cache=cache)

    cached = client.batch_read(object_type="Account", ids=["001A"], fields=["Name"], cache=cache)
    assert cached["001A"]["Name"] == "Northwind"
    assert len(backend.write_calls) == 0


def test_request_scoped_cache_get_or_fetch_invokes_fetcher_once() -> None:
    cache = RequestScopedCache()
    key = CacheKey(
        provider="hubspot",
        object_type="contacts",
        record_id="c-1",
        field_set_hash="abc",
    )
    calls = 0

    def fetch() -> dict[str, Any]:
        nonlocal calls
        calls += 1
        return {"id": "c-1", "email": "ada@example.com"}

    first = cache.get_or_fetch(key, fetch)
    second = cache.get_or_fetch(key, fetch)
    assert first == second
    assert calls == 1
    assert cache.stats() == {"hits": 1, "misses": 1, "entries": 1}
