"""Behavioral tests for lease-fenced DAG execution, reconciliation, and zero-PII readbacks."""

from __future__ import annotations

import json
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from crm_effect_dag import (
    READBACK_RECEIPT_MAX_BYTES,
    READBACK_RESULT_SCHEMA,
    RECONCILIATION_RECEIPT_SCHEMA,
    AllowAllReauthorizationPort,
    ApprovalDriftError,
    BatchingCRMClient,
    BatchingCrmProviderAdapter,
    EffectPlanExecutor,
    ExecutionError,
    FieldMapping,
    InMemoryCRMBackend,
    LeaseContentionError,
    MappingBinding,
    MappingGraphRegistry,
    MappingNode,
    NodeStatus,
    PlanStatus,
    ReadbackOversizeError,
    ReadbackVerificationError,
    ValueMapRule,
    approve_effect_plan,
    build_safe_readback_receipt,
    compile_effect_plan,
    compile_mapping_graph,
    make_reauthorization_receipt,
)

TEST_KEY = b"test-tenant-hmac-key-0123456789ab"
ALT_KEY = b"alt-tenant-hmac-key-9876543210xyz"


class FakeClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.current = start or datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> None:
        self.current = self.current + timedelta(seconds=seconds)


class ScriptedProvider:
    """Configurable offline CrmEffectProviderPort for testing failure and recovery paths."""

    def __init__(self, *, tenant_id: str = "org-1", provider_key: str = "salesforce") -> None:
        self.tenant_id = tenant_id
        self.provider_key = provider_key
        self.writes: list[tuple[str, dict[str, Any], str]] = []
        self.readbacks: list[tuple[str, str, tuple[str, ...]]] = []
        self.reconciles: list[tuple[str, str]] = []
        self.records: dict[str, dict[str, Any]] = {}
        self.by_idempotency: dict[tuple[str, str], str] = {}
        self.fail_write_on: set[str] = set()
        self.commit_before_write_error: set[str] = set()
        self.fail_readback_on: set[str] = set()
        self.readback_override: dict[str, dict[str, Any]] = {}
        self.reconcile_found: bool = True
        self.on_write_hook: Any = None
        self._seq = 0

    def write_node(
        self,
        *,
        target_object: str,
        payload: Mapping[str, Any],
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]:
        _ = correlation_key
        self.writes.append((target_object, dict(payload), idempotency_key))
        if self.on_write_hook is not None:
            self.on_write_hook(target_object, payload)
        if target_object in self.commit_before_write_error:
            self._seq += 1
            eid = f"{target_object[:3].lower()}-{self._seq:04d}"
            self.records[eid] = dict(payload)
            self.by_idempotency[(target_object, idempotency_key)] = eid
            self.commit_before_write_error.discard(target_object)
            raise TimeoutError("gateway timed out after remote commit")
        if target_object in self.fail_write_on:
            raise RuntimeError("transient network drop")
        self._seq += 1
        eid = f"{target_object[:3].lower()}-{self._seq:04d}"
        self.records[eid] = dict(payload)
        self.by_idempotency[(target_object, idempotency_key)] = eid
        return {"external_id": eid, "action": "create"}

    def readback_node(
        self,
        *,
        target_object: str,
        external_id: str,
        fields: Sequence[str],
        correlation_key: str,
    ) -> Mapping[str, Any]:
        self.readbacks.append((target_object, external_id, tuple(fields)))
        if target_object in self.fail_readback_on:
            self.fail_readback_on.discard(target_object)
            raise RuntimeError("readback transport timeout")
        if target_object in self.readback_override:
            return dict(self.readback_override[target_object])
        rec = self.records[external_id]
        return {
            "verified": True,
            "provider_key": self.provider_key,
            "tenant_id": self.tenant_id,
            "target_object": target_object,
            "external_id": external_id,
            "correlation_key": correlation_key,
            "record_count": 1,
            "provider_status_class": "2xx",
            "fields": {name: rec.get(name) for name in fields},
        }

    def reconcile_node(
        self,
        *,
        target_object: str,
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]:
        self.reconciles.append((target_object, idempotency_key))
        found_id = self.by_idempotency.get((target_object, idempotency_key), "")
        found = bool(found_id) and self.reconcile_found
        return {
            "schema": RECONCILIATION_RECEIPT_SCHEMA,
            "found": found,
            "provider_key": self.provider_key,
            "tenant_id": self.tenant_id,
            "target_object": target_object,
            "external_id": found_id if found else "",
            "idempotency_key": idempotency_key,
            "correlation_key": correlation_key,
        }


def _approved_three_node_plan(idempotency_key: str = "exec-run-1"):
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="task",
                kind="related",
                target_object="Task",
                source_key="task",
                depends_on=("account", "contact"),
                dependency_bindings=(
                    MappingBinding("account_ref", "account"),
                    MappingBinding("contact_ref", "contact"),
                ),
                fields=(
                    FieldMapping("subject", "Subject", transform="trim", required=True),
                    FieldMapping(
                        "priority",
                        "Priority",
                        transform="value_map",
                        required=True,
                        value_map=ValueMapRule.from_mapping({"p1": "High"}),
                    ),
                    FieldMapping("account_ref", "WhatId", required=True),
                    FieldMapping("contact_ref", "WhoId", required=True),
                ),
                readback_fields=("Subject", "Priority", "WhatId", "WhoId"),
            ),
            MappingNode(
                node_key="contact",
                kind="person",
                target_object="Contact",
                source_key="contact",
                depends_on=("account",),
                dependency_bindings=(MappingBinding("account_ref", "account"),),
                fields=(
                    FieldMapping("email", "Email", transform="lowercase", required=True),
                    FieldMapping("name", "LastName", transform="trim", required=True),
                    FieldMapping("account_ref", "AccountId", required=True),
                ),
                readback_fields=("Email", "LastName", "AccountId"),
            ),
            MappingNode(
                node_key="account",
                kind="company",
                target_object="Account",
                source_key="account",
                fields=(
                    FieldMapping("name", "Name", transform="trim", required=True),
                    FieldMapping("website", "Website", transform="lowercase", required=True),
                ),
                readback_fields=("Name", "Website"),
            ),
        ),
    )
    plan = compile_effect_plan(
        graph=graph,
        sources={
            "account": {"name": "Northwind Logistics", "website": "HTTPS://NORTHWIND.EXAMPLE"},
            "contact": {"email": "ADA@NORTHWIND.EXAMPLE", "name": "Lovelace"},
            "task": {"subject": "Launch review", "priority": "p1"},
        },
        idempotency_key=idempotency_key,
    )
    approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="apr-1")
    return graph, plan


def test_topological_execution_resolves_parent_ids_and_preserves_plan_hash() -> None:
    graph, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
        graph_authority=graph,
    )
    assert receipt["status"] == "succeeded"
    assert receipt["complete"] is True
    assert [w[0] for w in provider.writes] == ["Account", "Contact", "Task"]

    contact_payload = provider.writes[1][1]
    task_payload = provider.writes[2][1]
    assert contact_payload["AccountId"] == "acc-0001"
    assert task_payload["WhatId"] == "acc-0001"
    assert task_payload["WhoId"] == "con-0002"

    plan.verify_integrity()


def test_unapproved_plan_fails_closed_before_writes() -> None:
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                target_object="Account",
                source_key="account",
                fields=(FieldMapping("name", "Name", required=True),),
                readback_fields=("Name",),
            ),
        ),
    )
    plan = compile_effect_plan(
        graph=graph,
        sources={"account": {"name": "Northwind"}},
        idempotency_key="unapproved-1",
    )
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    with pytest.raises(ExecutionError):
        executor.execute_plan(
            plan,
            expected_plan_hash=plan.plan_hash,
            provider=provider,
            reauthorization_port=AllowAllReauthorizationPort(),
        )
    assert provider.writes == []


def test_drifted_plan_hash_and_cross_tenant_provider_rejected() -> None:
    _, plan = _approved_three_node_plan()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    with pytest.raises(ApprovalDriftError):
        executor.execute_plan(
            plan,
            expected_plan_hash="0" * 64,
            provider=ScriptedProvider(),
            reauthorization_port=AllowAllReauthorizationPort(),
        )

    wrong_tenant_provider = ScriptedProvider(tenant_id="org-other")
    with pytest.raises(ExecutionError):
        executor.execute_plan(
            plan,
            expected_plan_hash=plan.plan_hash,
            provider=wrong_tenant_provider,
            reauthorization_port=AllowAllReauthorizationPort(),
        )
    assert wrong_tenant_provider.writes == []


def test_lease_contention_blocks_concurrent_double_execution() -> None:
    _, plan = _approved_three_node_plan()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY, lease_seconds=60)
    entered = threading.Event()
    release = threading.Event()
    provider = ScriptedProvider()

    def pause_on_account(target_object: str, _payload: Mapping[str, Any]) -> None:
        if target_object == "Account":
            entered.set()
            release.wait(timeout=2.0)

    provider.on_write_hook = pause_on_account

    worker1_result: list[dict[str, Any]] = []

    def run_worker1() -> None:
        worker1_result.append(
            executor.execute_plan(
                plan,
                expected_plan_hash=plan.plan_hash,
                provider=provider,
                reauthorization_port=AllowAllReauthorizationPort(),
                worker_id="worker-1",
            )
        )

    t1 = threading.Thread(target=run_worker1)
    t1.start()
    assert entered.wait(timeout=2.0)

    with pytest.raises(LeaseContentionError):
        executor.execute_plan(
            plan,
            expected_plan_hash=plan.plan_hash,
            provider=provider,
            reauthorization_port=AllowAllReauthorizationPort(),
            worker_id="worker-2",
        )

    release.set()
    t1.join(timeout=2.0)
    assert worker1_result[0]["status"] == "succeeded"
    assert len(provider.writes) == 3


def test_lease_renewal_and_expired_lease_fencing_takeover() -> None:
    _, plan = _approved_three_node_plan()
    clock = FakeClock()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY, lease_seconds=30, clock=clock)

    lease1 = executor.acquire_lease(plan, worker_id="worker-a")
    assert lease1.fencing_token == 1

    clock.advance(20)
    renewed = executor.renew_lease(plan, lease1)
    assert renewed.expires_at == clock.current + timedelta(seconds=30)

    clock.advance(31)
    lease2 = executor.acquire_lease(plan, worker_id="worker-b")
    assert lease2.fencing_token == 2

    with pytest.raises(LeaseContentionError):
        executor.renew_lease(plan, renewed)
    with pytest.raises(LeaseContentionError):
        executor.release_lease(plan, renewed, status=PlanStatus.SUCCEEDED)

    executor.release_lease(plan, lease2, status=PlanStatus.APPROVED)


def test_checkpoint_reauthorization_denial_at_execution_aborts_with_zero_writes() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    class DenyExecutionPort:
        def authorize(
            self,
            *,
            tenant_id: str,
            plan_id: str,
            expected_plan_hash: str,
            checkpoint: str,
            node_key: str,
            node_status: str,
        ) -> Mapping[str, Any]:
            _ = node_status
            return make_reauthorization_receipt(
                tenant_id=tenant_id,
                plan_id=plan_id,
                plan_hash=expected_plan_hash,
                checkpoint=checkpoint,
                node_key=node_key,
                allowed=False,
                reason_code="tenant_paused",
            )

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=DenyExecutionPort(),
    )
    assert receipt["status"] == "partial_failure"
    assert receipt["error_code"] == "reauthorization_required:tenant_paused"
    assert provider.writes == []


def test_checkpoint_reauthorization_denial_at_node_stops_before_contact_and_task() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    class DenyContactPort:
        def authorize(
            self,
            *,
            tenant_id: str,
            plan_id: str,
            expected_plan_hash: str,
            checkpoint: str,
            node_key: str,
            node_status: str,
        ) -> Mapping[str, Any]:
            _ = node_status
            if checkpoint == "node" and node_key == "contact":
                return make_reauthorization_receipt(
                    tenant_id=tenant_id,
                    plan_id=plan_id,
                    plan_hash=expected_plan_hash,
                    checkpoint=checkpoint,
                    node_key=node_key,
                    allowed=False,
                    reason_code="contact_opt_out_detected",
                )
            return make_reauthorization_receipt(
                tenant_id=tenant_id,
                plan_id=plan_id,
                plan_hash=expected_plan_hash,
                checkpoint=checkpoint,
                node_key=node_key,
                allowed=True,
            )

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=DenyContactPort(),
    )
    assert receipt["status"] == "partial_failure"
    assert receipt["error_code"] == "reauthorization_required:contact_opt_out_detected"
    assert [w[0] for w in provider.writes] == ["Account"]
    assert plan.node_by_key("account").status == NodeStatus.READBACK_SUCCEEDED
    assert plan.node_by_key("contact").status == NodeStatus.PENDING
    assert plan.node_by_key("task").status == NodeStatus.PENDING


def test_malformed_reauthorization_receipt_fails_closed() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    class BrokenAuthPort:
        def authorize(self, **_kwargs: Any) -> Mapping[str, Any]:
            return {"allowed": True}

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=BrokenAuthPort(),
    )
    assert receipt["status"] == "partial_failure"
    assert receipt["error_code"] == "reauthorization_required:reauthorization_receipt_invalid"
    assert provider.writes == []


def test_mid_run_graph_authority_drift_blocks_remaining_nodes() -> None:
    registry = MappingGraphRegistry()
    rev1 = registry.register(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                target_object="Account",
                source_key="account",
                fields=(FieldMapping("name", "Name", required=True),),
                readback_fields=("Name",),
            ),
            MappingNode(
                node_key="contact",
                target_object="Contact",
                source_key="contact",
                depends_on=("account",),
                dependency_bindings=(MappingBinding("account_ref", "account"),),
                fields=(
                    FieldMapping("email", "Email", required=True),
                    FieldMapping("account_ref", "AccountId", required=True),
                ),
                readback_fields=("Email", "AccountId"),
            ),
        ),
    )
    registry.activate(rev1, expected_active_hash=None)
    plan = compile_effect_plan(
        graph=rev1,
        sources={"account": {"name": "Northwind"}, "contact": {"email": "ada@northwind.example"}},
        idempotency_key="mid-drift",
    )
    approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="apr-mid")

    provider = ScriptedProvider()

    def mutate_registry_after_account(target_object: str, _payload: Mapping[str, Any]) -> None:
        if target_object == "Account":
            rev2 = registry.register(
                tenant_id="org-1",
                provider_key="salesforce",
                nodes=(
                    MappingNode(
                        node_key="account",
                        target_object="Account",
                        source_key="account",
                        fields=(
                            FieldMapping("name", "Name", transform="uppercase", required=True),
                        ),
                        readback_fields=("Name",),
                    ),
                ),
            )
            registry.activate(rev2, expected_active_hash=rev1.content_hash)

    provider.on_write_hook = mutate_registry_after_account
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)
    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
        graph_authority=registry,
    )
    assert receipt["status"] == "blocked"
    assert receipt["error_code"] == "mapping_authority_changed"
    assert [w[0] for w in provider.writes] == ["Account"]
    assert plan.node_by_key("contact").status == NodeStatus.BLOCKED


def test_uncertain_write_recovers_via_reconcile_without_double_writing() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    provider.commit_before_write_error.add("Contact")
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    first = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert first["status"] == "partial_failure"
    assert first["error_code"] == "uncertain_provider_write"
    assert plan.node_by_key("account").status == NodeStatus.READBACK_SUCCEEDED
    assert plan.node_by_key("contact").status == NodeStatus.IN_FLIGHT
    assert plan.node_by_key("task").status == NodeStatus.PENDING

    second = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert second["status"] == "succeeded"
    assert second["complete"] is True
    assert [w[0] for w in provider.writes] == ["Account", "Contact", "Task"]
    assert len(provider.reconciles) == 1
    assert provider.reconciles[0][0] == "Contact"
    assert plan.node_by_key("contact").provider_action == "reconciled"


def test_unresolved_reconciliation_blocks_instead_of_double_writing() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    provider.fail_write_on.add("Account")
    provider.reconcile_found = False
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    first = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert first["status"] == "partial_failure"
    assert plan.node_by_key("account").status == NodeStatus.IN_FLIGHT

    provider.fail_write_on.clear()
    second = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert second["status"] == "blocked"
    assert second["error_code"] == "uncertain_submission_unresolved"
    assert len(provider.writes) == 1


def test_readback_failure_is_resumable_without_rewriting_node() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    provider.fail_readback_on.add("Contact")
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    first = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert first["status"] == "partial_failure"
    assert first["error_code"] == "readback_failed"
    assert plan.node_by_key("contact").status == NodeStatus.WRITE_SUCCEEDED

    second = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert second["status"] == "succeeded"
    assert [w[0] for w in provider.writes] == ["Account", "Contact", "Task"]


def test_zero_pii_readback_receipt_pseudonymizes_ids_and_values() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    serialized = json.dumps(receipt, sort_keys=True)
    for sensitive in (
        "ada@northwind.example",
        "Lovelace",
        "Northwind Logistics",
        "Launch review",
        "acc-0001",
        "con-0002",
        "tas-0003",
    ):
        assert sensitive.lower() not in serialized.lower()

    contact_rb = receipt["nodes"][1]["readback_receipt"]
    assert contact_rb["schema_version"] == READBACK_RESULT_SCHEMA
    assert contact_rb["field_count"] == 3
    assert len(contact_rb["object_ref"]) == 64

    rb_same_key = build_safe_readback_receipt(
        pseudonym_key=TEST_KEY,
        tenant_id="org-1",
        provider_key="salesforce",
        target_object="Contact",
        external_id="con-0002",
        requested_fields=("Email", "LastName", "AccountId"),
        observed_fields={
            "Email": "ada@northwind.example",
            "LastName": "Lovelace",
            "AccountId": "acc-0001",
        },
    )
    rb_alt_key = build_safe_readback_receipt(
        pseudonym_key=ALT_KEY,
        tenant_id="org-1",
        provider_key="salesforce",
        target_object="Contact",
        external_id="con-0002",
        requested_fields=("Email", "LastName", "AccountId"),
        observed_fields={
            "Email": "ada@northwind.example",
            "LastName": "Lovelace",
            "AccountId": "acc-0001",
        },
    )
    assert rb_same_key["object_ref"] == contact_rb["object_ref"]
    assert rb_alt_key["object_ref"] != contact_rb["object_ref"]


def test_readback_receipt_enforces_strict_8192_byte_cap_fail_closed() -> None:
    long_fields = [f"custom_field_{idx:02d}_" + ("x" * 350) for idx in range(20)]
    observed = {name: "value" for name in long_fields}
    with pytest.raises(ReadbackOversizeError):
        build_safe_readback_receipt(
            pseudonym_key=TEST_KEY,
            tenant_id="org-1",
            provider_key="salesforce",
            target_object="Account",
            external_id="acc-999",
            requested_fields=long_fields,
            observed_fields=observed,
            max_bytes=READBACK_RECEIPT_MAX_BYTES,
        )


def test_readback_receipt_rejects_excess_fields_and_records() -> None:
    too_many_fields = [f"f_{i}" for i in range(21)]
    with pytest.raises(ReadbackOversizeError):
        build_safe_readback_receipt(
            pseudonym_key=TEST_KEY,
            tenant_id="org-1",
            provider_key="salesforce",
            target_object="Account",
            external_id="acc-1",
            requested_fields=too_many_fields,
            observed_fields={name: "v" for name in too_many_fields},
        )

    with pytest.raises(ReadbackOversizeError):
        build_safe_readback_receipt(
            pseudonym_key=TEST_KEY,
            tenant_id="org-1",
            provider_key="salesforce",
            target_object="Account",
            external_id="acc-1",
            requested_fields=("Name",),
            observed_fields={"Name": "Northwind"},
            record_count=11,
        )


def test_readback_receipt_detects_value_types_and_rejects_missing_fields() -> None:
    receipt = build_safe_readback_receipt(
        pseudonym_key=TEST_KEY,
        tenant_id="org-1",
        provider_key="salesforce",
        target_object="Opportunity",
        external_id="opp-1",
        requested_fields=("Amount", "CloseDate", "CreatedAt", "IsClosed", "Note", "Stage"),
        observed_fields={
            "Amount": 12500.5,
            "CloseDate": "2026-06-30",
            "CreatedAt": "2026-06-01T10:00:00Z",
            "IsClosed": False,
            "Note": None,
            "Stage": "Negotiation",
        },
    )
    by_name = {entry["name"]: entry for entry in receipt["fields"]}
    assert by_name["Amount"]["value_type"] == "number"
    assert by_name["CloseDate"]["value_type"] == "date"
    assert by_name["CreatedAt"]["value_type"] == "datetime"
    assert by_name["IsClosed"]["value_type"] == "boolean"
    assert by_name["Note"]["value_type"] == "null"
    assert by_name["Note"]["present"] is False
    assert by_name["Stage"]["value_type"] == "string"

    with pytest.raises(ReadbackVerificationError):
        build_safe_readback_receipt(
            pseudonym_key=TEST_KEY,
            tenant_id="org-1",
            provider_key="salesforce",
            target_object="Opportunity",
            external_id="opp-1",
            requested_fields=("Amount", "Stage"),
            observed_fields={"Amount": 100},
        )


def test_oversize_readback_during_execution_reports_response_oversize() -> None:
    long_fields = tuple(f"long_col_{idx:02d}_" + ("k" * 350) for idx in range(20))
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                target_object="Account",
                source_key="account",
                fields=(FieldMapping("name", "Name", required=True),),
                readback_fields=long_fields,
            ),
        ),
    )
    plan = compile_effect_plan(
        graph=graph,
        sources={"account": {"name": "Northwind"}},
        idempotency_key="oversize-exec",
    )
    approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="apr-ovr")
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert receipt["status"] == "partial_failure"
    assert receipt["error_code"] == "response_oversize"
    assert plan.node_by_key("account").readback_receipt is None


def test_reexecuting_succeeded_plan_is_idempotent_noop() -> None:
    _, plan = _approved_three_node_plan()
    provider = ScriptedProvider()
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    first = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    second = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert first["status"] == "succeeded"
    assert second["status"] == "succeeded"
    assert len(provider.writes) == 3


def test_batching_provider_adapter_executes_plan_and_drops_missing_custom_field() -> None:
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                target_object="Account",
                source_key="account",
                fields=(
                    FieldMapping("name", "Name", required=True),
                    FieldMapping("score", "Missing_Score__c", required=False),
                ),
                readback_fields=("Name",),
            ),
        ),
    )
    plan = compile_effect_plan(
        graph=graph,
        sources={"account": {"name": "Northwind", "score": 99}},
        idempotency_key="adapter-run-1",
    )
    approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="apr-adp")

    backend = InMemoryCRMBackend(schemas={"Account": ("Id", "Name")}, id_field="Id")
    client = BatchingCRMClient(provider="salesforce", backend=backend)
    provider = BatchingCrmProviderAdapter(tenant_id="org-1", client=client, backend=backend)
    executor = EffectPlanExecutor(pseudonym_key=TEST_KEY)

    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
    )
    assert receipt["status"] == "succeeded"
    assert provider.dropped_fields_by_node == {"Account": ("Missing_Score__c",)}
