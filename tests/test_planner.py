"""Behavioral tests for effect plan compilation and hash-bound approval."""

from __future__ import annotations

import json

import pytest

from crm_effect_dag import (
    DEPENDENCY_REF_KEY,
    PLAN_SCHEMA,
    ApprovalDriftError,
    EffectPlanError,
    FieldMapping,
    IdempotencyConflictError,
    MappingBinding,
    MappingGraphRegistry,
    MappingNode,
    PlanStatus,
    PlanValidationError,
    ValueMapRule,
    approve_effect_plan,
    compile_effect_plan,
    compile_mapping_graph,
    node_idempotency_key,
)


def _three_node_graph(tenant_id: str = "org-1"):
    return compile_mapping_graph(
        tenant_id=tenant_id,
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                kind="company",
                target_object="Account",
                source_key="account",
                fields=(
                    FieldMapping("name", "Name", transform="trim", required=True),
                    FieldMapping("domain", "Website", transform="lowercase", required=True),
                    FieldMapping("notes", "Description", transform="trim", required=False),
                ),
                readback_fields=("Name", "Website"),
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
                    FieldMapping("code", "RegionCode__c", transform="uppercase", required=False),
                    FieldMapping("account_ref", "AccountId", required=True),
                ),
                readback_fields=("Email", "AccountId"),
            ),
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
                        value_map=ValueMapRule.from_mapping(
                            {"p1": "High", "p2": "Normal"},
                            unmapped="refuse",
                        ),
                    ),
                    FieldMapping("status", "Status", transform="constant", constant_value="Open"),
                    FieldMapping("account_ref", "WhatId", required=True),
                    FieldMapping("contact_ref", "WhoId", required=True),
                ),
                readback_fields=("Subject", "Priority", "Status", "WhatId", "WhoId"),
            ),
        ),
    )


def _valid_sources() -> dict[str, dict[str, str]]:
    return {
        "account": {"name": "  Northwind Logistics  ", "domain": "NORTHWIND.EXAMPLE"},
        "contact": {"email": "ADA@NORTHWIND.EXAMPLE", "code": "us-east"},
        "task": {"subject": "  Kickoff call  ", "priority": "p1"},
    }


def test_compile_effect_plan_injects_dependency_refs_and_applies_transforms() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(
        graph=graph,
        sources=_valid_sources(),
        idempotency_key="run-001",
    )
    assert plan.schema == PLAN_SCHEMA
    assert plan.status == PlanStatus.COMPILED
    assert [n.node_key for n in plan.nodes] == ["account", "contact", "task"]

    account = plan.node_by_key("account")
    assert account.payload == {"Name": "Northwind Logistics", "Website": "northwind.example"}

    contact = plan.node_by_key("contact")
    assert contact.payload == {
        "Email": "ada@northwind.example",
        "RegionCode__c": "US-EAST",
        "AccountId": {DEPENDENCY_REF_KEY: "account"},
    }

    task = plan.node_by_key("task")
    assert task.payload == {
        "Subject": "Kickoff call",
        "Priority": "High",
        "Status": "Open",
        "WhatId": {DEPENDENCY_REF_KEY: "account"},
        "WhoId": {DEPENDENCY_REF_KEY: "contact"},
    }


def test_plan_hash_is_deterministic_across_dict_insertion_order() -> None:
    graph = _three_node_graph()
    sources_a = {
        "account": {"name": "Northwind", "domain": "northwind.example"},
        "contact": {"email": "ada@northwind.example", "code": "eu"},
        "task": {"subject": "Kickoff", "priority": "p2"},
    }
    sources_b = {
        "task": {"priority": "p2", "subject": "Kickoff"},
        "contact": {"code": "eu", "email": "ada@northwind.example"},
        "account": {"domain": "northwind.example", "name": "Northwind"},
    }
    plan_a = compile_effect_plan(graph=graph, sources=sources_a, idempotency_key="key-order-test")
    plan_b = compile_effect_plan(graph=graph, sources=sources_b, idempotency_key="key-order-test")
    assert plan_a.plan_hash == plan_b.plan_hash
    assert plan_a.request_hash == plan_b.request_hash


def test_node_idempotency_keys_are_deterministic_and_scoped() -> None:
    k1 = node_idempotency_key(
        tenant_id="org-1",
        plan_idempotency_key="run-1",
        node_key="account",
        kind="write",
    )
    k2 = node_idempotency_key(
        tenant_id="org-1",
        plan_idempotency_key="run-1",
        node_key="account",
        kind="write",
    )
    k_other_tenant = node_idempotency_key(
        tenant_id="org-2",
        plan_idempotency_key="run-1",
        node_key="account",
        kind="write",
    )
    k_corr = node_idempotency_key(
        tenant_id="org-1",
        plan_idempotency_key="run-1",
        node_key="account",
        kind="correlation",
    )
    assert k1 == k2
    assert k1 != k_other_tenant
    assert k1 != k_corr
    assert k1.startswith("crm-effect:write:")


def test_plan_store_reuses_identical_plan_and_rejects_conflicting_input() -> None:
    graph = _three_node_graph()
    store = {}
    first = compile_effect_plan(
        graph=graph,
        sources=_valid_sources(),
        idempotency_key="idem-42",
        plan_store=store,
    )
    second = compile_effect_plan(
        graph=graph,
        sources=_valid_sources(),
        idempotency_key="idem-42",
        plan_store=store,
    )
    assert second is first

    changed = _valid_sources()
    changed["task"]["subject"] = "Different subject"
    with pytest.raises(IdempotencyConflictError):
        compile_effect_plan(
            graph=graph,
            sources=changed,
            idempotency_key="idem-42",
            plan_store=store,
        )


def test_missing_required_field_raises_plan_validation_error() -> None:
    graph = _three_node_graph()
    sources = _valid_sources()
    sources["account"]["name"] = "   "
    with pytest.raises(PlanValidationError):
        compile_effect_plan(graph=graph, sources=sources, idempotency_key="missing-req")


def test_unmapped_refuse_value_map_raises_plan_validation_error() -> None:
    graph = _three_node_graph()
    sources = _valid_sources()
    sources["task"]["priority"] = "p99"
    with pytest.raises(PlanValidationError):
        compile_effect_plan(graph=graph, sources=sources, idempotency_key="bad-vm")


def test_approve_effect_plan_binds_exact_hash_and_is_idempotent() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="approve-1")
    receipt = approve_effect_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        approval_reference="ticket-100",
    )
    assert plan.status == PlanStatus.APPROVED
    assert plan.verify_approval() is True
    assert receipt.plan_hash == plan.plan_hash

    replayed = approve_effect_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        approval_reference="ticket-100",
    )
    assert replayed == receipt


def test_approve_effect_plan_rejects_drifted_plan_hash() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="drift-1")
    with pytest.raises(ApprovalDriftError):
        approve_effect_plan(
            plan,
            expected_plan_hash="a" * 64,
            approval_reference="ticket-101",
        )
    assert plan.status == PlanStatus.COMPILED
    assert plan.approval is None


def test_approve_effect_plan_detects_post_compile_payload_tampering() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="tamper-1")
    original_hash = plan.plan_hash
    plan.node_by_key("account").payload["Name"] = "Tampered Corp"
    with pytest.raises(ApprovalDriftError):
        approve_effect_plan(
            plan,
            expected_plan_hash=original_hash,
            approval_reference="ticket-102",
        )


def test_approve_effect_plan_rejects_different_second_approval_reference() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="dup-ref")
    approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="ticket-A")
    with pytest.raises(ApprovalDriftError):
        approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="ticket-B")


def test_approve_effect_plan_rejects_stale_graph_authority() -> None:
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
        ),
    )
    registry.activate(rev1, expected_active_hash=None)
    plan = compile_effect_plan(
        graph=rev1,
        sources={"account": {"name": "Northwind"}},
        idempotency_key="graph-drift-1",
    )

    rev2 = registry.register(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="account",
                target_object="Account",
                source_key="account",
                fields=(FieldMapping("name", "Name", transform="uppercase", required=True),),
                readback_fields=("Name",),
            ),
        ),
    )
    registry.activate(rev2, expected_active_hash=rev1.content_hash)

    with pytest.raises(ApprovalDriftError):
        approve_effect_plan(
            plan,
            expected_plan_hash=plan.plan_hash,
            approval_reference="ticket-stale",
            graph_authority=registry,
        )


def test_redacted_plan_dict_contains_zero_raw_source_pii() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="redact-1")
    serialized = json.dumps(plan.to_redacted_dict())
    assert "ada@northwind.example" not in serialized.lower()
    assert "Northwind Logistics" not in serialized
    assert "Kickoff call" not in serialized
    assert plan.to_redacted_dict()["redacted"] is True


def test_approve_effect_plan_rejects_non_compiled_status() -> None:
    graph = _three_node_graph()
    plan = compile_effect_plan(graph=graph, sources=_valid_sources(), idempotency_key="status-err")
    plan.status = PlanStatus.BLOCKED
    with pytest.raises(EffectPlanError):
        approve_effect_plan(plan, expected_plan_hash=plan.plan_hash, approval_reference="ticket-x")
