"""Deterministic CRM effect plan compiler and hash-bound approval binding."""

from __future__ import annotations

import hmac
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from crm_effect_dag._canonical import require_non_empty_text, sha256_canonical
from crm_effect_dag.graph import (
    DEPENDENCY_REF_KEY,
    MISSING,
    CompiledMappingGraph,
    MappingGraphError,
    MappingGraphRegistry,
)

PLAN_SCHEMA = "crm_effect_plan.v1"
APPROVAL_SCHEMA = "crm_effect_plan_approval.v1"
MAX_IDEMPOTENCY_KEY_LENGTH = 255


class EffectPlanError(ValueError):
    """Base error for CRM effect plan compilation, approval, or execution."""


class PlanValidationError(EffectPlanError):
    """Raised when source inputs cannot satisfy a compiled mapping graph."""


class ApprovalDriftError(EffectPlanError):
    """Raised when a plan hash or graph authority drifted since review."""


class IdempotencyConflictError(EffectPlanError):
    """Raised when one idempotency key is reused for different plan input."""


class NodeStatus(StrEnum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    WRITE_SUCCEEDED = "write_succeeded"
    READBACK_SUCCEEDED = "readback_succeeded"
    BLOCKED = "blocked"


class PlanStatus(StrEnum):
    COMPILED = "compiled"
    APPROVED = "approved"
    EXECUTING = "executing"
    PARTIAL_FAILURE = "partial_failure"
    SUCCEEDED = "succeeded"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class ApprovalReceipt:
    """Hash-bound approval evidence tied to one exact compiled plan hash."""

    schema: str
    tenant_id: str
    plan_id: str
    plan_hash: str
    approval_reference: str
    approval_hash: str
    approved_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "tenant_id": self.tenant_id,
            "plan_id": self.plan_id,
            "plan_hash": self.plan_hash,
            "approval_reference": self.approval_reference,
            "approval_hash": self.approval_hash,
            "approved_at": self.approved_at.isoformat(),
        }


@dataclass
class EffectPlanNode:
    """One compiled CRM object write node inside an EffectPlan."""

    ordinal: int
    node_key: str
    kind: str
    target_object: str
    depends_on: tuple[str, ...]
    dependency_bindings: dict[str, str]
    readback_fields: tuple[str, ...]
    payload: dict[str, Any]
    payload_hash: str
    idempotency_key: str
    correlation_key: str
    status: NodeStatus = NodeStatus.PENDING
    attempt_count: int = 0
    external_id: str = ""
    provider_action: str = ""
    error_code: str = ""
    readback_receipt: dict[str, Any] | None = None
    authorization_receipt: dict[str, Any] | None = None

    def to_projection(self) -> dict[str, Any]:
        if sha256_canonical(self.payload) != self.payload_hash:
            raise ApprovalDriftError(
                f"effect plan node {self.node_key!r} payload drifted from compiled hash"
            )
        return {
            "ordinal": self.ordinal,
            "node_key": self.node_key,
            "kind": self.kind,
            "target_object": self.target_object,
            "depends_on": list(self.depends_on),
            "dependency_bindings": {
                key: self.dependency_bindings[key] for key in sorted(self.dependency_bindings)
            },
            "readback_fields": list(self.readback_fields),
            "payload_hash": self.payload_hash,
        }

    def to_redacted_dict(self) -> dict[str, Any]:
        return {
            "ordinal": self.ordinal,
            "node_key": self.node_key,
            "kind": self.kind,
            "target_object": self.target_object,
            "status": self.status.value,
            "depends_on": list(self.depends_on),
            "readback_fields": list(self.readback_fields),
            "payload_hash": self.payload_hash,
            "idempotency_key": self.idempotency_key,
            "correlation_key": self.correlation_key,
            "attempt_count": self.attempt_count,
            "error_code": self.error_code,
            "readback_receipt": dict(self.readback_receipt) if self.readback_receipt else None,
            "authorization_receipt": (
                dict(self.authorization_receipt) if self.authorization_receipt else None
            ),
        }


@dataclass
class EffectPlan:
    """Compiled multi-object CRM effect plan with canonical plan_hash authority."""

    schema: str
    plan_id: str
    tenant_id: str
    provider_key: str
    graph_id: str
    graph_revision: int
    graph_hash: str
    idempotency_key: str
    request_hash: str
    plan_hash: str
    nodes: tuple[EffectPlanNode, ...]
    status: PlanStatus = PlanStatus.COMPILED
    approval: ApprovalReceipt | None = None
    error_code: str = ""
    authorization_receipt: dict[str, Any] | None = None
    lease_token: str = ""
    lease_owner: str = ""
    lease_expires_at: datetime | None = None
    fencing_token: int = 0
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def recompute_plan_hash(self) -> str:
        node_projections = [node.to_projection() for node in self.nodes]
        return sha256_canonical(
            {
                "schema": self.schema,
                "tenant_id": self.tenant_id,
                "provider_key": self.provider_key,
                "graph_id": self.graph_id,
                "graph_revision": self.graph_revision,
                "graph_hash": self.graph_hash,
                "idempotency_key": self.idempotency_key,
                "nodes": node_projections,
            }
        )

    def verify_integrity(self) -> None:
        actual_hash = self.recompute_plan_hash()
        if not hmac.compare_digest(actual_hash, self.plan_hash):
            raise ApprovalDriftError("effect plan content drifted from compiled plan_hash")

    def verify_approval(self) -> bool:
        if self.approval is None:
            return False
        if not hmac.compare_digest(self.approval.plan_hash, self.plan_hash):
            return False
        expected = _compute_approval_hash(
            tenant_id=self.tenant_id,
            plan_id=self.plan_id,
            plan_hash=self.plan_hash,
            approval_reference=self.approval.approval_reference,
        )
        return hmac.compare_digest(expected, self.approval.approval_hash)

    def node_by_key(self, node_key: str) -> EffectPlanNode:
        for node in self.nodes:
            if node.node_key == node_key:
                return node
        raise KeyError(f"unknown node_key: {node_key}")

    def to_redacted_dict(self) -> dict[str, Any]:
        complete = bool(self.nodes) and all(
            node.status == NodeStatus.READBACK_SUCCEEDED for node in self.nodes
        )
        return {
            "schema": self.schema,
            "plan_id": self.plan_id,
            "tenant_id": self.tenant_id,
            "provider_key": self.provider_key,
            "graph_id": self.graph_id,
            "graph_revision": self.graph_revision,
            "graph_hash": self.graph_hash,
            "idempotency_key": self.idempotency_key,
            "plan_hash": self.plan_hash,
            "status": self.status.value,
            "complete": complete,
            "approved": self.verify_approval(),
            "error_code": self.error_code,
            "nodes": [node.to_redacted_dict() for node in self.nodes],
            "redacted": True,
        }


def node_idempotency_key(
    *,
    tenant_id: str,
    plan_idempotency_key: str,
    node_key: str,
    kind: str = "write",
) -> str:
    """Derive one deterministic idempotency or correlation key per plan node."""
    digest = sha256_canonical(
        {
            "tenant_id": tenant_id,
            "plan_idempotency_key": plan_idempotency_key,
            "node_key": node_key,
            "kind": kind,
        }
    )
    return f"crm-effect:{kind}:{digest}"


def _compute_approval_hash(
    *,
    tenant_id: str,
    plan_id: str,
    plan_hash: str,
    approval_reference: str,
) -> str:
    return sha256_canonical(
        {
            "schema": APPROVAL_SCHEMA,
            "tenant_id": tenant_id,
            "plan_id": plan_id,
            "plan_hash": plan_hash,
            "approval_reference": approval_reference,
        }
    )


def compile_effect_plan(
    *,
    graph: CompiledMappingGraph,
    sources: Mapping[str, Mapping[str, Any]],
    idempotency_key: str,
    plan_id: str | None = None,
    plan_store: dict[tuple[str, str], EffectPlan] | None = None,
    now: datetime | None = None,
) -> EffectPlan:
    """Compile an immutable graph and input sources into a hash-pinned EffectPlan."""
    if not isinstance(graph, CompiledMappingGraph):
        raise PlanValidationError("graph must be a CompiledMappingGraph")
    try:
        graph.verify_integrity()
    except MappingGraphError as exc:
        raise PlanValidationError(str(exc)) from exc

    try:
        plan_key = require_non_empty_text(idempotency_key, field="idempotency_key")
    except ValueError as exc:
        raise PlanValidationError(str(exc)) from exc
    if len(plan_key) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise PlanValidationError(
            f"idempotency_key must be at most {MAX_IDEMPOTENCY_KEY_LENGTH} characters"
        )
    if not isinstance(sources, Mapping):
        raise PlanValidationError("sources must be a mapping of source_key to record object")

    try:
        source_hash = sha256_canonical(dict(sources))
    except ValueError as exc:
        raise PlanValidationError(str(exc)) from exc

    compiled_nodes: list[EffectPlanNode] = []
    node_projections: list[dict[str, Any]] = []

    for graph_node in graph.nodes:
        source_record = sources.get(graph_node.source_key)
        if not isinstance(source_record, Mapping):
            raise PlanValidationError(f"missing source record for key: {graph_node.source_key}")

        binding_map = graph_node.dependency_binding_map()
        payload: dict[str, Any] = {}
        for field_rule in graph_node.fields:
            parent_node_key = binding_map.get(field_rule.source_field.lower())
            if parent_node_key is not None:
                if field_rule.transform != "identity":
                    raise PlanValidationError(
                        f"dependency-bound field {field_rule.source_field!r} must use identity"
                    )
                value: Any = {DEPENDENCY_REF_KEY: parent_node_key}
            else:
                raw_value = source_record.get(field_rule.source_field, MISSING)
                try:
                    value = field_rule.apply(raw_value)
                except MappingGraphError as exc:
                    raise PlanValidationError(str(exc)) from exc

            is_missing = value is MISSING or (isinstance(value, str) and not value.strip())
            if is_missing:
                if field_rule.required:
                    raise PlanValidationError(
                        f"required source field is missing on node {graph_node.node_key!r}: "
                        f"{field_rule.source_field}"
                    )
                continue
            payload[field_rule.target_field] = value

        payload_hash = sha256_canonical(payload)
        write_key = node_idempotency_key(
            tenant_id=graph.tenant_id,
            plan_idempotency_key=plan_key,
            node_key=graph_node.node_key,
            kind="write",
        )
        correlation_key = node_idempotency_key(
            tenant_id=graph.tenant_id,
            plan_idempotency_key=plan_key,
            node_key=graph_node.node_key,
            kind="correlation",
        )
        plan_node = EffectPlanNode(
            ordinal=graph_node.ordinal,
            node_key=graph_node.node_key,
            kind=graph_node.kind,
            target_object=graph_node.target_object,
            depends_on=graph_node.depends_on,
            dependency_bindings=dict(binding_map),
            readback_fields=graph_node.readback_fields,
            payload=payload,
            payload_hash=payload_hash,
            idempotency_key=write_key,
            correlation_key=correlation_key,
        )
        compiled_nodes.append(plan_node)
        node_projections.append(plan_node.to_projection())

    plan_projection = {
        "schema": PLAN_SCHEMA,
        "tenant_id": graph.tenant_id,
        "provider_key": graph.provider_key,
        "graph_id": graph.graph_id,
        "graph_revision": graph.revision,
        "graph_hash": graph.content_hash,
        "idempotency_key": plan_key,
        "nodes": node_projections,
    }
    plan_hash = sha256_canonical(plan_projection)
    request_hash = sha256_canonical(
        {
            "plan_hash": plan_hash,
            "source_hash": source_hash,
            "idempotency_key": plan_key,
        }
    )

    store_key = (graph.tenant_id, plan_key)
    if plan_store is not None and store_key in plan_store:
        existing = plan_store[store_key]
        if existing.request_hash != request_hash or existing.plan_hash != plan_hash:
            raise IdempotencyConflictError(
                f"idempotency_key {plan_key!r} was already compiled with different input"
            )
        existing.verify_integrity()
        return existing

    resolved_plan_id = (
        require_non_empty_text(plan_id, field="plan_id")
        if plan_id is not None
        else f"plan-{plan_hash[:16]}"
    )
    compiled_plan = EffectPlan(
        schema=PLAN_SCHEMA,
        plan_id=resolved_plan_id,
        tenant_id=graph.tenant_id,
        provider_key=graph.provider_key,
        graph_id=graph.graph_id,
        graph_revision=graph.revision,
        graph_hash=graph.content_hash,
        idempotency_key=plan_key,
        request_hash=request_hash,
        plan_hash=plan_hash,
        nodes=tuple(compiled_nodes),
        created_at=now or datetime.now(UTC),
    )
    if plan_store is not None:
        plan_store[store_key] = compiled_plan
    return compiled_plan


def approve_effect_plan(
    plan: EffectPlan,
    *,
    expected_plan_hash: str,
    approval_reference: str,
    graph_authority: CompiledMappingGraph | MappingGraphRegistry | None = None,
    now: datetime | None = None,
) -> ApprovalReceipt:
    """Bind one explicit approval receipt to an exact compiled plan_hash."""
    try:
        reference = require_non_empty_text(approval_reference, field="approval_reference")
        expected = require_non_empty_text(expected_plan_hash, field="expected_plan_hash")
    except ValueError as exc:
        raise EffectPlanError(str(exc)) from exc

    plan.verify_integrity()
    if not hmac.compare_digest(plan.plan_hash, expected):
        raise ApprovalDriftError("plan hash drifted since review; recompile and re-approve")

    if graph_authority is not None:
        active_graph = (
            graph_authority.active_graph(
                tenant_id=plan.tenant_id,
                provider_key=plan.provider_key,
            )
            if isinstance(graph_authority, MappingGraphRegistry)
            else graph_authority
        )
        active_graph.verify_integrity()
        if (
            active_graph.graph_id != plan.graph_id
            or active_graph.revision != plan.graph_revision
            or not hmac.compare_digest(active_graph.content_hash, plan.graph_hash)
        ):
            raise ApprovalDriftError("active mapping graph changed; plan approval is stale")

    approval_hash = _compute_approval_hash(
        tenant_id=plan.tenant_id,
        plan_id=plan.plan_id,
        plan_hash=plan.plan_hash,
        approval_reference=reference,
    )
    if plan.approval is not None:
        if hmac.compare_digest(plan.approval.approval_hash, approval_hash):
            return plan.approval
        raise ApprovalDriftError("effect plan already holds a different approval reference")

    if plan.status != PlanStatus.COMPILED:
        raise EffectPlanError(f"effect plan cannot be approved from status {plan.status.value!r}")

    receipt = ApprovalReceipt(
        schema=APPROVAL_SCHEMA,
        tenant_id=plan.tenant_id,
        plan_id=plan.plan_id,
        plan_hash=plan.plan_hash,
        approval_reference=reference,
        approval_hash=approval_hash,
        approved_at=now or datetime.now(UTC),
    )
    plan.approval = receipt
    plan.status = PlanStatus.APPROVED
    return receipt
