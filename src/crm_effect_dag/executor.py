"""Lease-fenced, checkpoint-reauthorized DAG executor with zero-PII readback proofs."""

from __future__ import annotations

import hmac
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4

from crm_effect_dag._canonical import (
    canonical_json_dumps,
    hmac_pseudonym,
    require_non_empty_text,
    sha256_canonical,
)
from crm_effect_dag.batch_client import BatchingCRMClient, InMemoryCRMBackend, RequestScopedCache
from crm_effect_dag.graph import (
    DEPENDENCY_REF_KEY,
    CompiledMappingGraph,
    MappingGraphError,
    MappingGraphRegistry,
)
from crm_effect_dag.planner import (
    ApprovalDriftError,
    EffectPlan,
    EffectPlanError,
    EffectPlanNode,
    NodeStatus,
    PlanStatus,
)

PLAN_RECEIPT_SCHEMA = "crm_effect_plan_receipt.v1"
READBACK_RESULT_SCHEMA = "integration_readback_result.v1"
READBACK_CONTRACT_VERSION = 1
RECONCILIATION_RECEIPT_SCHEMA = "crm_effect_reconciliation.v1"
REAUTHORIZATION_RECEIPT_SCHEMA = "crm_effect_reauthorization.v1"

READBACK_RECEIPT_MAX_BYTES = 8192
READBACK_MAX_RECORDS = 10
READBACK_MAX_FIELDS = 20
DEFAULT_LEASE_SECONDS = 900

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?$"
)
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class ExecutionError(EffectPlanError):
    """Base error raised during effect plan execution."""


class LeaseContentionError(ExecutionError):
    """Raised when an execution lease is held by another worker or fenced."""


class ReadbackVerificationError(ExecutionError):
    """Raised when a provider readback response fails schema or identity checks."""


class ReadbackOversizeError(ReadbackVerificationError):
    """Raised when a safe readback receipt exceeds record, field, or 8,192-byte caps."""


@runtime_checkable
class CrmEffectProviderPort(Protocol):
    """Provider-neutral write, readback, and uncertain-write reconciliation contract."""

    provider_key: str
    tenant_id: str

    def write_node(
        self,
        *,
        target_object: str,
        payload: Mapping[str, Any],
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]: ...

    def readback_node(
        self,
        *,
        target_object: str,
        external_id: str,
        fields: Sequence[str],
        correlation_key: str,
    ) -> Mapping[str, Any]: ...

    def reconcile_node(
        self,
        *,
        target_object: str,
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]: ...


@runtime_checkable
class CrmEffectReauthorizationPort(Protocol):
    """Per-checkpoint authorization gate evaluated before execution and every node."""

    def authorize(
        self,
        *,
        tenant_id: str,
        plan_id: str,
        expected_plan_hash: str,
        checkpoint: str,
        node_key: str,
        node_status: str,
    ) -> Mapping[str, Any]: ...


@dataclass(frozen=True)
class ExecutionLease:
    """Renewable execution lease bound to one worker and monotonic fencing token."""

    plan_id: str
    worker_id: str
    lease_token: str
    fencing_token: int
    acquired_at: datetime
    expires_at: datetime


def make_reauthorization_receipt(
    *,
    tenant_id: str,
    plan_id: str,
    plan_hash: str,
    checkpoint: str,
    node_key: str,
    allowed: bool,
    reason_code: str = "",
) -> dict[str, Any]:
    """Construct a closed, redacted reauthorization receipt."""
    clean_reason = reason_code.strip()[:80]
    if allowed and clean_reason:
        raise ValueError("allowed reauthorization receipt must have an empty reason_code")
    if not allowed and not clean_reason:
        raise ValueError("denied reauthorization receipt must include a reason_code")
    authority_hash = sha256_canonical(
        {
            "tenant_id": tenant_id,
            "plan_id": plan_id,
            "plan_hash": plan_hash,
            "checkpoint": checkpoint,
            "node_key": node_key,
            "allowed": allowed,
            "reason_code": clean_reason,
        }
    )
    return {
        "schema": REAUTHORIZATION_RECEIPT_SCHEMA,
        "allowed": allowed,
        "tenant_id": tenant_id,
        "plan_id": plan_id,
        "plan_hash": plan_hash,
        "checkpoint": checkpoint,
        "node_key": node_key,
        "reason_code": clean_reason,
        "authority_hash": authority_hash,
        "redacted": True,
    }


class AllowAllReauthorizationPort:
    """Explicit opt-in reauthorization port that issues valid closed allow receipts."""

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
            allowed=True,
        )


def _infer_value_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, str):
        if _ISO_DATE_RE.match(value):
            return "date"
        if _ISO_DATETIME_RE.match(value):
            return "datetime"
        return "string"
    raise ReadbackVerificationError(
        f"unsupported readback field value type: {type(value).__name__}"
    )


def build_safe_readback_receipt(
    *,
    pseudonym_key: bytes,
    tenant_id: str,
    provider_key: str,
    target_object: str,
    external_id: str,
    requested_fields: Sequence[str],
    observed_fields: Mapping[str, Any],
    latency_ms: int = 0,
    provider_status_class: str = "2xx",
    record_count: int = 1,
    mode: str = "live",
    max_bytes: int = READBACK_RECEIPT_MAX_BYTES,
) -> dict[str, Any]:
    """Construct a zero-PII integration_readback_result.v1 receipt with strict 8,192-byte cap."""
    if not isinstance(record_count, int) or isinstance(record_count, bool):
        raise ReadbackVerificationError("record_count must be an integer")
    if record_count < 0 or record_count > READBACK_MAX_RECORDS:
        raise ReadbackOversizeError(
            f"readback record_count {record_count} exceeds cap of {READBACK_MAX_RECORDS}"
        )
    if len(requested_fields) == 0:
        raise ReadbackVerificationError("requested_fields must be non-empty")
    if len(requested_fields) > READBACK_MAX_FIELDS:
        raise ReadbackOversizeError(
            f"readback field count {len(requested_fields)} exceeds cap of {READBACK_MAX_FIELDS}"
        )
    if not isinstance(observed_fields, Mapping):
        raise ReadbackVerificationError("observed_fields must be a mapping")
    if provider_status_class not in ("", "2xx", "4xx", "5xx"):
        raise ReadbackVerificationError(f"invalid provider_status_class: {provider_status_class!r}")
    if mode not in ("read_only", "live"):
        raise ReadbackVerificationError(f"invalid readback mode: {mode!r}")

    sorted_requested = sorted(set(requested_fields))
    if len(sorted_requested) != len(requested_fields):
        raise ReadbackVerificationError("requested_fields must not contain duplicates")
    if set(observed_fields) != set(sorted_requested):
        missing = sorted(set(sorted_requested) - set(observed_fields))
        extra = sorted(set(observed_fields) - set(sorted_requested))
        raise ReadbackVerificationError(
            f"readback fields mismatch: missing={missing}, extra={extra}"
        )

    object_ref = hmac_pseudonym(
        pseudonym_key,
        namespace="object_id",
        value=f"{tenant_id}:{provider_key}:{target_object}:{external_id}",
    )
    request_digest = sha256_canonical(
        {
            "contract_version": READBACK_CONTRACT_VERSION,
            "tenant_id": tenant_id,
            "provider_key": provider_key,
            "target_object": target_object,
            "object_ref": object_ref,
            "fields": sorted_requested,
        }
    )

    safe_fields: list[dict[str, Any]] = []
    for field_name in sorted_requested:
        raw_value = observed_fields[field_name]
        value_type = _infer_value_type(raw_value)
        value_digest = hmac_pseudonym(
            pseudonym_key,
            namespace=f"field:{field_name}",
            value=canonical_json_dumps(raw_value),
        )
        safe_fields.append(
            {
                "name": field_name,
                "present": raw_value is not None,
                "value_type": value_type,
                "value_digest": value_digest,
            }
        )

    bounded_latency = max(0, min(int(latency_ms), 10_000))
    receipt: dict[str, Any] = {
        "schema_version": READBACK_RESULT_SCHEMA,
        "contract_version": READBACK_CONTRACT_VERSION,
        "provider": provider_key,
        "object_type": target_object,
        "mode": mode,
        "status": "succeeded",
        "code": "",
        "record_count": record_count,
        "field_count": len(safe_fields),
        "latency_ms": bounded_latency,
        "provider_status_class": provider_status_class,
        "request_digest": request_digest,
        "object_ref": object_ref,
        "fields": safe_fields,
    }

    encoded = canonical_json_dumps(receipt).encode("utf-8")
    if len(encoded) > max_bytes:
        raise ReadbackOversizeError(
            f"serialized readback receipt is {len(encoded)} bytes, exceeding cap of {max_bytes}"
        )
    return receipt


def _validate_authorization_receipt(
    *,
    receipt: Any,
    plan: EffectPlan,
    checkpoint: str,
    node_key: str,
) -> dict[str, Any]:
    expected_keys = {
        "schema",
        "allowed",
        "tenant_id",
        "plan_id",
        "plan_hash",
        "checkpoint",
        "node_key",
        "reason_code",
        "authority_hash",
        "redacted",
    }
    if not isinstance(receipt, Mapping) or set(receipt) != expected_keys:
        raise ExecutionError("reauthorization receipt is not closed")
    allowed = receipt.get("allowed")
    reason = str(receipt.get("reason_code") or "").strip()
    authority_hash = str(receipt.get("authority_hash") or "")
    if (
        receipt.get("schema") != REAUTHORIZATION_RECEIPT_SCHEMA
        or receipt.get("redacted") is not True
        or not isinstance(allowed, bool)
        or str(receipt.get("tenant_id") or "") != plan.tenant_id
        or str(receipt.get("plan_id") or "") != plan.plan_id
        or str(receipt.get("plan_hash") or "") != plan.plan_hash
        or str(receipt.get("checkpoint") or "") != checkpoint
        or str(receipt.get("node_key") or "") != node_key
        or not _HEX64_RE.match(authority_hash)
        or (allowed and bool(reason))
        or (not allowed and not reason)
    ):
        raise ExecutionError("reauthorization receipt failed invariant checks")
    return dict(receipt)


def _validate_reconciliation_receipt(
    *,
    reconciliation: Any,
    plan: EffectPlan,
    node: EffectPlanNode,
) -> str:
    expected_keys = {
        "schema",
        "found",
        "provider_key",
        "tenant_id",
        "target_object",
        "external_id",
        "idempotency_key",
        "correlation_key",
    }
    if not isinstance(reconciliation, Mapping) or set(reconciliation) != expected_keys:
        raise ExecutionError("reconciliation receipt is not closed")
    external_id = str(reconciliation.get("external_id") or "").strip()
    if (
        reconciliation.get("schema") != RECONCILIATION_RECEIPT_SCHEMA
        or reconciliation.get("found") is not True
        or not external_id
        or str(reconciliation.get("provider_key") or "").strip().lower() != plan.provider_key
        or str(reconciliation.get("tenant_id") or "").strip() != plan.tenant_id
        or str(reconciliation.get("target_object") or "").strip() != node.target_object
        or str(reconciliation.get("idempotency_key") or "").strip() != node.idempotency_key
        or str(reconciliation.get("correlation_key") or "").strip() != node.correlation_key
    ):
        raise ExecutionError("reconciliation receipt did not prove the original write")
    return external_id


def _resolve_node_payload(
    node: EffectPlanNode,
    completed_ids: Mapping[str, str],
) -> dict[str, Any]:
    resolved: dict[str, Any] = {}
    for field_name, value in node.payload.items():
        if isinstance(value, Mapping) and set(value) == {DEPENDENCY_REF_KEY}:
            parent_key = str(value[DEPENDENCY_REF_KEY])
            parent_external_id = str(completed_ids.get(parent_key) or "").strip()
            if not parent_external_id:
                raise ExecutionError(
                    f"dependency {parent_key!r} has no verified external_id for node "
                    f"{node.node_key!r}"
                )
            resolved[field_name] = parent_external_id
        else:
            resolved[field_name] = value
    return resolved


def _provider_matches_plan(provider: CrmEffectProviderPort, plan: EffectPlan) -> bool:
    return (
        str(provider.provider_key).strip().lower() == plan.provider_key
        and str(provider.tenant_id).strip() == plan.tenant_id
    )


def _validate_graph_authority(
    *,
    plan: EffectPlan,
    graph_authority: CompiledMappingGraph | MappingGraphRegistry | None,
) -> None:
    if graph_authority is None:
        return
    try:
        active_graph = (
            graph_authority.active_graph(
                tenant_id=plan.tenant_id,
                provider_key=plan.provider_key,
            )
            if isinstance(graph_authority, MappingGraphRegistry)
            else graph_authority
        )
        active_graph.verify_integrity()
    except MappingGraphError as exc:
        raise ApprovalDriftError(str(exc)) from exc
    if (
        active_graph.graph_id != plan.graph_id
        or active_graph.revision != plan.graph_revision
        or not hmac.compare_digest(active_graph.content_hash, plan.graph_hash)
    ):
        raise ApprovalDriftError("active mapping graph drifted from approved plan")


class EffectPlanExecutor:
    """Lease-fenced topological executor for approved CRM effect plans."""

    def __init__(
        self,
        *,
        pseudonym_key: bytes,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        clock: Callable[[], datetime] | None = None,
        readback_max_bytes: int = READBACK_RECEIPT_MAX_BYTES,
    ) -> None:
        if not isinstance(pseudonym_key, (bytes, bytearray)) or len(pseudonym_key) < 16:
            raise ValueError("pseudonym_key must be bytes of at least 16 bytes")
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be at least 1")
        if readback_max_bytes < 256 or readback_max_bytes > READBACK_RECEIPT_MAX_BYTES:
            raise ValueError(
                f"readback_max_bytes must be between 256 and {READBACK_RECEIPT_MAX_BYTES}"
            )
        self._pseudonym_key = bytes(pseudonym_key)
        self.lease_seconds = lease_seconds
        self._clock = clock or (lambda: datetime.now(UTC))
        self.readback_max_bytes = readback_max_bytes
        self._lease_lock = threading.Lock()

    def acquire_lease(
        self,
        plan: EffectPlan,
        *,
        worker_id: str,
        lease_seconds: int | None = None,
    ) -> ExecutionLease:
        """Acquire a fenced execution lease or fail closed on active contention."""
        owner = require_non_empty_text(worker_id, field="worker_id")
        ttl = self.lease_seconds if lease_seconds is None else lease_seconds
        if ttl < 1:
            raise ValueError("lease_seconds must be at least 1")
        now = self._clock()
        with self._lease_lock:
            if (
                plan.lease_token
                and plan.lease_expires_at is not None
                and plan.lease_expires_at > now
            ):
                raise LeaseContentionError(
                    f"plan {plan.plan_id!r} is actively leased by worker {plan.lease_owner!r} "
                    f"(fencing_token={plan.fencing_token})"
                )
            token = uuid4().hex
            plan.fencing_token += 1
            plan.lease_token = token
            plan.lease_owner = owner
            plan.lease_expires_at = now + timedelta(seconds=ttl)
            return ExecutionLease(
                plan_id=plan.plan_id,
                worker_id=owner,
                lease_token=token,
                fencing_token=plan.fencing_token,
                acquired_at=now,
                expires_at=plan.lease_expires_at,
            )

    def renew_lease(
        self,
        plan: EffectPlan,
        lease: ExecutionLease,
        *,
        lease_seconds: int | None = None,
    ) -> ExecutionLease:
        """Renew an owned, unexpired execution lease and verify its fencing token."""
        ttl = self.lease_seconds if lease_seconds is None else lease_seconds
        if ttl < 1:
            raise ValueError("lease_seconds must be at least 1")
        now = self._clock()
        with self._lease_lock:
            if (
                plan.lease_token != lease.lease_token
                or plan.lease_owner != lease.worker_id
                or plan.fencing_token != lease.fencing_token
            ):
                raise LeaseContentionError(
                    f"lease ownership or fencing token changed for plan {plan.plan_id!r}"
                )
            if plan.lease_expires_at is None or plan.lease_expires_at <= now:
                raise LeaseContentionError(f"execution lease expired for plan {plan.plan_id!r}")
            new_expiry = now + timedelta(seconds=ttl)
            plan.lease_expires_at = new_expiry
            return ExecutionLease(
                plan_id=plan.plan_id,
                worker_id=lease.worker_id,
                lease_token=lease.lease_token,
                fencing_token=lease.fencing_token,
                acquired_at=lease.acquired_at,
                expires_at=new_expiry,
            )

    def release_lease(
        self,
        plan: EffectPlan,
        lease: ExecutionLease,
        *,
        status: PlanStatus,
        error_code: str = "",
    ) -> None:
        """Transition plan status and release the lease only if fencing ownership matches."""
        with self._lease_lock:
            if (
                plan.lease_token != lease.lease_token
                or plan.lease_owner != lease.worker_id
                or plan.fencing_token != lease.fencing_token
            ):
                raise LeaseContentionError(
                    f"cannot finish plan {plan.plan_id!r}: lease ownership changed"
                )
            plan.status = status
            plan.error_code = error_code
            plan.lease_token = ""
            plan.lease_owner = ""
            plan.lease_expires_at = None

    def execute_plan(
        self,
        plan: EffectPlan,
        *,
        expected_plan_hash: str,
        provider: CrmEffectProviderPort,
        reauthorization_port: CrmEffectReauthorizationPort,
        worker_id: str = "worker-default",
        lease_seconds: int | None = None,
        graph_authority: CompiledMappingGraph | MappingGraphRegistry | None = None,
    ) -> dict[str, Any]:
        """Execute an approved EffectPlan topologically with lease fencing and readback proofs."""
        if not isinstance(provider, CrmEffectProviderPort):
            raise ExecutionError("provider does not satisfy CrmEffectProviderPort")
        if not isinstance(reauthorization_port, CrmEffectReauthorizationPort):
            raise ExecutionError(
                "reauthorization_port does not satisfy CrmEffectReauthorizationPort"
            )

        plan.verify_integrity()
        if not hmac.compare_digest(plan.plan_hash, expected_plan_hash):
            raise ApprovalDriftError("plan hash does not match expected_plan_hash")
        if not _provider_matches_plan(provider, plan):
            raise ExecutionError("provider tenant or key does not match plan")
        if plan.status in (PlanStatus.SUCCEEDED, PlanStatus.BLOCKED):
            return self.build_plan_receipt(plan)
        if plan.status == PlanStatus.COMPILED or not plan.verify_approval():
            raise ExecutionError("effect plan requires valid hash-bound approval before execution")

        lease = self.acquire_lease(plan, worker_id=worker_id, lease_seconds=lease_seconds)
        plan.status = PlanStatus.EXECUTING
        plan.error_code = ""

        try:
            _validate_graph_authority(plan=plan, graph_authority=graph_authority)
        except ApprovalDriftError:
            self.release_lease(
                plan,
                lease,
                status=PlanStatus.BLOCKED,
                error_code="mapping_authority_changed",
            )
            return self.build_plan_receipt(plan)

        exec_auth = self._authorize_checkpoint(
            plan=plan,
            reauthorization_port=reauthorization_port,
            checkpoint="execution",
        )
        if exec_auth["allowed"] is not True:
            self.release_lease(
                plan,
                lease,
                status=PlanStatus.PARTIAL_FAILURE,
                error_code=f"reauthorization_required:{exec_auth['reason_code']}",
            )
            return self.build_plan_receipt(plan)

        completed_ids: dict[str, str] = {
            node.node_key: node.external_id
            for node in plan.nodes
            if node.status == NodeStatus.READBACK_SUCCEEDED and node.external_id
        }

        for node in plan.nodes:
            lease = self.renew_lease(plan, lease, lease_seconds=lease_seconds)
            if node.status == NodeStatus.READBACK_SUCCEEDED:
                completed_ids[node.node_key] = node.external_id
                continue

            try:
                _validate_graph_authority(plan=plan, graph_authority=graph_authority)
            except ApprovalDriftError:
                node.status = NodeStatus.BLOCKED
                node.error_code = "mapping_authority_changed"
                self.release_lease(
                    plan,
                    lease,
                    status=PlanStatus.BLOCKED,
                    error_code="mapping_authority_changed",
                )
                return self.build_plan_receipt(plan)

            node_auth = self._authorize_checkpoint(
                plan=plan,
                reauthorization_port=reauthorization_port,
                checkpoint="node",
                node=node,
            )
            if node_auth["allowed"] is not True:
                self.release_lease(
                    plan,
                    lease,
                    status=PlanStatus.PARTIAL_FAILURE,
                    error_code=f"reauthorization_required:{node_auth['reason_code']}",
                )
                return self.build_plan_receipt(plan)

            if node.status == NodeStatus.BLOCKED:
                self.release_lease(
                    plan,
                    lease,
                    status=PlanStatus.BLOCKED,
                    error_code=node.error_code or "node_blocked",
                )
                return self.build_plan_receipt(plan)

            if not set(node.depends_on).issubset(completed_ids):
                node.status = NodeStatus.BLOCKED
                node.error_code = "dependency_readback_incomplete"
                self.release_lease(
                    plan,
                    lease,
                    status=PlanStatus.BLOCKED,
                    error_code="dependency_readback_incomplete",
                )
                return self.build_plan_receipt(plan)

            if node.status == NodeStatus.IN_FLIGHT:
                try:
                    raw_reconciliation = provider.reconcile_node(
                        target_object=node.target_object,
                        idempotency_key=node.idempotency_key,
                        correlation_key=node.correlation_key,
                    )
                    reconciled_id = _validate_reconciliation_receipt(
                        reconciliation=raw_reconciliation,
                        plan=plan,
                        node=node,
                    )
                except Exception:
                    node.status = NodeStatus.BLOCKED
                    node.error_code = "uncertain_submission_unresolved"
                    self.release_lease(
                        plan,
                        lease,
                        status=PlanStatus.BLOCKED,
                        error_code="uncertain_submission_unresolved",
                    )
                    return self.build_plan_receipt(plan)
                node.external_id = reconciled_id
                node.provider_action = "reconciled"
                node.status = NodeStatus.WRITE_SUCCEEDED
                node.error_code = ""

            if node.status == NodeStatus.PENDING:
                node.status = NodeStatus.IN_FLIGHT
                node.attempt_count += 1
                node.error_code = ""
                try:
                    resolved_payload = _resolve_node_payload(node, completed_ids)
                    write_receipt = provider.write_node(
                        target_object=node.target_object,
                        payload=resolved_payload,
                        idempotency_key=node.idempotency_key,
                        correlation_key=node.correlation_key,
                    )
                    if not isinstance(write_receipt, Mapping):
                        raise ExecutionError("provider write_node returned non-mapping receipt")
                    external_id = str(
                        write_receipt.get("external_id") or write_receipt.get("crm_id") or ""
                    ).strip()
                    if not external_id:
                        raise ExecutionError("provider write_node returned empty external_id")
                except Exception:
                    node.error_code = "uncertain_provider_write"
                    self.release_lease(
                        plan,
                        lease,
                        status=PlanStatus.PARTIAL_FAILURE,
                        error_code="uncertain_provider_write",
                    )
                    return self.build_plan_receipt(plan)
                node.external_id = external_id
                node.provider_action = str(write_receipt.get("action") or "upsert").strip()[:80]
                node.status = NodeStatus.WRITE_SUCCEEDED
                node.error_code = ""

            if node.status == NodeStatus.WRITE_SUCCEEDED:
                started = time.monotonic()
                try:
                    raw_readback = provider.readback_node(
                        target_object=node.target_object,
                        external_id=node.external_id,
                        fields=node.readback_fields,
                        correlation_key=node.correlation_key,
                    )
                    latency_ms = int((time.monotonic() - started) * 1000)
                    safe_receipt = self._verify_and_redact_readback(
                        raw_readback=raw_readback,
                        provider=provider,
                        plan=plan,
                        node=node,
                        latency_ms=latency_ms,
                    )
                except ReadbackOversizeError:
                    node.error_code = "response_oversize"
                    self.release_lease(
                        plan,
                        lease,
                        status=PlanStatus.PARTIAL_FAILURE,
                        error_code="response_oversize",
                    )
                    return self.build_plan_receipt(plan)
                except Exception:
                    node.error_code = "readback_failed"
                    self.release_lease(
                        plan,
                        lease,
                        status=PlanStatus.PARTIAL_FAILURE,
                        error_code="readback_failed",
                    )
                    return self.build_plan_receipt(plan)

                node.readback_receipt = safe_receipt
                node.status = NodeStatus.READBACK_SUCCEEDED
                node.error_code = ""
                completed_ids[node.node_key] = node.external_id

        all_complete = bool(plan.nodes) and all(
            node.status == NodeStatus.READBACK_SUCCEEDED for node in plan.nodes
        )
        final_status = PlanStatus.SUCCEEDED if all_complete else PlanStatus.PARTIAL_FAILURE
        final_error = "" if all_complete else "node_readback_incomplete"
        self.release_lease(plan, lease, status=final_status, error_code=final_error)
        return self.build_plan_receipt(plan)

    def build_plan_receipt(self, plan: EffectPlan) -> dict[str, Any]:
        """Build a zero-PII crm_effect_plan_receipt.v1 projection for callers and logs."""
        complete = bool(plan.nodes) and all(
            node.status == NodeStatus.READBACK_SUCCEEDED for node in plan.nodes
        )
        return {
            "schema": PLAN_RECEIPT_SCHEMA,
            "tenant_id": plan.tenant_id,
            "plan_id": plan.plan_id,
            "plan_hash": plan.plan_hash,
            "provider_key": plan.provider_key,
            "status": plan.status.value,
            "complete": complete,
            "fencing_token": plan.fencing_token,
            "graph": {
                "graph_id": plan.graph_id,
                "revision": plan.graph_revision,
                "content_hash": plan.graph_hash,
            },
            "nodes": [
                {
                    "node_key": node.node_key,
                    "ordinal": node.ordinal,
                    "kind": node.kind,
                    "target_object": node.target_object,
                    "status": node.status.value,
                    "readback_fields": list(node.readback_fields),
                    "attempt_count": node.attempt_count,
                    "error_code": node.error_code,
                    "readback_receipt": (
                        dict(node.readback_receipt) if node.readback_receipt else None
                    ),
                    "authorization_receipt": (
                        dict(node.authorization_receipt) if node.authorization_receipt else None
                    ),
                }
                for node in plan.nodes
            ],
            "error_code": plan.error_code,
            "authorization_receipt": (
                dict(plan.authorization_receipt) if plan.authorization_receipt else None
            ),
            "redacted": True,
        }

    def _authorize_checkpoint(
        self,
        *,
        plan: EffectPlan,
        reauthorization_port: CrmEffectReauthorizationPort,
        checkpoint: str,
        node: EffectPlanNode | None = None,
    ) -> dict[str, Any]:
        node_key = node.node_key if node is not None else ""
        node_status = node.status.value if node is not None else ""
        try:
            raw_receipt = reauthorization_port.authorize(
                tenant_id=plan.tenant_id,
                plan_id=plan.plan_id,
                expected_plan_hash=plan.plan_hash,
                checkpoint=checkpoint,
                node_key=node_key,
                node_status=node_status,
            )
            receipt = _validate_authorization_receipt(
                receipt=raw_receipt,
                plan=plan,
                checkpoint=checkpoint,
                node_key=node_key,
            )
        except Exception:
            receipt = make_reauthorization_receipt(
                tenant_id=plan.tenant_id,
                plan_id=plan.plan_id,
                plan_hash=plan.plan_hash,
                checkpoint=checkpoint,
                node_key=node_key,
                allowed=False,
                reason_code="reauthorization_receipt_invalid",
            )
        plan.authorization_receipt = receipt
        if node is not None:
            node.authorization_receipt = receipt
        return receipt

    def _verify_and_redact_readback(
        self,
        *,
        raw_readback: Any,
        provider: CrmEffectProviderPort,
        plan: EffectPlan,
        node: EffectPlanNode,
        latency_ms: int,
    ) -> dict[str, Any]:
        if not isinstance(raw_readback, Mapping):
            raise ReadbackVerificationError("provider readback_node must return a mapping")
        if not _provider_matches_plan(provider, plan):
            raise ReadbackVerificationError("provider tenant identity drifted during readback")
        if raw_readback.get("verified") is not True:
            raise ReadbackVerificationError("provider readback response was not verified")
        if (
            str(raw_readback.get("provider_key") or "").strip().lower() != plan.provider_key
            or str(raw_readback.get("tenant_id") or "").strip() != plan.tenant_id
            or str(raw_readback.get("target_object") or "").strip() != node.target_object
            or str(raw_readback.get("external_id") or "").strip() != node.external_id
            or str(raw_readback.get("correlation_key") or "").strip() != node.correlation_key
        ):
            raise ReadbackVerificationError("provider readback identity does not match write")

        raw_fields = raw_readback.get("fields")
        if not isinstance(raw_fields, Mapping):
            raise ReadbackVerificationError("provider readback must include a 'fields' mapping")
        raw_record_count = raw_readback.get("record_count", 1)
        status_class = str(raw_readback.get("provider_status_class") or "2xx")

        return build_safe_readback_receipt(
            pseudonym_key=self._pseudonym_key,
            tenant_id=plan.tenant_id,
            provider_key=plan.provider_key,
            target_object=node.target_object,
            external_id=node.external_id,
            requested_fields=node.readback_fields,
            observed_fields=raw_fields,
            latency_ms=latency_ms,
            provider_status_class=status_class,
            record_count=raw_record_count,
            max_bytes=self.readback_max_bytes,
        )


class BatchingCrmProviderAdapter:
    """Adapter bridging BatchingCRMClient and InMemoryCRMBackend to CrmEffectProviderPort."""

    def __init__(
        self,
        *,
        tenant_id: str,
        client: BatchingCRMClient,
        backend: InMemoryCRMBackend,
        cache: RequestScopedCache | None = None,
    ) -> None:
        self.tenant_id = require_non_empty_text(tenant_id, field="tenant_id")
        self.provider_key = client.provider
        self._client = client
        self._backend = backend
        self._cache = cache
        self.dropped_fields_by_node: dict[str, tuple[str, ...]] = {}

    def write_node(
        self,
        *,
        target_object: str,
        payload: Mapping[str, Any],
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]:
        _ = correlation_key
        result = self._client.write_record(
            object_type=target_object,
            fields=payload,
            idempotency_key=idempotency_key,
        )
        if result.dropped_fields:
            self.dropped_fields_by_node[target_object] = result.dropped_fields
        if not result.success or not result.record_id:
            raise ExecutionError(f"batch client write failed: {result.error}")
        return {
            "external_id": result.record_id,
            "action": "deduped" if result.suppressed_idempotent else "upsert",
            "dropped_fields": list(result.dropped_fields),
        }

    def readback_node(
        self,
        *,
        target_object: str,
        external_id: str,
        fields: Sequence[str],
        correlation_key: str,
    ) -> Mapping[str, Any]:
        rows = self._client.batch_read(
            object_type=target_object,
            ids=[external_id],
            fields=fields,
            cache=self._cache,
        )
        record = rows.get(external_id)
        if record is None:
            raise ReadbackVerificationError(f"record {external_id!r} not found during readback")
        projected = {field_name: record.get(field_name) for field_name in fields}
        return {
            "verified": True,
            "provider_key": self.provider_key,
            "tenant_id": self.tenant_id,
            "target_object": target_object,
            "external_id": external_id,
            "correlation_key": correlation_key,
            "record_count": 1,
            "provider_status_class": "2xx",
            "fields": projected,
        }

    def reconcile_node(
        self,
        *,
        target_object: str,
        idempotency_key: str,
        correlation_key: str,
    ) -> Mapping[str, Any]:
        found_id = self._backend.lookup_idempotency_id(target_object, idempotency_key)
        return {
            "schema": RECONCILIATION_RECEIPT_SCHEMA,
            "found": bool(found_id),
            "provider_key": self.provider_key,
            "tenant_id": self.tenant_id,
            "target_object": target_object,
            "external_id": found_id or "",
            "idempotency_key": idempotency_key,
            "correlation_key": correlation_key,
        }
