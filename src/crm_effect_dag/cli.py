"""Command-line interface for crm-effect-dag."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from crm_effect_dag.batch_client import BatchingCRMClient, InMemoryCRMBackend, RequestScopedCache
from crm_effect_dag.executor import (
    AllowAllReauthorizationPort,
    BatchingCrmProviderAdapter,
    EffectPlanExecutor,
)
from crm_effect_dag.graph import (
    FieldMapping,
    MappingBinding,
    MappingGraphError,
    MappingNode,
    ValueMapRule,
    compile_mapping_graph,
    graph_from_dict,
)
from crm_effect_dag.planner import (
    ApprovalDriftError,
    EffectPlanError,
    approve_effect_plan,
    compile_effect_plan,
)


def _read_json_file(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"failed to load JSON file {path}: {exc}") from exc


def run_demo_scenario() -> dict[str, Any]:
    """Run the offline 3-node Account -> Contact -> Task demo scenario."""
    graph = compile_mapping_graph(
        tenant_id="org-acme-01",
        provider_key="salesforce",
        nodes=(
            MappingNode(
                node_key="task",
                kind="related",
                target_object="Task",
                source_key="task",
                depends_on=("account", "contact"),
                dependency_bindings=(
                    MappingBinding(source_field="account_ref", parent_node_key="account"),
                    MappingBinding(source_field="contact_ref", parent_node_key="contact"),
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
            MappingNode(
                node_key="contact",
                kind="person",
                target_object="Contact",
                source_key="contact",
                depends_on=("account",),
                dependency_bindings=(
                    MappingBinding(source_field="account_ref", parent_node_key="account"),
                ),
                fields=(
                    FieldMapping("first_name", "FirstName", transform="trim", required=True),
                    FieldMapping("last_name", "LastName", transform="trim", required=True),
                    FieldMapping("email", "Email", transform="lowercase", required=True),
                    FieldMapping("account_ref", "AccountId", required=True),
                ),
                readback_fields=("FirstName", "LastName", "Email", "AccountId"),
            ),
            MappingNode(
                node_key="account",
                kind="company",
                target_object="Account",
                source_key="account",
                fields=(
                    FieldMapping("name", "Name", transform="trim", required=True),
                    FieldMapping("website", "Website", transform="lowercase", required=True),
                    FieldMapping("industry", "Industry", transform="trim", required=False),
                    FieldMapping("legacy_score", "Legacy_Custom_Score__c", required=False),
                ),
                readback_fields=("Name", "Website", "Industry"),
            ),
        ),
    )

    sources: dict[str, dict[str, Any]] = {
        "account": {
            "name": "  Northwind Logistics  ",
            "website": "HTTPS://NORTHWIND.EXAMPLE",
            "industry": "Logistics",
            "legacy_score": 92,
        },
        "contact": {
            "first_name": "Ada",
            "last_name": "Lovelace",
            "email": "ADA.LOVELACE@NORTHWIND.EXAMPLE",
        },
        "task": {
            "subject": "Follow up on onboarding checklist",
            "priority": "p1",
        },
    }

    plan = compile_effect_plan(
        graph=graph,
        sources=sources,
        idempotency_key="demo-run-001",
    )

    drifted_blocked = False
    drifted_error = ""
    try:
        approve_effect_plan(
            plan,
            expected_plan_hash="0" * 64,
            approval_reference="review-stale-001",
        )
    except ApprovalDriftError as exc:
        drifted_blocked = True
        drifted_error = str(exc)

    approval = approve_effect_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        approval_reference="review-approved-001",
    )

    backend = InMemoryCRMBackend(
        schemas={
            "Account": ("Id", "Name", "Website", "Industry"),
            "Contact": ("Id", "FirstName", "LastName", "Email", "AccountId"),
            "Task": ("Id", "Subject", "Priority", "Status", "WhatId", "WhoId"),
        },
        id_field="Id",
    )
    batch_client = BatchingCRMClient(provider="salesforce", backend=backend)
    cache = RequestScopedCache()
    provider = BatchingCrmProviderAdapter(
        tenant_id="org-acme-01",
        client=batch_client,
        backend=backend,
        cache=cache,
    )
    executor = EffectPlanExecutor(
        pseudonym_key=b"demo-tenant-hmac-key-0123456789abcdef",
        lease_seconds=300,
    )
    receipt = executor.execute_plan(
        plan,
        expected_plan_hash=plan.plan_hash,
        provider=provider,
        reauthorization_port=AllowAllReauthorizationPort(),
        worker_id="demo-worker-1",
        graph_authority=graph,
    )

    receipt_json = json.dumps(receipt, sort_keys=True)
    raw_pii_tokens = [
        "ada.lovelace@northwind.example",
        "Northwind Logistics",
        "Lovelace",
        "acc-0001",
        "con-0002",
        "tas-0003",
    ]
    pii_found = [token for token in raw_pii_tokens if token.lower() in receipt_json.lower()]

    return {
        "topological_order": [node.node_key for node in graph.nodes],
        "graph_hash": graph.content_hash,
        "plan_hash": plan.plan_hash,
        "approval_hash": approval.approval_hash,
        "drifted_approval_blocked": drifted_blocked,
        "drifted_approval_error": drifted_error,
        "dropped_unknown_fields": dict(provider.dropped_fields_by_node),
        "plan_status": receipt["status"],
        "complete": receipt["complete"],
        "pii_leaked_in_receipt": pii_found,
        "receipt_bytes": len(receipt_json.encode("utf-8")),
        "client_counters": batch_client.call_counters(),
        "receipt": receipt,
    }


def _cmd_validate_graph(args: argparse.Namespace) -> int:
    raw = _read_json_file(Path(args.graph_file))
    graph = graph_from_dict(raw)
    output = {
        "valid": True,
        "graph_id": graph.graph_id,
        "revision": graph.revision,
        "tenant_id": graph.tenant_id,
        "provider_key": graph.provider_key,
        "content_hash": graph.content_hash,
        "topological_order": [node.node_key for node in graph.nodes],
        "nodes": [
            {
                "ordinal": node.ordinal,
                "node_key": node.node_key,
                "target_object": node.target_object,
                "depends_on": list(node.depends_on),
                "node_hash": node.node_hash,
            }
            for node in graph.nodes
        ],
    }
    print(json.dumps(output, indent=2))
    return 0


def _cmd_compile_plan(args: argparse.Namespace) -> int:
    raw_graph = _read_json_file(Path(args.graph))
    raw_sources = _read_json_file(Path(args.sources))
    graph = graph_from_dict(raw_graph)
    plan = compile_effect_plan(
        graph=graph,
        sources=raw_sources,
        idempotency_key=args.idempotency_key,
    )
    print(json.dumps(plan.to_redacted_dict(), indent=2))
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    result = run_demo_scenario()
    if args.json:
        print(json.dumps(result, indent=2))
        return 0
    print(f"Topological order: {' -> '.join(result['topological_order'])}")
    print(f"Graph SHA-256: {result['graph_hash'][:16]}...")
    print(f"Plan SHA-256: {result['plan_hash'][:16]}...")
    print(
        f"Drifted approval blocked: {result['drifted_approval_blocked']} "
        f"({result['drifted_approval_error']})"
    )
    print(f"Approval SHA-256: {result['approval_hash'][:16]}...")
    print(f"Auto-stripped unknown fields: {result['dropped_unknown_fields']}")
    print(f"Execution status: {result['plan_status']} (complete={result['complete']})")
    print(f"Raw PII tokens in receipt: {len(result['pii_leaked_in_receipt'])}")
    print(f"Receipt size: {result['receipt_bytes']} bytes")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crm-effect-dag",
        description=(
            "Compile-approve-execute DAG planner for multi-object CRM mutations "
            "with execution leases, schema-tolerant batching, and zero-PII readback proofs."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    validate_p = sub.add_parser("validate-graph", help="Validate and compile a mapping graph JSON.")
    validate_p.add_argument("graph_file", help="Path to mapping graph JSON file.")
    validate_p.set_defaults(handler=_cmd_validate_graph)

    compile_p = sub.add_parser("compile-plan", help="Compile a hash-pinned effect plan from JSON.")
    compile_p.add_argument("--graph", required=True, help="Path to mapping graph JSON file.")
    compile_p.add_argument("--sources", required=True, help="Path to source records JSON file.")
    compile_p.add_argument(
        "--idempotency-key",
        required=True,
        help="Unique caller idempotency key for the effect plan.",
    )
    compile_p.set_defaults(handler=_cmd_compile_plan)

    demo_p = sub.add_parser("demo", help="Run the offline Account -> Contact -> Task demo.")
    demo_p.add_argument("--json", action="store_true", help="Emit structured JSON output.")
    demo_p.set_defaults(handler=_cmd_demo)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.handler(args))
    except (MappingGraphError, EffectPlanError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
