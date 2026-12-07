"""Offline end-to-end demo for crm-effect-dag.

Compiles a 3-node Account -> Contact -> Task DAG, proves drifted approval fails closed,
binds approval to plan_hash, executes under a renewable lease against an offline mock CRM
missing a custom column (auto-filtered via describe()), and verifies zero raw PII lands in
the readback receipts.
"""

from __future__ import annotations

import json

from crm_effect_dag.cli import run_demo_scenario


def main() -> int:
    result = run_demo_scenario()

    print("== Step 1: Compile Account -> Contact -> Task mapping DAG ==")
    print(f"   topological_order = {result['topological_order']}")
    print(f"   graph_hash        = {result['graph_hash'][:16]}...")
    print(f"   plan_hash         = {result['plan_hash'][:16]}...")

    print("\n== Step 2: Hash-bound approval gate ==")
    print(
        f"   BLOCKED drifted approval -> {result['drifted_approval_blocked']} "
        f"({result['drifted_approval_error']})"
    )
    print(f"   APPROVED exact plan_hash -> approval_hash={result['approval_hash'][:16]}...")

    print("\n== Step 3: Execute under renewable lease with schema-tolerant batching ==")
    print(f"   auto_stripped_unknown_fields = {result['dropped_unknown_fields']}")
    print(
        f"   plan_status                  = {result['plan_status']} "
        f"(complete={result['complete']})"
    )
    counters_json = json.dumps(result["client_counters"], sort_keys=True)
    print(f"   client_counters              = {counters_json}")

    print("\n== Step 4: Verify zero-PII keyed-pseudonymous readback receipts ==")
    for node in result["receipt"]["nodes"]:
        rb = node["readback_receipt"]
        print(
            f"   node={node['node_key']:<7} object={node['target_object']:<7} "
            f"status={node['status']} object_ref={rb['object_ref'][:16]}... "
            f"fields={rb['field_count']} schema={rb['schema_version']}"
        )
    print(f"   raw_pii_leaked = {result['pii_leaked_in_receipt']}")
    print(f"   receipt_bytes  = {result['receipt_bytes']}")

    assert result["topological_order"] == ["account", "contact", "task"]
    assert result["drifted_approval_blocked"] is True
    assert result["dropped_unknown_fields"] == {"Account": ("Legacy_Custom_Score__c",)}
    assert result["complete"] is True
    assert result["pii_leaked_in_receipt"] == []

    print("\nALL DEMO CHECKS PASSED (synthetic offline records only).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
