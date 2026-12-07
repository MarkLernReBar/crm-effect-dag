# crm-effect-dag

**Stop shipping unverified multi-object CRM mutations that duplicate records on timeout, drift after review, crash batches on missing org custom columns, or leak customer PII into audit logs.**
`crm-effect-dag` is a Python 3.11+ standard-library package that compiles SHA-256 revisioned CRM mapping DAGs, binds approvals to canonical plan hashes, executes nodes under fenced renewable leases with per-checkpoint reauthorization and schema-tolerant batching, and emits keyed-pseudonymous readback receipts capped at 8,192 bytes.

[![CI](https://github.com/MarkLernReBar/crm-effect-dag/actions/workflows/ci.yml/badge.svg)](https://github.com/MarkLernReBar/crm-effect-dag/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
![Tests: 60 passed](https://img.shields.io/badge/tests-60%20passed-brightgreen)
![Deps: stdlib only](https://img.shields.io/badge/deps-stdlib%20only-brightgreen)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

![crm-effect-dag terminal walkthrough](assets/demo.gif)

## Why standard approaches break

Multi-object CRM workflows write parent and child records across separate API calls where retries, schema differences, and concurrent workers silently corrupt customer data.

| Failure mode | What naive setups do | What crm-effect-dag guarantees mechanically |
| --- | --- | --- |
| Plan drift between review and execution | Approve a human summary, then mutate payloads or change mapping rules before workers run. | `compile_effect_plan` pins every node payload and graph revision into a canonical SHA-256 `plan_hash`, and `approve_effect_plan` fails closed with `ApprovalDriftError` if one byte changes. |
| Duplicate writes after worker contention or timeouts | Retry timed-out POST calls blindly or let two workers run the same plan concurrently. | `EffectPlanExecutor` enforces thread-safe renewable leases with monotonic `fencing_token` checks (`LeaseContentionError`), deterministic per-node idempotency keys, and `reconcile_node` recovery on `IN_FLIGHT` nodes instead of double-writing. |
| Broken parent-child foreign keys and cycles | Hardcode write order in scripts and pass unvalidated parent references across Account, Contact, and Task payloads. | `compile_mapping_graph` runs Kahn topological sort, rejects cycles with `GraphCycleError`, validates `$crm_effect_dependency` identity bindings at compile time, and resolves parent IDs only after verified parent readback. |
| Batch crashes on missing org fields and quota exhaustion | Send static custom fields across tenants until `INVALID_FIELD` aborts the batch, and keep writing until daily API quota hits zero. | `BatchingCRMClient` chunks reads by provider limit (200 IDs for Salesforce, 100 IDs for HubSpot), memoizes `describe()` to strip unknown org fields cleanly, deduplicates writes across a 300-second window, and trips `QuotaNearExhaustedError` below 5% remaining daily quota. |
| Customer PII leaking into audit receipts | Log raw CRM responses containing names, email addresses, and provider record IDs into observability stores. | `build_safe_readback_receipt` emits closed `integration_readback_result.v1` receipts using HMAC-SHA256 pseudonymized `object_ref` and `value_digest` entries with zero raw values and a strict 8,192-byte fail-closed cap (`ReadbackOversizeError`). |

## Verify in 30 seconds

Install the package, run all 60 offline tests, and run the end-to-end Account, Contact, and Task demo with zero API keys and zero network calls:

```bash
pip install -e ".[dev]"
pytest -q
PYTHONPATH=src python3 examples/demo.py
```

Captured output from running `PYTHONPATH=src python3 examples/demo.py`:

```text
== Step 1: Compile Account -> Contact -> Task mapping DAG ==
   topological_order = ['account', 'contact', 'task']
   graph_hash        = eacf42e4f9049c1e...
   plan_hash         = b2585eed59ec8dd6...

== Step 2: Hash-bound approval gate ==
   BLOCKED drifted approval -> True (plan hash drifted since review; recompile and re-approve)
   APPROVED exact plan_hash -> approval_hash=55928269f0fb4e46...

== Step 3: Execute under renewable lease with schema-tolerant batching ==
   auto_stripped_unknown_fields = {'Account': ('Legacy_Custom_Score__c',)}
   plan_status                  = succeeded (complete=True)
   client_counters              = {"batches": 3, "cache_hits": 0, "cache_misses": 3, "deduped_writes": 0, "describes": 3, "reads": 3, "stripped_fields": 1, "writes": 3}

== Step 4: Verify zero-PII keyed-pseudonymous readback receipts ==
   node=account object=Account status=readback_succeeded object_ref=8f3c18cd9cedf4e5... fields=3 schema=integration_readback_result.v1
   node=contact object=Contact status=readback_succeeded object_ref=2c14f2b189db52fc... fields=4 schema=integration_readback_result.v1
   node=task    object=Task    status=readback_succeeded object_ref=b62bed691f3cf1cb... fields=5 schema=integration_readback_result.v1
   raw_pii_leaked = []
   receipt_bytes  = 5864

ALL DEMO CHECKS PASSED (synthetic offline records only).
```

## Architecture and core mechanics

Each stage returns an immutable hash-pinned artifact or fails closed before the next external mutation executes.

```mermaid
flowchart LR
  G["MappingNode specs"] -->|compile_mapping_graph| CG["CompiledMappingGraph<br/>Kahn order + SHA-256"]
  CG -->|compile_effect_plan| P["EffectPlan<br/>plan_hash + $crm_effect_dependency"]
  P -->|approve_effect_plan| A["ApprovalReceipt<br/>hash-bound approval"]
  A -->|EffectPlanExecutor| L["Fenced Lease +<br/>Checkpoint Reauthorization"]
  L -->|BatchingCRMClient| W["Schema-Filtered Write +<br/>Reconcile on IN_FLIGHT"]
  W -->|readback_node| R["integration_readback_result.v1<br/>HMAC pseudonyms <= 8192 bytes"]
```

### 1. Immutable mapping graph compiler (`graph.py`)

`compile_mapping_graph` accepts `MappingNode`, `FieldMapping`, `MappingBinding`, and `ValueMapRule` definitions, runs Kahn topological sort with stable tie-breaking, and computes a deterministic SHA-256 `content_hash`. Cycles and self-dependencies raise `GraphCycleError`. Dependency bindings that reference an undeclared parent, an unmapped source field, or a non-identity transform raise `DependencyBindingError`. `MappingGraphRegistry` tracks monotonic revisions and requires an expected active hash on every activation.

```python
from crm_effect_dag import (
	FieldMapping,
	MappingBinding,
	MappingNode,
	compile_mapping_graph,
)

graph = compile_mapping_graph(
	tenant_id="org-acme-01",
	provider_key="salesforce",
	nodes=(
		MappingNode(
			node_key="contact",
			target_object="Contact",
			source_key="contact",
			depends_on=("account",),
			dependency_bindings=(MappingBinding("account_ref", "account"),),
			fields=(
				FieldMapping("email", "Email", transform="lowercase", required=True),
				FieldMapping("account_ref", "AccountId", required=True),
			),
			readback_fields=("Email", "AccountId"),
		),
		MappingNode(
			node_key="account",
			target_object="Account",
			source_key="account",
			fields=(FieldMapping("name", "Name", transform="trim", required=True),),
			readback_fields=("Name",),
		),
	),
)
assert [node.node_key for node in graph.nodes] == ["account", "contact"]
```

### 2. Canonical effect planner and hash-bound approval (`planner.py`)

`compile_effect_plan` evaluates every field transform (`identity`, `trim`, `lowercase`, `uppercase`, `constant`, `value_map`), inserts `{"$crm_effect_dependency": "<parent>"}` for bound foreign keys, derives deterministic per-node write and correlation keys, and computes canonical `plan_hash` over sorted JSON. Reusing an `idempotency_key` with different source inputs raises `IdempotencyConflictError`. `approve_effect_plan` recomputes node payload hashes before binding an `ApprovalReceipt` and raises `ApprovalDriftError` if the plan or active mapping graph drifted since review.

### 3. Lease-fenced executor and zero-PII readback proofs (`executor.py`)

`EffectPlanExecutor` runs approved plans against any object implementing `CrmEffectProviderPort` and `CrmEffectReauthorizationPort`:

1. Acquires a renewable lease with a monotonic `fencing_token` and rejects overlapping workers with `LeaseContentionError`.
2. Evaluates `reauthorization_port.authorize` at `checkpoint="execution"` and before every node at `checkpoint="node"`, failing closed on denial or malformed receipts.
3. Reconciles any `IN_FLIGHT` node through `reconcile_node` instead of repeating `write_node`, and blocks unresolved uncertainty as `uncertain_submission_unresolved`.
4. Resolves `$crm_effect_dependency` placeholders from parents that completed `READBACK_SUCCEEDED` without mutating stored compiled payloads.
5. Calls `readback_node` after every write and converts the response via `build_safe_readback_receipt` into `integration_readback_result.v1`, using keyed HMAC-SHA256 digests (`object_ref` and per-field `value_digest`) and failing closed with `ReadbackOversizeError` if the serialized receipt exceeds 8,192 bytes, 20 fields, or 10 records.

### 4. Schema-tolerant batching client (`batch_client.py`)

`BatchingCRMClient` wraps any `BatchCRMBackend` transport with five mechanical protections:

- Provider chunk sizing defaults to 200 IDs per batch for Salesforce and 100 IDs per batch for HubSpot.
- Memoized `describe(object_type)` intersects requested read fields and write payloads against live org columns, stripping unknown custom fields before transport while keeping the record ID column in every read.
- `RequestScopedCache` deduplicates reads by `(provider, object_type, record_id, field_set_hash)` within one orchestration unit.
- `write_record` suppresses repeated `(object_type, record_id, idempotency_key)` calls across a 300-second window.
- `update_rate_limit` enforces a 5% daily API quota floor that trips `QuotaNearExhaustedError` on writes and uncached reads while allowing pure cache hits.

## CLI reference

The `crm-effect-dag` entry point exposes three subcommands:

```bash
crm-effect-dag validate-graph path/to/graph.json
crm-effect-dag compile-plan --graph path/to/graph.json --sources path/to/sources.json --idempotency-key run-001
crm-effect-dag demo
crm-effect-dag demo --json
```

`validate-graph` prints topological node order and SHA-256 hashes, exiting with status `2` on cycles or invalid bindings. `compile-plan` prints a redacted plan JSON containing `plan_hash` and per-node idempotency keys with zero raw source values.

<!-- PORTFOLIO_STACK_START -->
## Part of the Proof-Carrying Agents stack

This repository belongs to **Layer 2. Zero-secret security, streams, and verified actions** in Mark Lerner's open-source [Proof-Carrying Agents portfolio](https://github.com/MarkLernReBar). Every repository replaces prompt guesswork with a mechanical check you can verify offline.

| Repository | Mechanical guarantee |
| --- | --- |
| [outbound-claim-guard](https://github.com/MarkLernReBar/outbound-claim-guard) | Zero-LLM fail-closed prompt-leak and span-based numeric claim-grounding firewall for AI outbound copy |
| **crm-effect-dag** (this repo) | Compile-approve-execute DAG planner for multi-object CRM mutations with leases, schema-tolerant batching, and zero-PII readbacks |
| [agent-mandate-gateway](https://github.com/MarkLernReBar/agent-mandate-gateway) | Bounded autonomous-agent pilot mandates, unforgeable capability gateway, cursor-pinned discovery, and two-phase usage accounting |
| [webhook-floor-auth](https://github.com/MarkLernReBar/webhook-floor-auth) | Zero-dependency downgrade-proof multi-scheme webhook signature verifier with monotonic security floors |
| [federated-tenant-auth-edge](https://github.com/MarkLernReBar/federated-tenant-auth-edge) | Unicode-proven federated SSO domain admission, host-tenant anti-loop pinning, and pure custom-auth MFA state machine |
| [mcp-grant-proxy](https://github.com/MarkLernReBar/mcp-grant-proxy) | Zero-secret multi-tenant stdio MCP proxy with single-use HMAC grants and 3D pre-flight cost reservation |
| [tool-refusal-boundary](https://github.com/MarkLernReBar/tool-refusal-boundary) | Zero-echo structural tool validation refusals and Unicode 15.1 secret admission |
| [agui-replay-ledger](https://github.com/MarkLernReBar/agui-replay-ledger) | HMAC-signed resume cursors and hash-chained SQLite AG-UI stream ledger |
| [django-tenant-outbox](https://github.com/MarkLernReBar/django-tenant-outbox) | Multi-tenant Django outbox with pre-effect authority, two-phase idempotency, DLQ reconciliation, cadence algebra, and RLS reaping |
| [verified-agent-actions](https://github.com/MarkLernReBar/verified-agent-actions) | SHA-256 pinned approved copy and closed-loop destination readback verification |
| [slack-agent-surface](https://github.com/MarkLernReBar/slack-agent-surface) | Zero-dep TypeScript Slack Block Kit validator, double-tap firewall, and session streaming |
| [scene-cue-video](https://github.com/MarkLernReBar/scene-cue-video) | Contract-bound narrated video scene prop resolver, TTS cue alignment, and TypeScript offscreen measurement runtime |

Explore all 6 layers and the complete 50-repository architecture map on the [MarkLernReBar profile](https://github.com/MarkLernReBar).
<!-- PORTFOLIO_STACK_END -->

## License

MIT. See [LICENSE](LICENSE).
