"""Behavioral tests for the crm-effect-dag CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from crm_effect_dag.cli import main


def _write_json(path: Path, payload: object) -> Path:
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_cli_validate_graph_succeeds_and_emits_topological_order(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    graph_file = _write_json(
        tmp_path / "graph.json",
        {
            "tenant_id": "org-cli",
            "provider_key": "salesforce",
            "nodes": [
                {
                    "node_key": "contact",
                    "target_object": "Contact",
                    "source_key": "contact",
                    "depends_on": ["account"],
                    "dependency_bindings": {"account_ref": "account"},
                    "fields": [
                        {
                            "source_field": "email",
                            "target_field": "Email",
                            "transform": "lowercase",
                        },
                        {"source_field": "account_ref", "target_field": "AccountId"},
                    ],
                    "readback_fields": ["Email", "AccountId"],
                },
                {
                    "node_key": "account",
                    "target_object": "Account",
                    "source_key": "account",
                    "fields": [
                        {"source_field": "name", "target_field": "Name", "transform": "trim"}
                    ],
                    "readback_fields": ["Name"],
                },
            ],
        },
    )
    code = main(["validate-graph", str(graph_file)])
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["valid"] is True
    assert payload["topological_order"] == ["account", "contact"]
    assert len(payload["content_hash"]) == 64


def test_cli_validate_graph_returns_exit_2_on_cycle(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    graph_file = _write_json(
        tmp_path / "cycle.json",
        {
            "tenant_id": "org-cli",
            "provider_key": "salesforce",
            "nodes": [
                {
                    "node_key": "a",
                    "target_object": "Account",
                    "source_key": "a",
                    "depends_on": ["b"],
                    "fields": [{"source_field": "name", "target_field": "Name"}],
                    "readback_fields": ["Name"],
                },
                {
                    "node_key": "b",
                    "target_object": "Contact",
                    "source_key": "b",
                    "depends_on": ["a"],
                    "fields": [{"source_field": "email", "target_field": "Email"}],
                    "readback_fields": ["Email"],
                },
            ],
        },
    )
    code = main(["validate-graph", str(graph_file)])
    assert code == 2
    assert "cycle" in capsys.readouterr().err.lower()


def test_cli_compile_plan_emits_redacted_plan_without_pii(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    graph_file = _write_json(
        tmp_path / "graph.json",
        {
            "tenant_id": "org-cli",
            "provider_key": "salesforce",
            "nodes": [
                {
                    "node_key": "account",
                    "target_object": "Account",
                    "source_key": "account",
                    "fields": [
                        {"source_field": "name", "target_field": "Name", "required": True},
                    ],
                    "readback_fields": ["Name"],
                }
            ],
        },
    )
    sources_file = _write_json(
        tmp_path / "sources.json",
        {"account": {"name": "Secret Client Name"}},
    )
    code = main(
        [
            "compile-plan",
            "--graph",
            str(graph_file),
            "--sources",
            str(sources_file),
            "--idempotency-key",
            "cli-plan-1",
        ]
    )
    assert code == 0
    stdout = capsys.readouterr().out
    assert "Secret Client Name" not in stdout
    payload = json.loads(stdout)
    assert payload["redacted"] is True
    assert len(payload["plan_hash"]) == 64


def test_cli_demo_json_and_text_modes_succeed(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["demo", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["topological_order"] == ["account", "contact", "task"]
    assert data["drifted_approval_blocked"] is True
    assert data["complete"] is True
    assert data["pii_leaked_in_receipt"] == []

    assert main(["demo"]) == 0
    text = capsys.readouterr().out
    assert "account -> contact -> task" in text
    assert "Raw PII tokens in receipt: 0" in text
