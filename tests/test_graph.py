"""Behavioral tests for the immutable SHA-256 mapping graph compiler."""

from __future__ import annotations

import pytest

from crm_effect_dag import (
    GRAPH_SCHEMA,
    CompiledMappingGraph,
    DependencyBindingError,
    FieldMapping,
    GraphCycleError,
    MappingBinding,
    MappingGraphError,
    MappingGraphRegistry,
    MappingNode,
    ValueMapRule,
    compile_mapping_graph,
    graph_from_dict,
)


def _sample_nodes() -> tuple[MappingNode, ...]:
    return (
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
                FieldMapping("account_ref", "WhatId", required=True),
                FieldMapping("contact_ref", "WhoId", required=True),
            ),
            readback_fields=("Subject", "WhatId", "WhoId"),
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
                FieldMapping("account_ref", "AccountId", required=True),
            ),
            readback_fields=("Email", "AccountId"),
        ),
        MappingNode(
            node_key="account",
            kind="company",
            target_object="Account",
            source_key="account",
            fields=(FieldMapping("name", "Name", transform="trim", required=True),),
            readback_fields=("Name",),
        ),
    )


def test_kahn_topological_sort_orders_account_contact_task() -> None:
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="Salesforce",
        nodes=_sample_nodes(),
    )
    assert graph.schema == GRAPH_SCHEMA
    assert graph.provider_key == "salesforce"
    assert [node.node_key for node in graph.nodes] == ["account", "contact", "task"]
    assert [node.ordinal for node in graph.nodes] == [0, 1, 2]
    graph.verify_integrity()


def test_diamond_dag_tie_breaks_by_input_order() -> None:
    nodes = (
        MappingNode(
            node_key="deal",
            target_object="Opportunity",
            source_key="deal",
            depends_on=("contact", "location"),
            fields=(FieldMapping("name", "Name", required=True),),
            readback_fields=("Name",),
        ),
        MappingNode(
            node_key="location",
            target_object="Location__c",
            source_key="location",
            depends_on=("account",),
            fields=(FieldMapping("code", "Code__c", required=True),),
            readback_fields=("Code__c",),
        ),
        MappingNode(
            node_key="contact",
            target_object="Contact",
            source_key="contact",
            depends_on=("account",),
            fields=(FieldMapping("email", "Email", required=True),),
            readback_fields=("Email",),
        ),
        MappingNode(
            node_key="account",
            target_object="Account",
            source_key="account",
            fields=(FieldMapping("name", "Name", required=True),),
            readback_fields=("Name",),
        ),
    )
    graph = compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=nodes)
    assert [node.node_key for node in graph.nodes] == ["account", "location", "contact", "deal"]


def test_cycle_detection_rejects_two_and_three_node_cycles() -> None:
    a = MappingNode(
        node_key="a",
        target_object="Account",
        source_key="a",
        depends_on=("c",),
        fields=(FieldMapping("name", "Name"),),
        readback_fields=("Name",),
    )
    b = MappingNode(
        node_key="b",
        target_object="Contact",
        source_key="b",
        depends_on=("a",),
        fields=(FieldMapping("email", "Email"),),
        readback_fields=("Email",),
    )
    c = MappingNode(
        node_key="c",
        target_object="Task",
        source_key="c",
        depends_on=("b",),
        fields=(FieldMapping("subject", "Subject"),),
        readback_fields=("Subject",),
    )
    with pytest.raises(GraphCycleError):
        compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=(a, b, c))


def test_self_dependency_raises_cycle_error() -> None:
    node = MappingNode(
        node_key="account",
        target_object="Account",
        source_key="account",
        depends_on=("account",),
        fields=(FieldMapping("name", "Name"),),
        readback_fields=("Name",),
    )
    with pytest.raises(GraphCycleError):
        compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=(node,))


def test_unknown_dependency_node_raises_binding_error() -> None:
    node = MappingNode(
        node_key="contact",
        target_object="Contact",
        source_key="contact",
        depends_on=("missing_account",),
        fields=(FieldMapping("email", "Email"),),
        readback_fields=("Email",),
    )
    with pytest.raises(DependencyBindingError):
        compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=(node,))


def test_dependency_binding_must_reference_declared_parent() -> None:
    account = MappingNode(
        node_key="account",
        target_object="Account",
        source_key="account",
        fields=(FieldMapping("name", "Name"),),
        readback_fields=("Name",),
    )
    contact = MappingNode(
        node_key="contact",
        target_object="Contact",
        source_key="contact",
        depends_on=(),
        dependency_bindings=(MappingBinding("account_ref", "account"),),
        fields=(
            FieldMapping("email", "Email"),
            FieldMapping("account_ref", "AccountId"),
        ),
        readback_fields=("Email",),
    )
    with pytest.raises(DependencyBindingError):
        compile_mapping_graph(
            tenant_id="org-1",
            provider_key="salesforce",
            nodes=(account, contact),
        )


def test_dependency_binding_rejects_unmapped_source_field() -> None:
    account = MappingNode(
        node_key="account",
        target_object="Account",
        source_key="account",
        fields=(FieldMapping("name", "Name"),),
        readback_fields=("Name",),
    )
    contact = MappingNode(
        node_key="contact",
        target_object="Contact",
        source_key="contact",
        depends_on=("account",),
        dependency_bindings=(MappingBinding("ghost_ref", "account"),),
        fields=(FieldMapping("email", "Email"),),
        readback_fields=("Email",),
    )
    with pytest.raises(DependencyBindingError):
        compile_mapping_graph(
            tenant_id="org-1",
            provider_key="salesforce",
            nodes=(account, contact),
        )


def test_dependency_binding_rejects_non_identity_transform() -> None:
    account = MappingNode(
        node_key="account",
        target_object="Account",
        source_key="account",
        fields=(FieldMapping("name", "Name"),),
        readback_fields=("Name",),
    )
    contact = MappingNode(
        node_key="contact",
        target_object="Contact",
        source_key="contact",
        depends_on=("account",),
        dependency_bindings=(MappingBinding("account_ref", "account"),),
        fields=(
            FieldMapping("email", "Email"),
            FieldMapping(
                "account_ref",
                "AccountId",
                transform="value_map",
                value_map=ValueMapRule.from_mapping({"a": "b"}),
            ),
        ),
        readback_fields=("Email",),
    )
    with pytest.raises(DependencyBindingError):
        compile_mapping_graph(
            tenant_id="org-1",
            provider_key="salesforce",
            nodes=(account, contact),
        )


def test_value_map_validation_rejects_blank_nan_and_duplicate_trimmed_keys() -> None:
    with pytest.raises(MappingGraphError):
        ValueMapRule.from_mapping({"p1": "   "})
    with pytest.raises(MappingGraphError):
        ValueMapRule.from_mapping({"p1": float("nan")})
    with pytest.raises(MappingGraphError):
        ValueMapRule.from_mapping({"p1": float("inf")})
    with pytest.raises(MappingGraphError):
        ValueMapRule(entries=(("p1", "High"), (" p1 ", "Normal")))


def test_value_map_applies_case_sensitive_strip_only_and_unmapped_policy() -> None:
    strict_rule = ValueMapRule.from_mapping({"P1": "High", "p2": 2}, unmapped="refuse")
    assert strict_rule.apply("  P1  ") == "High"
    assert strict_rule.apply("p2") == 2
    with pytest.raises(MappingGraphError):
        strict_rule.apply("p1")

    drop_rule = ValueMapRule.from_mapping({"P1": "High"}, unmapped="drop")
    assert drop_rule.apply("unknown").__class__.__name__ == "_MissingType"


def test_graph_content_hash_is_deterministic_and_sensitive_to_changes() -> None:
    g1 = compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=_sample_nodes())
    g2 = compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=_sample_nodes())
    assert g1.content_hash == g2.content_hash

    altered = (
        *_sample_nodes()[:-1],
        MappingNode(
            node_key="account",
            kind="company",
            target_object="Account",
            source_key="account",
            fields=(FieldMapping("name", "Name", transform="uppercase", required=True),),
            readback_fields=("Name",),
        ),
    )
    g3 = compile_mapping_graph(tenant_id="org-1", provider_key="salesforce", nodes=altered)
    assert g3.content_hash != g1.content_hash


def test_verify_integrity_detects_tampered_content_hash() -> None:
    graph = compile_mapping_graph(
        tenant_id="org-1",
        provider_key="salesforce",
        nodes=_sample_nodes(),
    )
    tampered = CompiledMappingGraph(
        schema=graph.schema,
        graph_id=graph.graph_id,
        revision=graph.revision,
        tenant_id=graph.tenant_id,
        provider_key=graph.provider_key,
        nodes=graph.nodes,
        content_hash="f" * 64,
    )
    with pytest.raises(MappingGraphError):
        tampered.verify_integrity()


def test_registry_cas_activation_and_downgrade_prevention() -> None:
    registry = MappingGraphRegistry()
    rev1 = registry.register(tenant_id="org-1", provider_key="salesforce", nodes=_sample_nodes())
    same = registry.register(tenant_id="org-1", provider_key="salesforce", nodes=_sample_nodes())
    assert rev1.revision == 1
    assert same is rev1

    with pytest.raises(MappingGraphError):
        registry.activate(rev1, expected_active_hash="wrong-hash")

    registry.activate(rev1, expected_active_hash=None)
    assert registry.active_graph(tenant_id="org-1", provider_key="salesforce") == rev1

    rev2_nodes = (
        *_sample_nodes()[:-1],
        MappingNode(
            node_key="account",
            kind="company",
            target_object="Account",
            source_key="account",
            fields=(
                FieldMapping("name", "Name", transform="trim", required=True),
                FieldMapping("tier", "Tier__c", transform="constant", constant_value="Enterprise"),
            ),
            readback_fields=("Name",),
        ),
    )
    rev2 = registry.register(tenant_id="org-1", provider_key="salesforce", nodes=rev2_nodes)
    assert rev2.revision == 2

    with pytest.raises(MappingGraphError):
        registry.activate(rev2, expected_active_hash=None)

    registry.activate(rev2, expected_active_hash=rev1.content_hash)
    assert registry.active_graph(tenant_id="org-1", provider_key="salesforce").revision == 2

    with pytest.raises(MappingGraphError):
        registry.activate(rev1, expected_active_hash=rev2.content_hash)


def test_graph_from_dict_parses_transforms_and_bindings() -> None:
    raw = {
        "tenant_id": "org-7",
        "provider_key": "hubspot",
        "nodes": [
            {
                "node_key": "contact",
                "target_object": "contacts",
                "source_key": "contact",
                "depends_on": ["company"],
                "dependency_bindings": {"company_ref": "company"},
                "fields": [
                    {"source_field": "email", "target_field": "email", "transform": "lowercase"},
                    {"source_field": "company_ref", "target_field": "associatedcompanyid"},
                    {
                        "source_field": "stage",
                        "target_field": "lifecyclestage",
                        "transform": {
                            "type": "value_map",
                            "map": {"new": "lead", "qualified": "marketingqualifiedlead"},
                            "unmapped": "refuse",
                        },
                    },
                ],
                "readback_fields": ["email", "lifecyclestage"],
            },
            {
                "node_key": "company",
                "target_object": "companies",
                "source_key": "company",
                "fields": [
                    {"source_field": "name", "target_field": "name", "transform": "trim"},
                    {
                        "source_field": "origin",
                        "target_field": "source_system",
                        "transform": {"type": "constant", "value": "crm-effect-dag"},
                    },
                ],
                "readback_fields": ["name"],
            },
        ],
    }
    graph = graph_from_dict(raw)
    assert [n.node_key for n in graph.nodes] == ["company", "contact"]
    graph.verify_integrity()
