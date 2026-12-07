"""Immutable SHA-256 revisioned field-mapping graph compiler."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from crm_effect_dag._canonical import sha256_canonical

GRAPH_SCHEMA = "integration_mapping_graph.v1"
DEPENDENCY_REF_KEY = "$crm_effect_dependency"
MAX_GRAPH_NODES = 32

TransformType = Literal[
    "identity",
    "trim",
    "lowercase",
    "uppercase",
    "constant",
    "value_map",
]
UnmappedPolicy = Literal["refuse", "drop"]

VALID_TRANSFORMS = frozenset(
    {"identity", "trim", "lowercase", "uppercase", "constant", "value_map"}
)
VALID_UNMAPPED_POLICIES = frozenset({"refuse", "drop"})


class _MissingType:
    def __repr__(self) -> str:
        return "MISSING"


MISSING = _MissingType()


class MappingGraphError(ValueError):
    """Raised when a CRM field-mapping graph is invalid or drifted."""


class GraphCycleError(MappingGraphError):
    """Raised when a mapping graph contains a cycle or self-dependency."""


class DependencyBindingError(MappingGraphError):
    """Raised when a late-bound $crm_effect_dependency reference is invalid."""


def _graph_text(value: Any, *, field: str, lower: bool = False) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MappingGraphError(f"{field} must be a non-empty string")
    trimmed = value.strip()
    return trimmed.lower() if lower else trimmed


def _validate_scalar_target(target: Any, *, source_key: str) -> str | bool | int | float:
    if isinstance(target, str):
        if not target.strip():
            raise MappingGraphError(f"value_map target for {source_key!r} must not be blank")
        return target
    if isinstance(target, bool) or isinstance(target, int):
        return target
    if isinstance(target, float):
        if not math.isfinite(target):
            raise MappingGraphError(
                f"value_map target for {source_key!r} must be a finite number"
            )
        return target
    raise MappingGraphError(
        f"value_map target for {source_key!r} must be a non-empty string, "
        "bool, int, or finite float"
    )


@dataclass(frozen=True)
class ValueMapRule:
    """Validated lookup map transform with explicit unmapped-value policy."""

    entries: tuple[tuple[str, str | bool | int | float], ...]
    unmapped: UnmappedPolicy = "refuse"

    def __post_init__(self) -> None:
        if self.unmapped not in VALID_UNMAPPED_POLICIES:
            raise MappingGraphError("value_map unmapped policy must be 'refuse' or 'drop'")
        if not self.entries:
            raise MappingGraphError("value_map entries must be non-empty")
        normalized: dict[str, str | bool | int | float] = {}
        for raw_key, raw_target in self.entries:
            if not isinstance(raw_key, str) or not raw_key.strip():
                raise MappingGraphError("value_map keys must be non-empty strings")
            key = raw_key.strip()
            if key in normalized:
                raise MappingGraphError(f"value_map keys must be unique after trimming: {key!r}")
            normalized[key] = _validate_scalar_target(raw_target, source_key=key)
        canonical_entries = tuple((key, normalized[key]) for key in sorted(normalized))
        object.__setattr__(self, "entries", canonical_entries)

    @classmethod
    def from_mapping(
        cls,
        mapping: Mapping[str, Any],
        *,
        unmapped: UnmappedPolicy = "refuse",
    ) -> ValueMapRule:
        if not isinstance(mapping, Mapping) or not mapping:
            raise MappingGraphError("value_map mapping must be a non-empty mapping")
        return cls(entries=tuple(mapping.items()), unmapped=unmapped)

    def apply(self, value: Any, *, field_name: str = "") -> Any:
        if value is MISSING or value is None:
            return MISSING
        lookup = value.strip() if isinstance(value, str) else value
        for source_value, target in self.entries:
            if source_value == lookup:
                return target
        if self.unmapped == "drop":
            return MISSING
        label = field_name or "field"
        raise MappingGraphError(f"mapping {label} has no value_map entry for {value!r}")

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "type": "value_map",
            "map": {key: val for key, val in self.entries},
            "unmapped": self.unmapped,
        }


@dataclass(frozen=True)
class FieldMapping:
    """One field projection rule from source record to target CRM field."""

    source_field: str
    target_field: str
    transform: TransformType = "identity"
    required: bool = False
    constant_value: Any = None
    value_map: ValueMapRule | None = None

    def __post_init__(self) -> None:
        source_field = _graph_text(self.source_field, field="source_field")
        target_field = _graph_text(self.target_field, field="target_field")
        transform = _graph_text(self.transform, field="transform", lower=True)
        if transform not in VALID_TRANSFORMS:
            raise MappingGraphError(f"unsupported transform: {transform}")
        if not isinstance(self.required, bool):
            raise MappingGraphError("required must be a boolean")
        if transform == "value_map":
            if not isinstance(self.value_map, ValueMapRule):
                raise MappingGraphError("value_map transform requires a ValueMapRule")
        elif self.value_map is not None:
            raise MappingGraphError("value_map rule is only valid when transform='value_map'")
        if transform == "constant":
            if self.constant_value is None:
                raise MappingGraphError("constant transform requires a non-null constant_value")
            try:
                sha256_canonical(self.constant_value)
            except ValueError as exc:
                raise MappingGraphError("constant_value must be JSON-serializable") from exc
        elif self.constant_value is not None:
            raise MappingGraphError("constant_value is only valid when transform='constant'")
        object.__setattr__(self, "source_field", source_field)
        object.__setattr__(self, "target_field", target_field)
        object.__setattr__(self, "transform", transform)

    def apply(self, value: Any) -> Any:
        if self.transform == "constant":
            return self.constant_value
        if self.transform == "value_map":
            assert self.value_map is not None
            return self.value_map.apply(value, field_name=self.target_field)
        if value is MISSING or value is None:
            return MISSING
        if self.transform == "identity":
            return value
        if not isinstance(value, str):
            raise MappingGraphError(
                f"field {self.source_field} requires a string for {self.transform}"
            )
        if self.transform == "trim":
            return value.strip()
        if self.transform == "lowercase":
            return value.lower()
        if self.transform == "uppercase":
            return value.upper()
        raise MappingGraphError(f"unsupported transform: {self.transform}")

    def to_canonical_dict(self) -> dict[str, Any]:
        transform_spec: dict[str, Any]
        if self.transform == "value_map":
            assert self.value_map is not None
            transform_spec = self.value_map.to_canonical_dict()
        elif self.transform == "constant":
            transform_spec = {"type": "constant", "value": self.constant_value}
        else:
            transform_spec = {"type": self.transform}
        return {
            "source_field": self.source_field,
            "target_field": self.target_field,
            "required": self.required,
            "transform": transform_spec,
        }


@dataclass(frozen=True)
class MappingBinding:
    """Late-bound parent ID wiring that resolves to {$crm_effect_dependency: parent}."""

    source_field: str
    parent_node_key: str

    def __post_init__(self) -> None:
        source_field = _graph_text(self.source_field, field="binding.source_field", lower=True)
        parent_node_key = _graph_text(
            self.parent_node_key,
            field="binding.parent_node_key",
            lower=True,
        )
        object.__setattr__(self, "source_field", source_field)
        object.__setattr__(self, "parent_node_key", parent_node_key)

    def to_canonical_dict(self) -> dict[str, str]:
        return {
            "source_field": self.source_field,
            "parent_node_key": self.parent_node_key,
        }


@dataclass(frozen=True)
class MappingNode:
    """Input specification for one CRM object mutation node in a mapping DAG."""

    node_key: str
    target_object: str
    source_key: str
    fields: tuple[FieldMapping, ...]
    readback_fields: tuple[str, ...]
    depends_on: tuple[str, ...] = ()
    dependency_bindings: tuple[MappingBinding, ...] = ()
    kind: str = "object"


@dataclass(frozen=True)
class CompiledNode:
    """Topologically ordered, hash-pinned node inside a compiled mapping graph."""

    ordinal: int
    node_key: str
    kind: str
    target_object: str
    source_key: str
    fields: tuple[FieldMapping, ...]
    readback_fields: tuple[str, ...]
    depends_on: tuple[str, ...]
    dependency_bindings: tuple[MappingBinding, ...]
    node_hash: str

    def dependency_binding_map(self) -> dict[str, str]:
        return {
            binding.source_field: binding.parent_node_key
            for binding in self.dependency_bindings
        }

    def to_canonical_dict(self) -> dict[str, Any]:
        return {
            "ordinal": self.ordinal,
            "node_key": self.node_key,
            "kind": self.kind,
            "target_object": self.target_object,
            "source_key": self.source_key,
            "fields": [field.to_canonical_dict() for field in self.fields],
            "readback_fields": list(self.readback_fields),
            "depends_on": list(self.depends_on),
            "dependency_bindings": {
                binding.source_field: binding.parent_node_key
                for binding in self.dependency_bindings
            },
            "node_hash": self.node_hash,
        }


@dataclass(frozen=True)
class CompiledMappingGraph:
    """Immutable SHA-256 revisioned CRM field-mapping DAG."""

    schema: str
    graph_id: str
    revision: int
    tenant_id: str
    provider_key: str
    nodes: tuple[CompiledNode, ...]
    content_hash: str

    def node_map(self) -> dict[str, CompiledNode]:
        return {node.node_key: node for node in self.nodes}

    def to_projection(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "tenant_id": self.tenant_id,
            "provider_key": self.provider_key,
            "nodes": [node.to_canonical_dict() for node in self.nodes],
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "revision": self.revision,
            "content_hash": self.content_hash,
            **self.to_projection(),
        }

    def verify_integrity(self) -> None:
        if self.schema != GRAPH_SCHEMA:
            raise MappingGraphError(f"unsupported mapping graph schema: {self.schema}")
        for expected_ordinal, node in enumerate(self.nodes):
            if node.ordinal != expected_ordinal:
                raise MappingGraphError("mapping graph node ordinals drifted")
            expected_node_hash = _compute_node_hash(
                node_key=node.node_key,
                kind=node.kind,
                target_object=node.target_object,
                source_key=node.source_key,
                fields=node.fields,
                readback_fields=node.readback_fields,
                depends_on=node.depends_on,
                dependency_bindings=node.dependency_bindings,
            )
            if node.node_hash != expected_node_hash:
                raise MappingGraphError(f"mapping graph node {node.node_key} hash drifted")
        recomputed = sha256_canonical(self.to_projection())
        if recomputed != self.content_hash:
            raise MappingGraphError("mapping graph content hash drifted")


def _compute_node_hash(
    *,
    node_key: str,
    kind: str,
    target_object: str,
    source_key: str,
    fields: Sequence[FieldMapping],
    readback_fields: Sequence[str],
    depends_on: Sequence[str],
    dependency_bindings: Sequence[MappingBinding],
) -> str:
    return sha256_canonical(
        {
            "node_key": node_key,
            "kind": kind,
            "target_object": target_object,
            "source_key": source_key,
            "fields": [field.to_canonical_dict() for field in fields],
            "readback_fields": list(readback_fields),
            "depends_on": list(depends_on),
            "dependency_bindings": {
                binding.source_field: binding.parent_node_key for binding in dependency_bindings
            },
        }
    )


def _kahn_topological_order(
    node_keys: Sequence[str],
    dependencies: Mapping[str, frozenset[str]],
) -> list[str]:
    positions = {key: idx for idx, key in enumerate(node_keys)}
    remaining = set(node_keys)
    ordered: list[str] = []
    while remaining:
        ready = sorted(
            (key for key in remaining if not (dependencies[key] & remaining)),
            key=positions.__getitem__,
        )
        if not ready:
            cycle_members = ", ".join(sorted(remaining))
            raise GraphCycleError(
                f"mapping graph contains a dependency cycle involving: {cycle_members}"
            )
        ordered.extend(ready)
        remaining.difference_update(ready)
    return ordered


def compile_mapping_graph(
    *,
    tenant_id: str,
    provider_key: str,
    nodes: Sequence[MappingNode],
    graph_id: str | None = None,
    revision: int = 1,
) -> CompiledMappingGraph:
    """Validate, topologically sort, and SHA-256 pin a CRM mapping graph."""
    normalized_tenant = _graph_text(tenant_id, field="tenant_id")
    normalized_provider = _graph_text(provider_key, field="provider_key", lower=True)
    if not isinstance(revision, int) or isinstance(revision, bool) or revision < 1:
        raise MappingGraphError("revision must be a positive integer")
    if isinstance(nodes, (str, bytes)) or not isinstance(nodes, Sequence):
        raise MappingGraphError("nodes must be a sequence of MappingNode")
    if not 1 <= len(nodes) <= MAX_GRAPH_NODES:
        raise MappingGraphError(f"mapping graph must contain between 1 and {MAX_GRAPH_NODES} nodes")

    staged: list[dict[str, Any]] = []
    seen_node_keys: set[str] = set()

    for raw_node in nodes:
        if not isinstance(raw_node, MappingNode):
            raise MappingGraphError("every item in nodes must be a MappingNode")
        node_key = _graph_text(raw_node.node_key, field="node_key", lower=True)
        if node_key in seen_node_keys:
            raise MappingGraphError(f"duplicate mapping graph node_key: {node_key}")
        seen_node_keys.add(node_key)

        target_object = _graph_text(raw_node.target_object, field=f"{node_key}.target_object")
        source_key = _graph_text(raw_node.source_key, field=f"{node_key}.source_key", lower=True)
        kind = _graph_text(raw_node.kind, field=f"{node_key}.kind", lower=True)

        if not raw_node.fields:
            raise MappingGraphError(f"node {node_key} must declare at least one FieldMapping")
        field_tuple = tuple(raw_node.fields)
        target_fields_seen: set[str] = set()
        fields_by_source_lower: dict[str, FieldMapping] = {}
        for field_mapping in field_tuple:
            if not isinstance(field_mapping, FieldMapping):
                raise MappingGraphError(f"node {node_key} contains an invalid FieldMapping")
            if field_mapping.target_field in target_fields_seen:
                raise MappingGraphError(
                    f"node {node_key} contains conflicting target_field: "
                    f"{field_mapping.target_field}"
                )
            target_fields_seen.add(field_mapping.target_field)
            fields_by_source_lower[field_mapping.source_field.lower()] = field_mapping

        if not raw_node.readback_fields:
            raise MappingGraphError(f"node {node_key} requires at least one readback_field")
        readback_fields = tuple(
            _graph_text(item, field=f"{node_key}.readback_fields")
            for item in raw_node.readback_fields
        )
        if len(set(readback_fields)) != len(readback_fields):
            raise MappingGraphError(f"node {node_key} readback_fields must be unique")

        depends_on = tuple(
            _graph_text(dep, field=f"{node_key}.depends_on", lower=True)
            for dep in raw_node.depends_on
        )
        if len(set(depends_on)) != len(depends_on):
            raise MappingGraphError(f"node {node_key} depends_on must contain unique node keys")
        if node_key in depends_on:
            raise GraphCycleError(f"node {node_key} cannot depend on itself")

        bindings_by_source: dict[str, MappingBinding] = {}
        for binding in raw_node.dependency_bindings:
            if not isinstance(binding, MappingBinding):
                raise DependencyBindingError(f"node {node_key} contains an invalid MappingBinding")
            if binding.source_field in bindings_by_source:
                raise DependencyBindingError(
                    f"node {node_key} has duplicate dependency binding for {binding.source_field}"
                )
            if binding.parent_node_key not in depends_on:
                raise DependencyBindingError(
                    f"node {node_key} dependency binding for {binding.source_field} references "
                    f"undeclared parent {binding.parent_node_key!r}"
                )
            mapped_field = fields_by_source_lower.get(binding.source_field)
            if mapped_field is None:
                raise DependencyBindingError(
                    f"node {node_key} dependency binding source_field "
                    f"{binding.source_field!r} is not mapped in fields"
                )
            if mapped_field.transform != "identity":
                raise DependencyBindingError(
                    f"node {node_key} dependency-bound field {binding.source_field!r} "
                    f"must use the identity transform, got {mapped_field.transform!r}"
                )
            bindings_by_source[binding.source_field] = binding

        sorted_bindings = tuple(bindings_by_source[key] for key in sorted(bindings_by_source))
        staged.append(
            {
                "node_key": node_key,
                "kind": kind,
                "target_object": target_object,
                "source_key": source_key,
                "fields": field_tuple,
                "readback_fields": readback_fields,
                "depends_on": depends_on,
                "dependency_bindings": sorted_bindings,
            }
        )

    for item in staged:
        missing_deps = set(item["depends_on"]) - seen_node_keys
        if missing_deps:
            unknown = ", ".join(sorted(missing_deps))
            raise DependencyBindingError(
                f"node {item['node_key']} depends on unknown node(s): {unknown}"
            )

    order = _kahn_topological_order(
        node_keys=[item["node_key"] for item in staged],
        dependencies={item["node_key"]: frozenset(item["depends_on"]) for item in staged},
    )
    by_key = {item["node_key"]: item for item in staged}

    compiled_nodes: list[CompiledNode] = []
    for ordinal, key in enumerate(order):
        item = by_key[key]
        node_hash = _compute_node_hash(
            node_key=item["node_key"],
            kind=item["kind"],
            target_object=item["target_object"],
            source_key=item["source_key"],
            fields=item["fields"],
            readback_fields=item["readback_fields"],
            depends_on=item["depends_on"],
            dependency_bindings=item["dependency_bindings"],
        )
        compiled_nodes.append(
            CompiledNode(
                ordinal=ordinal,
                node_key=item["node_key"],
                kind=item["kind"],
                target_object=item["target_object"],
                source_key=item["source_key"],
                fields=item["fields"],
                readback_fields=item["readback_fields"],
                depends_on=item["depends_on"],
                dependency_bindings=item["dependency_bindings"],
                node_hash=node_hash,
            )
        )

    projection = {
        "schema": GRAPH_SCHEMA,
        "tenant_id": normalized_tenant,
        "provider_key": normalized_provider,
        "nodes": [node.to_canonical_dict() for node in compiled_nodes],
    }
    content_hash = sha256_canonical(projection)
    resolved_graph_id = (
        _graph_text(graph_id, field="graph_id")
        if graph_id is not None
        else f"graph-{content_hash[:16]}"
    )

    return CompiledMappingGraph(
        schema=GRAPH_SCHEMA,
        graph_id=resolved_graph_id,
        revision=revision,
        tenant_id=normalized_tenant,
        provider_key=normalized_provider,
        nodes=tuple(compiled_nodes),
        content_hash=content_hash,
    )


def _parse_transform_type(value: Any, *, field: str) -> TransformType:
    normalized = _graph_text(value, field=field, lower=True)
    if normalized == "identity":
        return "identity"
    if normalized == "trim":
        return "trim"
    if normalized == "lowercase":
        return "lowercase"
    if normalized == "uppercase":
        return "uppercase"
    if normalized == "constant":
        return "constant"
    if normalized == "value_map":
        return "value_map"
    raise MappingGraphError(f"unsupported transform: {normalized}")


def graph_from_dict(data: Mapping[str, Any]) -> CompiledMappingGraph:
    """Parse and compile a mapping graph from untrusted JSON-compatible dict input."""
    if not isinstance(data, Mapping):
        raise MappingGraphError("graph definition must be a JSON object")
    raw_nodes = data.get("nodes")
    if not isinstance(raw_nodes, Sequence) or isinstance(raw_nodes, (str, bytes)):
        raise MappingGraphError("graph definition requires a 'nodes' list")

    nodes: list[MappingNode] = []
    for raw_node in raw_nodes:
        if not isinstance(raw_node, Mapping):
            raise MappingGraphError("each node definition must be a JSON object")
        raw_fields = raw_node.get("fields")
        if not isinstance(raw_fields, Sequence) or isinstance(raw_fields, (str, bytes)):
            raise MappingGraphError("each node definition requires a 'fields' list")

        fields: list[FieldMapping] = []
        for raw_field in raw_fields:
            if not isinstance(raw_field, Mapping):
                raise MappingGraphError("each field mapping must be a JSON object")
            transform_raw = raw_field.get("transform", "identity")
            value_map_rule: ValueMapRule | None = None
            constant_value: Any = None
            if isinstance(transform_raw, Mapping):
                transform_type = _parse_transform_type(
                    transform_raw.get("type", "identity"),
                    field="transform.type",
                )
                if transform_type == "value_map":
                    unmapped_raw = transform_raw.get("unmapped", "refuse")
                    if unmapped_raw not in ("refuse", "drop"):
                        raise MappingGraphError("value_map unmapped must be 'refuse' or 'drop'")
                    value_map_rule = ValueMapRule.from_mapping(
                        transform_raw.get("map", {}),
                        unmapped=unmapped_raw,
                    )
                elif transform_type == "constant":
                    constant_value = transform_raw.get("value")
            else:
                transform_type = _parse_transform_type(transform_raw, field="transform")
                if transform_type == "constant":
                    constant_value = raw_field.get("constant_value")
                elif transform_type == "value_map":
                    raw_vm = raw_field.get("value_map")
                    if not isinstance(raw_vm, Mapping):
                        raise MappingGraphError("value_map field requires a value_map object")
                    unmapped_raw = raw_vm.get("unmapped", "refuse")
                    if unmapped_raw not in ("refuse", "drop"):
                        raise MappingGraphError("value_map unmapped must be 'refuse' or 'drop'")
                    value_map_rule = ValueMapRule.from_mapping(
                        raw_vm.get("map", {}),
                        unmapped=unmapped_raw,
                    )

            fields.append(
                FieldMapping(
                    source_field=raw_field.get("source_field", ""),
                    target_field=raw_field.get("target_field", ""),
                    transform=transform_type,
                    required=bool(raw_field.get("required", False)),
                    constant_value=constant_value,
                    value_map=value_map_rule,
                )
            )

        raw_bindings = raw_node.get("dependency_bindings", {})
        bindings: list[MappingBinding] = []
        if isinstance(raw_bindings, Mapping):
            for source_field, parent_key in raw_bindings.items():
                bindings.append(
                    MappingBinding(source_field=source_field, parent_node_key=parent_key)
                )
        elif isinstance(raw_bindings, Sequence) and not isinstance(raw_bindings, (str, bytes)):
            for item in raw_bindings:
                if not isinstance(item, Mapping):
                    raise DependencyBindingError("dependency binding entry must be a JSON object")
                bindings.append(
                    MappingBinding(
                        source_field=item.get("source_field", ""),
                        parent_node_key=item.get("parent_node_key", ""),
                    )
                )
        else:
            raise DependencyBindingError("dependency_bindings must be an object or list")

        raw_depends_on = raw_node.get("depends_on", [])
        if not isinstance(raw_depends_on, Sequence) or isinstance(raw_depends_on, (str, bytes)):
            raise MappingGraphError("depends_on must be a list")

        raw_readback = raw_node.get("readback_fields", [])
        if not isinstance(raw_readback, Sequence) or isinstance(raw_readback, (str, bytes)):
            raise MappingGraphError("readback_fields must be a list")

        nodes.append(
            MappingNode(
                node_key=raw_node.get("node_key", ""),
                target_object=raw_node.get("target_object", ""),
                source_key=raw_node.get("source_key", ""),
                fields=tuple(fields),
                readback_fields=tuple(raw_readback),
                depends_on=tuple(raw_depends_on),
                dependency_bindings=tuple(bindings),
                kind=raw_node.get("kind", "object"),
            )
        )

    revision_raw = data.get("revision", 1)
    graph_id_raw = data.get("graph_id")
    return compile_mapping_graph(
        tenant_id=data.get("tenant_id", ""),
        provider_key=data.get("provider_key", ""),
        nodes=nodes,
        graph_id=graph_id_raw,
        revision=revision_raw,
    )


class MappingGraphRegistry:
    """In-memory revisioned store with CAS hash-guarded activation."""

    def __init__(self) -> None:
        self._revisions: dict[tuple[str, str], list[CompiledMappingGraph]] = {}
        self._active: dict[tuple[str, str], CompiledMappingGraph] = {}

    def register(
        self,
        *,
        tenant_id: str,
        provider_key: str,
        nodes: Sequence[MappingNode],
    ) -> CompiledMappingGraph:
        probe = compile_mapping_graph(
            tenant_id=tenant_id,
            provider_key=provider_key,
            nodes=nodes,
            revision=1,
        )
        scope = (probe.tenant_id, probe.provider_key)
        history = self._revisions.setdefault(scope, [])
        for existing in history:
            if existing.content_hash == probe.content_hash:
                existing.verify_integrity()
                return existing
        next_revision = (history[-1].revision if history else 0) + 1
        compiled = compile_mapping_graph(
            tenant_id=tenant_id,
            provider_key=provider_key,
            nodes=nodes,
            revision=next_revision,
        )
        history.append(compiled)
        return compiled

    def activate(
        self,
        graph: CompiledMappingGraph,
        *,
        expected_active_hash: str | None,
    ) -> CompiledMappingGraph:
        graph.verify_integrity()
        scope = (graph.tenant_id, graph.provider_key)
        current = self._active.get(scope)
        current_hash = current.content_hash if current is not None else None
        if current_hash != expected_active_hash:
            raise MappingGraphError("active mapping graph changed; refresh and retry")
        if current is not None and graph.revision < current.revision:
            raise MappingGraphError("an earlier mapping graph revision cannot be activated")
        self._active[scope] = graph
        return graph

    def active_graph(self, *, tenant_id: str, provider_key: str) -> CompiledMappingGraph:
        scope = (
            _graph_text(tenant_id, field="tenant_id"),
            _graph_text(provider_key, field="provider_key", lower=True),
        )
        graph = self._active.get(scope)
        if graph is None:
            raise MappingGraphError("no active mapping graph exists for scope")
        graph.verify_integrity()
        return graph
