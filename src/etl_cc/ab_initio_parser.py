"""Parser for normalized Ab Initio graph exports and native .mp files."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

from etl_cc.models import (
    CanonicalConnector,
    CanonicalDataset,
    CanonicalField,
    CanonicalMapping,
    CanonicalParameter,
    CanonicalPort,
    CanonicalTransformation,
    MappingSummary,
)


logger = logging.getLogger(__name__)

# Bump when the parser changes. It is logged on import and shown in errors so you
# can tell whether the worker is really running this file.
PARSER_VERSION = "native-mp-4"
logger.info("ab_initio_parser loaded: version=%s file=%s", PARSER_VERSION, __file__)


class AbInitioGraphParserError(ValueError):
    """Raised when an Ab Initio graph export or native .mp file is invalid."""


class AbInitioGraphParser:
    """Convert portable Ab Initio JSON exports or native .mp graphs into canonical mappings."""

    FORMAT = "AB_INITIO_GRAPH_JSON"
    MP_FORMAT = "AB_INITIO_MP"

    _TOP_RECORD_SPLIT_RE = re.compile(r"(?m)^(?=\{\d+\|(?:Type|XXG[A-Za-z0-9_]+)\|)")

    _PROTOTYPE_TYPE_MAP: dict[str, str] = {
        "input_table": "SOURCE",
        "input_file": "SOURCE",
        "lookup_file": "LOOKUP",
        "output_table": "TARGET",
        "output_file": "TARGET",
        "filter_by_expression": "FILTER",
        "reformat": "EXPRESSION",
        "join": "JOINER",
        "rollup": "AGGREGATOR",
        "sort": "SORTER",
        "dedup_sorted": "SORTER",
        "normalize": "NORMALIZER",
        "denormalize_sorted": "AGGREGATOR",
        "partition_by_key": "PARTITION",
        "gather": "GATHER",
        "replicate": "ROUTER",
    }

    _DML_TYPE_MAP: dict[str, str] = {
        "decimal": "DECIMAL",
        "integer": "INTEGER",
        "int": "INTEGER",
        "real": "DOUBLE",
        "double": "DOUBLE",
        "string": "STRING",
        "utf8": "STRING",
        "date": "DATE",
        "datetime": "TIMESTAMP",
        "timestamp": "TIMESTAMP",
    }

    def _load(self, content: bytes, source_reference: str = "graph.mp") -> dict[str, Any]:
        try:
            text = content.decode("utf-8-sig")  # also strips a BOM
        except UnicodeDecodeError:
            # latin-1 maps every byte, so it cannot fail
            text = content.decode("latin-1")
        text = text.replace("\r\n", "\n").replace("\r", "\n")

        stripped = text.lstrip()

        # 1. Portable JSON export path
        if (
            stripped.startswith("{")
            and not stripped.startswith("{18|")
            and not stripped.startswith("{201")
        ):
            try:
                payload = json.loads(text)
            except json.JSONDecodeError as exc:
                raise AbInitioGraphParserError(
                    f"[parser {PARSER_VERSION}] File looks like JSON but cannot be parsed: {exc}"
                ) from exc
            if not isinstance(payload, dict) or payload.get("format") != self.FORMAT:
                raise AbInitioGraphParserError(f"Expected an {self.FORMAT} export.")
            if not isinstance(payload.get("graphs"), list):
                raise AbInitioGraphParserError("The export must contain a graphs array.")
            return payload

        # 2. Native Ab Initio .mp path
        if stripped.startswith("@") or "|XXG" in text:
            return self._load_mp(text, source_reference)

        raise AbInitioGraphParserError(
            f"[parser {PARSER_VERSION}] Expected an {self.FORMAT} export or a native "
            f"Ab Initio .mp file (starts with '@' or '{{18|'); got: {stripped[:40]!r}"
        )

    # ------------------------------------------------------------------
    # Native .mp Parsing Helpers
    # ------------------------------------------------------------------

    @classmethod
    def _extract_top_level_blocks(cls, text: str) -> list[str]:
        return [
            chunk.strip()
            for chunk in cls._TOP_RECORD_SPLIT_RE.split(text)
            if chunk.strip().startswith("{")
        ]

    @staticmethod
    def _extract_parameters(block: str) -> dict[str, str]:
        params: dict[str, str] = {}
        marker = "{30001002|XXparameter|"
        pos = 0
        while True:
            idx = block.find(marker, pos)
            if idx == -1:
                break
            depth = 0
            end_idx = -1
            for i in range(idx, len(block)):
                if block[i] == "{":
                    depth += 1
                elif block[i] == "}":
                    depth -= 1
                    if depth == 0:
                        end_idx = i
                        break
            if end_idx == -1:
                break
            param_body = block[idx + len(marker) : end_idx]
            name_sep = param_body.find("|")
            if name_sep != -1:
                param_name = param_body[:name_sep].strip()
                rest = param_body[name_sep + 1 :]
                value = re.sub(r"\|\d+\|\d+\|[^|]*\|@\{[^}]*\}\s*$", "", rest)
                params[param_name] = value.strip()
            pos = end_idx + 1
        return params

    @classmethod
    def _parse_dml_fields(cls, dml_text: str) -> list[dict[str, Any]]:
        if not dml_text:
            return []
        body_match = re.search(
            r"\brecord\b(.*?)\bend\b", dml_text, flags=re.DOTALL | re.IGNORECASE
        )
        body = body_match.group(1) if body_match else dml_text

        fields: list[dict[str, Any]] = []
        for match in re.finditer(r"([^;]+);", body):
            stmt = match.group(1).strip()
            if not stmt or stmt.startswith("//") or stmt.startswith("/*"):
                continue
            has_null_default = bool(
                re.search(r"=\s*NULL\b", stmt, flags=re.IGNORECASE)
            )
            clean_stmt = re.sub(r"=.*$", "", stmt).strip()

            tokens = re.match(
                r"^([A-Za-z_][A-Za-z0-9_]*)\s*((?:\([^)]*\)\s*)*)\s+([A-Za-z_][A-Za-z0-9_]*)$",
                clean_stmt,
                flags=re.DOTALL,
            )
            if not tokens:
                continue

            raw_type = tokens.group(1).lower()
            modifiers = tokens.group(2)
            field_name = tokens.group(3)

            precision: int | None = None
            scale: int | None = None
            num_mod = re.search(r"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)", modifiers)
            if num_mod:
                precision = int(num_mod.group(1))
                if num_mod.group(2) is not None:
                    scale = int(num_mod.group(2))

            # decimal(n) in DML has no fractional digits => scale 0.
            # integer(n): n is a byte size, not a precision.
            if raw_type == "decimal" and precision is not None and scale is None:
                scale = 0
            if raw_type == "integer":
                precision, scale = None, None

            fields.append(
                {
                    "name": field_name,
                    "data_type": cls._DML_TYPE_MAP.get(raw_type, raw_type.upper()),
                    "precision": precision,
                    "scale": scale,
                    # In DML a field is nullable only when it has a NULL default
                    # (e.g. "string(10) name = NULL;"). No default => not nullable.
                    "nullable": has_null_default,
                }
            )
        return fields

    @staticmethod
    def _parse_xfr_assignments(xfr_text: str) -> dict[str, str]:
        assignments: dict[str, str] = {}
        if not xfr_text:
            return assignments
        body_match = re.search(
            r"\bbegin\b(.*?)\bend\b", xfr_text, flags=re.DOTALL | re.IGNORECASE
        )
        body = body_match.group(1) if body_match else xfr_text
        for stmt in body.split(";"):
            stmt = stmt.strip()
            if not stmt or "::" not in stmt:
                continue
            lhs, rhs = stmt.split("::", 1)
            lhs_field = re.sub(r"^[A-Za-z_][A-Za-z0-9_]*\.", "", lhs.strip())
            if lhs_field and lhs_field != "*":
                assignments[lhs_field] = rhs.strip()
        return assignments

    @classmethod
    def _classify_vertex(cls, vertex_kind: str, params: dict[str, str]) -> tuple[str, str]:
        proto = params.get("_ab_prototype", "")
        proto_stem = Path(proto.replace("\\", "/")).stem.lower() if proto else ""
        mapped = cls._PROTOTYPE_TYPE_MAP.get(proto_stem)

        if mapped in {"SOURCE", "TARGET"}:
            return mapped, proto_stem.upper() or mapped
        if mapped:
            return "TRANSFORMATION", mapped

        # Fallback heuristics when _ab_prototype is omitted
        if (
            "read_metadata" in params
            or "select_sql" in params
            or (
                vertex_kind == "XXGtvertex"
                and ("table_spec" in params or "dbms" in params)
            )
        ):
            return "SOURCE", "INPUT_TABLE"
        if (
            vertex_kind == "XXGfvertex"
            or "write_metadata" in params
            or ("URL" in params and "transform" not in params)
            or ("Layout" in params and len(params) <= 3)
        ):
            return "TARGET", "OUTPUT_FILE"
        if "select_expr" in params:
            return "TRANSFORMATION", "FILTER"
        if "transform" in params:
            return "TRANSFORMATION", "EXPRESSION"

        return "TRANSFORMATION", proto_stem.upper() or "UNKNOWN"

    def _load_mp(self, text: str, source_reference: str) -> dict[str, Any]:
        blocks = self._extract_top_level_blocks(text)
        if not blocks:
            raise AbInitioGraphParserError("No valid Ab Initio .mp entity blocks found.")

        header_info: dict[str, str] = {}
        graph_name = Path(source_reference).stem or "abinitio_graph"
        project = "default"
        graph_params: dict[str, str] = {}

        vertices: dict[str, dict[str, Any]] = {}
        ports: dict[str, dict[str, Any]] = {}
        flows: dict[str, dict[str, Any]] = {}
        rels: list[tuple[str, str, str]] = []

        for block in blocks:
            inner = block[1:-1].strip()
            parts = inner.split("|")
            if len(parts) < 2:
                continue

            rec_type = parts[1]
            if parts[0] == "18" and rec_type == "Type":
                tokens = parts[1:]
                for i in range(0, len(tokens) - 1, 2):
                    if tokens[i]:
                        header_info[tokens[i]] = tokens[i + 1]
                continue

            ent_id = parts[2].strip() if len(parts) > 2 else ""

            if rec_type == "XXGgraph":
                graph_params.update(self._extract_parameters(block))
                m = re.search(r"\{\|([^|{}]+)\|([^|{}]*)\|", block)
                if m:
                    graph_name = m.group(1).strip() or graph_name
                    owner = m.group(2).strip()
                    if owner:
                        project = owner

            elif rec_type in {"XXGtvertex", "XXGfvertex", "XXGvertex"}:
                params = self._extract_parameters(block)
                tail_match = re.search(
                    r"\|([^|{}]+)\|Ab Initio Software\|\}\s*$", block
                )
                if tail_match:
                    comp_name = tail_match.group(1).strip()
                else:
                    fallback_tokens = [
                        p.strip()
                        for p in parts
                        if p.strip() and not p.strip().isdigit()
                    ]
                    comp_name = (
                        fallback_tokens[-1] if fallback_tokens else f"vertex_{ent_id}"
                    )
                vertices[ent_id] = {
                    "id": ent_id,
                    "vertex_kind": rec_type,
                    "name": comp_name,
                    "params": params,
                }

            elif rec_type == "XXGport":
                m = re.search(r"\{\|([^|{}]+)\|([^|{}]+)\|([^|{}]+)\|\}", block)
                if m:
                    ports[ent_id] = {
                        "id": ent_id,
                        "port_name": m.group(1).strip(),
                        "direction": m.group(2).strip().lower(),
                        "vertex_id": m.group(3).strip(),
                    }

            elif rec_type == "XXGflow":
                m = re.search(r"\{0\|\}\s*(\d+)\|(\d+)\|([^|{}]*)", block)
                flows[ent_id] = {
                    "id": ent_id,
                    "src_ref": m.group(1) if m else None,
                    "dst_ref": m.group(2) if m else None,
                    "name": (
                        m.group(3).strip()
                        if m and m.group(3).strip()
                        else f"flow_{ent_id}"
                    ),
                }

            elif rec_type == "XXGrel":
                if len(parts) >= 5:
                    rels.append((parts[2].strip(), parts[3].strip(), parts[4].strip()))

        if not vertices:
            raise AbInitioGraphParserError(
                "The .mp file contains no graph vertices/components."
            )

        # Resolve port ownership and flow endpoints from XXGrel records
        flow_sources: dict[str, str] = {}
        flow_targets: dict[str, str] = {}
        for src_id, dst_id, rel_kind in rels:
            if rel_kind == "has_port" and dst_id in ports and src_id in vertices:
                ports[dst_id]["vertex_id"] = src_id
            elif rel_kind == "flow_source":
                if dst_id in flows:
                    flow_sources[dst_id] = src_id
                elif src_id in flows:
                    flow_sources[src_id] = dst_id
            elif rel_kind == "flow_target":
                if src_id in flows:
                    flow_targets[src_id] = dst_id
                elif dst_id in flows:
                    flow_targets[dst_id] = src_id

        def _resolve_vertex_name(ref_id: str | None) -> str | None:
            if not ref_id:
                return None
            if ref_id in ports:
                v_id = ports[ref_id].get("vertex_id")
                if v_id in vertices:
                    return vertices[v_id]["name"]
            if ref_id in vertices:
                return vertices[ref_id]["name"]
            return None

        edges: list[dict[str, Any]] = []
        seen_edges: set[tuple[str, str]] = set()
        for flow_id, flow_info in flows.items():
            src_ref = flow_sources.get(flow_id) or flow_info.get("src_ref")
            dst_ref = flow_targets.get(flow_id) or flow_info.get("dst_ref")
            from_inst = _resolve_vertex_name(src_ref)
            to_inst = _resolve_vertex_name(dst_ref)
            if from_inst and to_inst and (from_inst, to_inst) not in seen_edges:
                seen_edges.add((from_inst, to_inst))
                edges.append({"from_instance": from_inst, "to_instance": to_inst})

        # Fallback for minimal 2-node .mp snippets missing XXGport/XXGrel records
        if not edges and flows and len(vertices) == 2:
            v_list = list(vertices.values())
            edges.append(
                {"from_instance": v_list[0]["name"], "to_instance": v_list[1]["name"]}
            )

        # Extract explicit DML schemas and propagate across passthrough transforms
        vertex_fields: dict[str, list[dict[str, Any]]] = {}
        for v in vertices.values():
            params = v["params"]
            dml_raw = (
                params.get("read_metadata")
                or params.get("out_metadata")
                or params.get("write_metadata")
                or params.get("metadata")
                or ""
            )
            vertex_fields[v["name"]] = self._parse_dml_fields(dml_raw)

        for _ in range(len(vertices)):
            for edge in edges:
                src_name = edge["from_instance"]
                dst_name = edge["to_instance"]
                if not vertex_fields.get(dst_name) and vertex_fields.get(src_name):
                    vertex_fields[dst_name] = list(vertex_fields[src_name])

        upstream_map: dict[str, list[str]] = {}
        for edge in edges:
            upstream_map.setdefault(edge["to_instance"], []).append(
                edge["from_instance"]
            )

        sources: list[dict[str, Any]] = []
        targets: list[dict[str, Any]] = []
        components: list[dict[str, Any]] = []

        for v in vertices.values():
            v_name = v["name"]
            params = dict(v["params"])
            role, subtype = self._classify_vertex(v["vertex_kind"], params)
            fields = vertex_fields.get(v_name, [])

            if role == "SOURCE":
                connection_name = (
                    params.get("config_file")
                    or params.get("dbms")
                    or params.get("URL")
                )
                sources.append(
                    {
                        "name": v_name,
                        "connection_name": connection_name,
                        "fields": fields,
                        "properties": params,
                    }
                )
            elif role == "TARGET":
                connection_name = (
                    params.get("config_file")
                    or params.get("URL")
                    or params.get("Layout")
                )
                targets.append(
                    {
                        "name": v_name,
                        "connection_name": connection_name,
                        "fields": fields,
                        "properties": params,
                    }
                )
            else:
                comp_ports: list[dict[str, Any]] = []
                xfr_map = self._parse_xfr_assignments(params.get("transform", ""))

                in_fields: list[dict[str, Any]] = []
                for up_name in upstream_map.get(v_name, []):
                    in_fields.extend(vertex_fields.get(up_name, []))

                if xfr_map or subtype == "EXPRESSION":
                    seen_in: set[str] = set()
                    for f in in_fields:
                        if f["name"] not in seen_in:
                            seen_in.add(f["name"])
                            comp_ports.append(
                                {
                                    "name": f["name"],
                                    "direction": "INPUT",
                                    "data_type": f["data_type"],
                                    "precision": f.get("precision"),
                                    "scale": f.get("scale"),
                                }
                            )
                    for f in fields:
                        comp_ports.append(
                            {
                                "name": f["name"],
                                "direction": "OUTPUT",
                                "data_type": f["data_type"],
                                "precision": f.get("precision"),
                                "scale": f.get("scale"),
                                "expression": xfr_map.get(f["name"]),
                            }
                        )
                else:
                    # Passthrough component (e.g. filter): same fields in and out.
                    for direction in ("INPUT", "OUTPUT"):
                        for f in fields:
                            comp_ports.append(
                                {
                                    "name": f["name"],
                                    "direction": direction,
                                    "data_type": f["data_type"],
                                    "precision": f.get("precision"),
                                    "scale": f.get("scale"),
                                }
                            )

                components.append(
                    {
                        "name": v_name,
                        "type": subtype,
                        "ports": comp_ports,
                        "properties": params,
                    }
                )

        # Field-level links (upstream.field -> downstream.field). The LineageAgent
        # builds field lineage from these; without them every target field shows
        # "Lineage could not be resolved". Fields are matched by name along each edge.
        out_fields: dict[str, list[str]] = {}
        in_fields_by_node: dict[str, list[str]] = {}
        for d in sources:
            out_fields[d["name"]] = [f["name"] for f in d.get("fields", [])]
        for d in targets:
            in_fields_by_node[d["name"]] = [f["name"] for f in d.get("fields", [])]
        for c in components:
            out_fields[c["name"]] = [
                p["name"] for p in c["ports"] if p["direction"] == "OUTPUT"
            ]
            in_fields_by_node[c["name"]] = [
                p["name"] for p in c["ports"] if p["direction"] == "INPUT"
            ]

        field_links: list[dict[str, Any]] = []
        seen_links: set[tuple[str, str, str, str]] = set()
        for e in edges:
            up, down = e["from_instance"], e["to_instance"]
            down_in = set(in_fields_by_node.get(down, []))
            for fname in out_fields.get(up, []):
                key = (up, fname, down, fname)
                if fname in down_in and key not in seen_links:
                    seen_links.add(key)
                    field_links.append(
                        {
                            "from_instance": up,
                            "from_field": fname,
                            "to_instance": down,
                            "to_field": fname,
                        }
                    )

        parameters = [
            {
                "name": k,
                "data_type": "STRING",
                "default_value": val,
            }
            for k, val in graph_params.items()
        ]

        return {
            "format": self.MP_FORMAT,
            "project": project,
            "graphs": [
                {
                    "name": graph_name,
                    "format_version": header_info.get("schema_version"),
                    "datasets": {
                        "sources": sources,
                        "targets": targets,
                    },
                    "components": components,
                    "edges": edges,
                    "field_links": field_links,
                    "parameters": parameters,
                }
            ],
        }

    # ------------------------------------------------------------------
    # Canonical Mapping Builders
    # ------------------------------------------------------------------

    @staticmethod
    def _field(item: dict[str, Any]) -> CanonicalField:
        return CanonicalField(
            name=str(item["name"]),
            data_type=str(item.get("data_type", "UNKNOWN")),
            precision=item.get("precision"),
            scale=item.get("scale"),
            nullable=bool(item.get("nullable", True)),
        )

    @classmethod
    def _dataset(cls, item: dict[str, Any], dataset_type: str) -> CanonicalDataset:
        return CanonicalDataset(
            name=str(item["name"]),
            dataset_type=dataset_type,
            connection_name=item.get("connection_name"),
            fields=[cls._field(field) for field in item.get("fields", [])],
            properties=dict(item.get("properties", {})),
        )

    @staticmethod
    def _key(project: str, graph_name: str) -> str:
        return f"{project}/{graph_name}"

    def list_mappings_bytes(
        self,
        content: bytes,
        source_reference: str,
    ) -> list[MappingSummary]:
        payload = self._load(content, source_reference=source_reference)
        project = str(payload.get("project", "default"))
        result: list[MappingSummary] = []
        for graph in payload["graphs"]:
            if not isinstance(graph, dict) or not graph.get("name"):
                continue
            name = str(graph["name"])
            result.append(
                MappingSummary(
                    source_object_key=self._key(project, name),
                    mapping_name=name,
                    folder_name=project,
                    source_reference=source_reference,
                )
            )
        return result

    def parse_selected_bytes(
        self,
        content: bytes,
        selected_keys: set[str] | None,
        source_vendor: str,
        source_reference: str,
    ) -> list[CanonicalMapping]:
        payload = self._load(content, source_reference=source_reference)
        payload_format = str(payload.get("format", self.FORMAT))
        project = str(payload.get("project", "default"))
        result: list[CanonicalMapping] = []
        for graph in payload["graphs"]:
            if not isinstance(graph, dict) or not graph.get("name"):
                continue
            name = str(graph["name"])
            key = self._key(project, name)
            if selected_keys is not None and key not in selected_keys:
                continue
            result.append(
                self._parse_graph(
                    project,
                    graph,
                    key,
                    source_vendor,
                    source_reference,
                    payload_format=payload_format,
                )
            )
        return result

    def parse_file(
        self,
        file_path: Path,
        selected_keys: set[str] | None = None,
        source_vendor: str = "AB_INITIO",
    ) -> list[CanonicalMapping]:
        return self.parse_selected_bytes(
            file_path.read_bytes(),
            selected_keys,
            source_vendor,
            file_path.name,
        )

    def _parse_graph(
        self,
        project: str,
        graph: dict[str, Any],
        key: str,
        source_vendor: str,
        source_reference: str,
        payload_format: str | None = None,
    ) -> CanonicalMapping:
        datasets = graph.get("datasets", {})
        sources = [
            self._dataset(item, "SOURCE") for item in datasets.get("sources", [])
        ]
        targets = [
            self._dataset(item, "TARGET") for item in datasets.get("targets", [])
        ]
        transformations = [
            CanonicalTransformation(
                name=str(item["name"]),
                transformation_type=str(item.get("type", "UNKNOWN")),
                ports=[CanonicalPort(**port) for port in item.get("ports", [])],
                properties=dict(item.get("properties", {})),
            )
            for item in graph.get("components", [])
        ]
        connectors = [
            CanonicalConnector(
                from_instance=str(item["from_instance"]),
                to_instance=str(item["to_instance"]),
                from_field=item.get("from_field"),
                to_field=item.get("to_field"),
            )
            for item in [*graph.get("edges", []), *graph.get("field_links", [])]
        ]
        parameters = [
            CanonicalParameter(**item) for item in graph.get("parameters", [])
        ]
        return CanonicalMapping(
            source_vendor=source_vendor,
            source_object_key=key,
            mapping_name=str(graph["name"]),
            folder_name=project,
            description=graph.get("description"),
            sources=sources,
            targets=targets,
            transformations=transformations,
            connectors=connectors,
            parameters=parameters,
            source_metadata={
                "source_reference": source_reference,
                "format": payload_format or self.FORMAT,
                "format_version": graph.get("format_version"),
                "graph_version": graph.get("version"),
                "project": project,
                "native_graph": graph,
                "unsupported_constructs": graph.get("unsupported_constructs", []),
            },
        )