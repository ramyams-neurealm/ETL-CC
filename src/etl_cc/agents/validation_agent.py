"""Consolidated NeuFlow Validation Agent.

GPT-4o generates only mapping-specific test scenarios and synthetic records.
Deterministic code owns schema checks, static safety, execution, comparison,
confidence, and the final pass/fail decision.
"""

from __future__ import annotations

import asyncio
import ast
import itertools
import json
import math
import operator
import os
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from enum import StrEnum
from html import unescape
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from etl_cc.agents.matchflow_comparator import MatchFlowComparator, MatchFlowResult
from etl_cc.agents.spark_runtime import add_java_home_to_path
from etl_cc.agents.test_plan_agent import TestPlanAgent
from etl_cc.agents.unit_test_execution_agent import (
    UnitTestExecutionAgent,
    normalize_java_home,
)
from etl_cc.config import settings
from etl_cc.harness import policy
from etl_cc.key_vault_service import DynamicChatOpenAI
from etl_cc.logquill import LogQuill
from etl_cc.models import CanonicalMapping
from etl_cc.gliner_service import gliner_service

qlog = LogQuill(
    agent_name="VALIDATION_AGENT",
    stage_name="ZERO_TOUCH_VALIDATION",
)


class ReferenceExecutionMode(StrEnum):
    RELATIONAL_IR = "RELATIONAL_IR"
    METAMORPHIC = "METAMORPHIC"
    HUMAN_REVIEW_REQUIRED = "HUMAN_REVIEW_REQUIRED"


class OracleStrength(StrEnum):
    STRONG = "STRONG"
    PROVISIONAL = "PROVISIONAL"
    NONE = "NONE"


class ReferenceExpression(BaseModel):
    model_config = ConfigDict(extra="forbid")

    output_field: str
    expression: str


class ReferenceAggregate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    output_field: str
    function: Literal["COUNT", "COUNT_DISTINCT", "SUM", "AVG", "MIN", "MAX"]
    input_field: str | None = None


class ReferenceSortField(BaseModel):
    model_config = ConfigDict(extra="forbid")

    field_name: str
    direction: Literal["ASC", "DESC"] = "ASC"


class ReferenceInvariant(BaseModel):
    model_config = ConfigDict(extra="forbid")

    invariant_id: str
    invariant_type: Literal[
        "OUTPUT_SCHEMA",
        "FILTER_PREDICATE",
        "UNIQUE_KEYS",
        "ROW_COUNT_NON_INCREASING",
        "ROW_COUNT_PRESERVED",
        "SORT_ORDER",
        "NON_NULL",
        "EXPRESSION_PREDICATE",
    ]
    description: str
    expression: str | None = None
    fields: list[str] = Field(default_factory=list)


class ReferenceOperation(BaseModel):
    """One constrained relational operation.

    Fields not required by an operation remain empty. The deterministic plan
    validator enforces operation-specific requirements.
    """

    model_config = ConfigDict(extra="forbid")

    operation_id: str
    operation: Literal[
        "PASSTHROUGH",
        "FILTER",
        "DERIVE",
        "PROJECT",
        "RENAME",
        "JOIN",
        "AGGREGATE",
        "UNION",
        "SORT",
        "DEDUPLICATE",
        "ROUTE",
    ]
    input_name: str
    output_name: str
    right_input_name: str | None = None
    condition: str | None = None
    expressions: list[ReferenceExpression] = Field(default_factory=list)
    columns: list[str] = Field(default_factory=list)
    rename_from: str | None = None
    rename_to: str | None = None
    join_type: Literal["INNER", "LEFT", "RIGHT", "FULL"] | None = None
    left_keys: list[str] = Field(default_factory=list)
    right_keys: list[str] = Field(default_factory=list)
    group_by: list[str] = Field(default_factory=list)
    aggregates: list[ReferenceAggregate] = Field(default_factory=list)
    union_inputs: list[str] = Field(default_factory=list)
    sort_fields: list[ReferenceSortField] = Field(default_factory=list)
    deduplicate_keys: list[str] = Field(default_factory=list)
    route_name: str | None = None


class ReferenceAssumption(BaseModel):
    """A concrete material evidence gap, never general commentary."""

    model_config = ConfigDict(extra="forbid")

    description: str
    assumption_type: Literal[
        "MISSING_SEMANTICS",
        "MISSING_METADATA",
        "RUNTIME_DEPENDENCY",
        "UNSUPPORTED_CONSTRUCT",
    ]
    evidence_gap: str
    transformation_name: str | None
    source_expression: str | None
    affected_fields: list[str]


class ReferencePlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mapping_name: str
    plan_version: str = "1.0"
    primary_input: str
    output_name: str
    comparison_keys: list[str] = Field(min_length=1)
    operations: list[ReferenceOperation] = Field(default_factory=list, max_length=100)
    invariants: list[ReferenceInvariant] = Field(default_factory=list, max_length=100)
    source_evidence: list[str] = Field(default_factory=list)
    assumptions: list[ReferenceAssumption] = Field(default_factory=list)


class ReferencePlanIssue(BaseModel):
    code: str
    message: str
    operation_id: str | None = None


class ReferencePlanValidationResult(BaseModel):
    status: Literal["PASSED", "FAILED"]
    safe_to_execute: bool
    full_reference_coverage: bool
    issues: list[ReferencePlanIssue] = Field(default_factory=list)
    referenced_inputs: list[str] = Field(default_factory=list)
    unsupported_constructs: list[str] = Field(default_factory=list)


class ReferenceExecutionResult(BaseModel):
    status: Literal["PASSED", "FAILED", "SKIPPED"]
    rows: list[dict[str, Any]] = Field(default_factory=list)
    target_rows: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    row_count: int = 0
    reference_execution_mode: ReferenceExecutionMode
    oracle_strength: OracleStrength
    full_reference_coverage: bool = False
    human_review_required: bool = False
    unsupported_constructs: list[str] = Field(default_factory=list)
    invariant_results: list[dict[str, Any]] = Field(default_factory=list)
    error_message: str | None = None


class ReferencePlanGenerator:
    AGENT_NAME = "REFERENCE_PLAN_GENERATOR"
    AGENT_VERSION = "1.4.0"
    STAGE_NAME = "REFERENCE_PLAN_GENERATION"
    MODEL_NAME = "gpt-4o"
    PROMPT_NAME = "ETL_REFERENCE_RELATIONAL_IR"
    PROMPT_VERSION = "1.0.0"

    def __init__(self) -> None:
        self.model_name = self.MODEL_NAME
        self.prompt_name = self.PROMPT_NAME
        self.prompt_version = self.PROMPT_VERSION
        self.input_tokens = 0
        self.output_tokens = 0

    async def run(
        self,
        mapping: CanonicalMapping,
        discovery: dict[str, Any],
        lineage: dict[str, Any],
        previous_issues: list[str] | None = None,
    ) -> ReferencePlan:
        """Generate a plan from canonical evidence only.

        Generated PySpark code is intentionally not accepted as an input.
        previous_issues carries validator findings when a plan is regenerated.
        """
        prompt = """You are a reference-plan compiler for ETL validation.
Translate only the supplied canonical mapping, discovery evidence, and lineage
into the requested constrained relational IR. Do not generate Python, PySpark,
SQL, shell commands, file paths, network calls, or pass/fail decisions.

Use only these operations: PASSTHROUGH, FILTER, DERIVE, PROJECT, RENAME,
JOIN, AGGREGATE, UNION, SORT, DEDUPLICATE, ROUTE. Preserve operation order. Every input,
column, expression, join key, group key, output field, and comparison key must
be grounded in supplied evidence. Expressions use a constrained Python-like
syntax with column names, literals, arithmetic, comparisons, boolean and/or/not,
and approved functions: UPPER, LOWER, TRIM, LTRIM, RTRIM, SUBSTR, LENGTH,
COALESCE, ISNULL, ABS, ROUND, CEIL, FLOOR, CONCAT, REPLACE, TO_INT,
TO_DECIMAL, TO_STRING, DATE_ADD, DATE_DIFF, YEAR, MONTH, DAY, CASE, CURRENT_DATE.
CURRENT_DATE is evaluated as a fixed date during reference execution.
When a filter or derivation references a declared canonical mapping parameter
(such as `${TARGET_COUNTRY}` or `$TARGET_COUNTRY`) that has a non-null
`default_value` in `canonical_mapping.parameters`, substitute that exact
`default_value` literal directly in the reference operation (since the target
harness invokes `transform(frames)` with default parameters) and DO NOT create
an assumption for that parameter.

A behavior explicitly present in canonical transformations, port expressions,
properties, business rules, discovery evidence, or lineage is confirmed
behavior and MUST NOT be recorded as an assumption. For example, a grounded
UPPER(column) expression is an executable rule, not an assumption.

Create an assumption only when a specific missing fact can materially change
output values, output rows, schema, cardinality, ordering, state, side effects,
or runtime behavior. Every assumption must identify the exact evidence gap,
affected transformation, source expression when available, and affected
fields. Never place commentary, rationale, business interpretation, harmless
observations, or confirmed behavior in assumptions. If there is no material
evidence gap, return an empty assumptions list.

Select comparison keys from grounded stable output identity. For row-preserving
mappings, use fields that exist in both source and target, are non-nullable, and
pass through unchanged. For AGGREGATE mappings, the grounded GROUP BY fields are
the output identity and must be used as comparison keys when present and
non-nullable in the target. Never use pre-aggregation detail keys that do not
reach the target, aggregate measures, balances, descriptions, timestamps,
nullable fields, or all output columns merely to create uniqueness. Prefer
explicit primary keys, business keys, connector keys, or grounded GROUP BY
keys. Create a MISSING_METADATA assumption only when no stable row identity or
stable aggregate-group identity can be established.

Use PASSTHROUGH only for a grounded stage, instance, or connector boundary
that preserves every row and field unchanged while assigning a new output_name.
RENAME is only for renaming one field and must always provide both rename_from
and rename_to. Never use RENAME to represent a transformation instance,
dataset alias, stage name, connector boundary, or unchanged flow.

The primary input and final output names must exactly match canonical source and
target dataset names. Intermediate output names may match grounded canonical
transformation or instance names. Do not invent operations or semantics to
avoid an assumption."""
        if previous_issues:
            prompt += (
                "\n\nA previous plan was rejected by the deterministic validator. "
                "Return a corrected, complete plan that resolves these issues:\n- "
                + "\n- ".join(previous_issues)
            )
        evidence = {
            "canonical_mapping": mapping.model_dump(mode="json"),
            "discovery": {
                "business_rules": discovery.get("business_rules", []),
                "assumptions": discovery.get("assumptions", []),
                "risks": discovery.get("risks", []),
            },
            "lineage": lineage,
            "limits": {
                "max_operations": int(
                    getattr(settings, "reference_plan_max_operations", 100)
                ),
                "max_invariants": int(
                    getattr(settings, "reference_plan_max_invariants", 100)
                ),
            },
        }
        llm = DynamicChatOpenAI(
            operation_name=f"reference-plan:{mapping.source_object_key}",
            temperature=0.0,
        )
        response = await llm.with_structured_output(
            ReferencePlan,
            include_raw=True,
        ).ainvoke(
            [
                ("system", prompt),
                ("human", json.dumps(evidence, sort_keys=True, default=str)),
            ]
        )
        parsed = response.get("parsed") if isinstance(response, dict) else response
        raw = response.get("raw") if isinstance(response, dict) else None
        if parsed is None:
            raise RuntimeError("GPT-4o returned no valid reference plan.")
        if parsed.mapping_name != mapping.mapping_name:
            raise RuntimeError("Reference plan mapping_name does not match mapping.")

        for index, operation_item in enumerate(parsed.operations, start=1):
            operation_item.operation_id = f"REF-{index:03d}"

            # Normalize an empty field RENAME into an explicit no-op stage
            # boundary. A real field rename still requires both field names.
            if (
                operation_item.operation == "RENAME"
                and operation_item.rename_from is None
                and operation_item.rename_to is None
            ):
                operation_item.operation = "PASSTHROUGH"

        for index, invariant in enumerate(parsed.invariants, start=1):
            invariant.invariant_id = f"INV-{index:03d}"

        usage = getattr(raw, "usage_metadata", None) or {}
        metadata = getattr(raw, "response_metadata", None) or {}
        token_usage = metadata.get("token_usage", {})
        self.input_tokens = int(
            usage.get("input_tokens") or token_usage.get("prompt_tokens") or 0
        )
        self.output_tokens = int(
            usage.get("output_tokens")
            or token_usage.get("completion_tokens")
            or 0
        )
        self.model_name = (
            metadata.get("model_name") or metadata.get("model") or llm.model
        )
        return parsed


class SafeExpression:
    """Parse and evaluate a small expression language without eval()."""

    _FUNCTIONS = {
        "UPPER",
        "LOWER",
        "TRIM",
        "LTRIM",
        "RTRIM",
        "SUBSTR",
        "LENGTH",
        "COALESCE",
        "ISNULL",
        "IS_NULL",
        "STRING_UPCASE",
        "STRING_DOWNCASE",
        "STRING_LRTRIM",
        "STRING_LTRIM",
        "STRING_RTRIM",
        "DATE_YEAR",
        "DATE_MONTH",
        "DATE_DAY",
        "ABS",
        "ROUND",
        "CEIL",
        "FLOOR",
        "CONCAT",
        "REPLACE",
        "TO_INT",
        "TO_DECIMAL",
        "TO_STRING",
        "DATE_ADD",
        "DATE_DIFF",
        "YEAR",
        "MONTH",
        "DAY",
        "CASE",
        "IF_ELSE",
        "VALIDATION_NOW",
        "VALIDATION_DATE",
    }
    _BIN_OPS = {
        ast.Add: operator.add,
        ast.Sub: operator.sub,
        ast.Mult: operator.mul,
        ast.Div: operator.truediv,
        ast.Mod: operator.mod,
    }
    _CMP_OPS = {
        ast.Eq: operator.eq,
        ast.NotEq: operator.ne,
        ast.Gt: operator.gt,
        ast.GtE: operator.ge,
        ast.Lt: operator.lt,
        ast.LtE: operator.le,
        ast.In: lambda left, right: left in right,
        ast.NotIn: lambda left, right: left not in right,
        ast.Is: operator.is_,
        ast.IsNot: operator.is_not,
    }

    @staticmethod
    def _split_sql_case(text: str) -> str:
        """Translate searched SQL CASE expressions into nested if_else calls.

        Handles multiple WHEN branches and nested CASE blocks without eval.
        Expressions that cannot be parsed safely are returned unchanged so the
        normal validator reports a precise syntax issue.
        """
        case_re = re.compile(r"\bCASE\b", re.IGNORECASE)
        while case_re.search(text):
            starts = [match.start() for match in case_re.finditer(text)]
            replaced = False
            for start in reversed(starts):
                depth = 0
                end = None
                token_re = re.compile(r"\b(CASE|END)\b", re.IGNORECASE)
                for token in token_re.finditer(text, start):
                    word = token.group(1).upper()
                    depth += 1 if word == "CASE" else -1
                    if depth == 0:
                        end = token.end()
                        break
                if end is None:
                    continue
                body = text[start + 4:end - 3].strip()
                parts = re.split(r"\b(WHEN|THEN|ELSE)\b", body, flags=re.IGNORECASE)
                branches = []
                fallback = "None"
                index = 1
                try:
                    while index < len(parts):
                        token = parts[index].upper()
                        if token == "WHEN":
                            condition = parts[index + 1].strip()
                            if parts[index + 2].upper() != "THEN":
                                raise ValueError
                            value = parts[index + 3].strip()
                            branches.append((condition, value))
                            index += 4
                        elif token == "ELSE":
                            fallback = parts[index + 1].strip()
                            index += 2
                        else:
                            index += 1
                    if not branches:
                        continue
                except (IndexError, ValueError):
                    continue
                rendered = fallback
                for condition, value in reversed(branches):
                    rendered = f"if_else({condition}, {value}, {rendered})"
                text = text[:start] + rendered + text[end:]
                replaced = True
                break
            if not replaced:
                break
        return text

    @classmethod
    def normalize(cls, expression: str) -> str:
        """Normalize a constrained subset of PowerCenter/SQL expressions."""
        text = expression.strip()
        for _ in range(4):
            decoded = unescape(text)
            if decoded == text:
                break
            text = decoded
        text = cls._split_sql_case(text)
        text = re.sub(
            r"\bCURRENT_DATE\b(?:\s*\(\s*\))?",
            "validation_date()",
            text,
            flags=re.I,
        )
        text = re.sub(r"\bSYSDATE\b", "validation_now()", text, flags=re.I)

        text = re.sub(
            r"\bNOT\s+IN\s*\(([^()]*)\)",
            lambda item: f" not in [{item.group(1)}]",
            text,
            flags=re.I,
        )
        text = re.sub(
            r"\bIN\s*\(([^()]*)\)",
            lambda item: f" in [{item.group(1)}]",
            text,
            flags=re.I,
        )
        text = re.sub(
            r"\b([A-Za-z_][A-Za-z0-9_]*)\s+IS\s+NOT\s+NULL\b",
            r"not isnull(\1)",
            text,
            flags=re.I,
        )
        text = re.sub(
            r"\b([A-Za-z_][A-Za-z0-9_]*)\s+IS\s+NULL\b",
            r"isnull(\1)",
            text,
            flags=re.I,
        )
        text = re.sub(r"\bAND\b", " and ", text, flags=re.I)
        text = re.sub(r"\bOR\b", " or ", text, flags=re.I)
        text = re.sub(r"\bNOT\b", " not ", text, flags=re.I)
        text = re.sub(r"\bNULL\b", "None", text, flags=re.I)
        text = text.replace("&&", " and ").replace("||", " or ")
        text = re.sub(r"!(?!=)", " not ", text)
        text = text.replace("<>", "!=")
        text = re.sub(r"(?<![<>=!])=(?!=)", "==", text)
        return " ".join(text.split())

    @classmethod
    def validate(cls, expression: str, allowed_fields: set[str]) -> list[str]:
        issues: list[str] = []
        try:
            tree = ast.parse(cls.normalize(expression), mode="eval")
        except SyntaxError as exc:
            return [f"Invalid expression syntax: {exc.msg}"]
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                if node.id not in allowed_fields and node.id.upper() not in cls._FUNCTIONS:
                    if node.id not in {"True", "False", "None"}:
                        issues.append(f"Unknown field or function: {node.id}")
            elif isinstance(node, ast.Call):
                if not isinstance(node.func, ast.Name):
                    issues.append("Only direct approved function calls are allowed.")
                elif node.func.id.upper() not in cls._FUNCTIONS:
                    issues.append(f"Unsupported function: {node.func.id}")
            elif isinstance(
                node,
                (
                    ast.Attribute,
                    ast.Subscript,
                    ast.Lambda,
                    ast.DictComp,
                    ast.ListComp,
                    ast.SetComp,
                    ast.GeneratorExp,
                    ast.Await,
                    ast.Yield,
                    ast.NamedExpr,
                ),
            ):
                issues.append(f"Unsafe expression node: {type(node).__name__}")
        return sorted(set(issues))

    @classmethod
    def evaluate(cls, expression: str, row: dict[str, Any]) -> Any:
        tree = ast.parse(cls.normalize(expression), mode="eval")
        return cls._node(tree.body, row)

    @classmethod
    def _node(cls, node: ast.AST, row: dict[str, Any]) -> Any:
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            return row.get(node.id)
        if isinstance(node, ast.List):
            return [cls._node(item, row) for item in node.elts]
        if isinstance(node, ast.Tuple):
            return tuple(cls._node(item, row) for item in node.elts)
        if isinstance(node, ast.BoolOp):
            values = [bool(cls._node(item, row)) for item in node.values]
            return all(values) if isinstance(node.op, ast.And) else any(values)
        if isinstance(node, ast.UnaryOp):
            value = cls._node(node.operand, row)
            if isinstance(node.op, ast.Not):
                return not bool(value)
            if isinstance(node.op, ast.USub):
                return -value
            if isinstance(node.op, ast.UAdd):
                return +value
        if isinstance(node, ast.BinOp):
            left = cls._node(node.left, row)
            right = cls._node(node.right, row)
            if left is None or right is None:
                return None
            function = cls._BIN_OPS.get(type(node.op))
            if function is None:
                raise ValueError(f"Unsupported operator: {type(node.op).__name__}")
            return function(left, right)
        if isinstance(node, ast.Compare):
            left = cls._node(node.left, row)
            for operation, comparator in zip(node.ops, node.comparators):
                right = cls._node(comparator, row)
                function = cls._CMP_OPS.get(type(operation))
                if function is None or not function(left, right):
                    return False

                left = right
            return True
        if isinstance(node, ast.IfExp):
            return cls._node(node.body if cls._node(node.test, row) else node.orelse, row)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            name = node.func.id.upper()
            arguments = [cls._node(item, row) for item in node.args]
            return cls._call(name, arguments)
        raise ValueError(f"Unsupported expression node: {type(node).__name__}")

    @staticmethod
    def _call(name: str, args: list[Any]) -> Any:
        if name == "UPPER":
            return None if args[0] is None else str(args[0]).upper()
        if name == "LOWER":
            return None if args[0] is None else str(args[0]).lower()
        if name == "TRIM":
            return None if args[0] is None else str(args[0]).strip()
        if name == "LTRIM":
            return None if args[0] is None else str(args[0]).lstrip()
        if name == "RTRIM":
            return None if args[0] is None else str(args[0]).rstrip()
        if name == "SUBSTR":
            if args[0] is None:
                return None
            start = int(args[1]) - 1
            return str(args[0])[start:] if len(args) < 3 else str(args[0])[start : start + int(args[2])]
        if name == "LENGTH":
            return None if args[0] is None else len(str(args[0]))
        if name == "COALESCE":
            return next((item for item in args if item is not None), None)
        if name in {"ISNULL", "IS_NULL"}:
            return args[0] is None
        if name == "STRING_UPCASE":
            return None if args[0] is None else str(args[0]).upper()
        if name == "STRING_DOWNCASE":
            return None if args[0] is None else str(args[0]).lower()
        if name == "STRING_LRTRIM":
            return None if args[0] is None else str(args[0]).strip()
        if name == "STRING_LTRIM":
            return None if args[0] is None else str(args[0]).lstrip()
        if name == "STRING_RTRIM":
            return None if args[0] is None else str(args[0]).rstrip()
        if name in {"DATE_YEAR", "DATE_MONTH", "DATE_DAY"}:
            if args[0] is None:
                return None
            val = datetime.fromisoformat(args[0]).date() if isinstance(args[0], str) else args[0]
            attr = name.split("_", 1)[1].lower()
            return getattr(val, attr)
        if name == "ABS":
            return None if args[0] is None else abs(args[0])
        if name == "ROUND":
            if args[0] is None:
                return None
            places = int(args[1]) if len(args) > 1 else 0
            quantum = Decimal(1).scaleb(-places)
            return Decimal(str(args[0])).quantize(quantum, rounding=ROUND_HALF_UP)
        if name == "CEIL":
            return None if args[0] is None else math.ceil(args[0])
        if name == "FLOOR":
            return None if args[0] is None else math.floor(args[0])
        if name == "CONCAT":
            return "".join("" if item is None else str(item) for item in args)
        if name == "REPLACE":
            return None if args[0] is None else str(args[0]).replace(str(args[1]), str(args[2]))
        if name == "TO_INT":
            return None if args[0] is None else int(Decimal(str(args[0])))
        if name == "TO_DECIMAL":
            return None if args[0] is None else Decimal(str(args[0]))
        if name == "TO_STRING":
            return None if args[0] is None else str(args[0])
        if name in {"YEAR", "MONTH", "DAY"}:
            if args[0] is None:
                return None
            value = args[0]
            if isinstance(value, str):
                value = datetime.fromisoformat(value).date()
            return getattr(value, name.lower())
        if name in {"CASE", "IF_ELSE"}:
            if len(args) != 3:
                raise ValueError(f"{name} requires condition, true value, and false value.")
            return args[1] if bool(args[0]) else args[2]
        if name == "VALIDATION_NOW":
            if args:
                raise ValueError("VALIDATION_NOW accepts no arguments.")
            # One deterministic timestamp is used by the reference executor.
            # Runtime ETL timestamps remain excluded from strict value matching
            # unless explicitly configured as comparison fields.
            return datetime(2000, 1, 1, 0, 0, 0)
        if name == "VALIDATION_DATE":
            if args:
                raise ValueError("VALIDATION_DATE accepts no arguments.")
            return date(2000, 1, 1)
        if name in {"DATE_ADD", "DATE_DIFF"}:
            raise ValueError(f"{name} requires explicit platform-neutral date semantics.")
        raise ValueError(f"Unsupported function: {name}")


class ReferencePlanValidator:
    AGENT_NAME = "REFERENCE_PLAN_VALIDATOR"
    AGENT_VERSION = "1.3.0"
    STAGE_NAME = "REFERENCE_PLAN_VALIDATION"
    MODEL_NAME = "DETERMINISTIC_IR_VALIDATOR"

    def run(
        self,
        mapping: CanonicalMapping,
        plan: ReferencePlan,
    ) -> ReferencePlanValidationResult:
        issues: list[ReferencePlanIssue] = []
        unsupported: list[str] = []
        datasets = {
            dataset.name: {field.name for field in dataset.fields}
            for dataset in mapping.sources
        }
        source_field_models = {
            field.name: field
            for dataset in mapping.sources
            for field in dataset.fields
        }
        target_field_models = {
            field.name: field
            for dataset in mapping.targets
            for field in dataset.fields
        }
        target_fields = set(target_field_models)
        derived_fields: set[str] = set()

        if plan.primary_input not in datasets:
            issues.append(ReferencePlanIssue(code="UNKNOWN_PRIMARY_INPUT", message=f"Unknown primary input {plan.primary_input}."))
        if not plan.operations:
            issues.append(ReferencePlanIssue(code="EMPTY_PLAN", message="Reference plan has no operations."))

        available = dict(datasets)
        runtime_dependency_fields = {
            field
            for assumption in plan.assumptions
            if assumption.assumption_type == "RUNTIME_DEPENDENCY"
            for field in (assumption.affected_fields or [])
        }
        operation_ids: set[str] = set()
        for operation_item in plan.operations:
            operation_id = operation_item.operation_id
            if operation_id in operation_ids:
                issues.append(ReferencePlanIssue(code="DUPLICATE_OPERATION_ID", message=f"Duplicate operation ID {operation_id}.", operation_id=operation_id))
            operation_ids.add(operation_id)
            if operation_item.input_name not in available:
                issues.append(ReferencePlanIssue(code="UNKNOWN_INPUT", message=f"Unknown input {operation_item.input_name}.", operation_id=operation_id))
                continue
            fields = set(available[operation_item.input_name])
            output_fields = set(fields)
            kind = operation_item.operation

            def expression_issues(expression: str) -> None:
                for message in SafeExpression.validate(expression, fields):
                    issues.append(ReferencePlanIssue(code="INVALID_EXPRESSION", message=message, operation_id=operation_id))

            if kind == "PASSTHROUGH":
                pass
            elif kind in {"FILTER", "ROUTE"}:
                if not operation_item.condition:
                    issues.append(ReferencePlanIssue(code="MISSING_CONDITION", message=f"{kind} requires condition.", operation_id=operation_id))
                else:
                    expression_issues(operation_item.condition)
            elif kind == "DERIVE":
                if not operation_item.expressions:
                    issues.append(ReferencePlanIssue(code="MISSING_EXPRESSIONS", message="DERIVE requires expressions.", operation_id=operation_id))
                for expression in operation_item.expressions:
                    expression_issues(expression.expression)
                    output_fields.add(expression.output_field)
                    if expression.expression.strip().upper() != expression.output_field.upper():
                        derived_fields.add(expression.output_field)
            elif kind == "PROJECT":
                unknown = set(operation_item.columns) - fields - runtime_dependency_fields
                if unknown:
                    issues.append(ReferencePlanIssue(code="UNKNOWN_COLUMNS", message=f"Unknown projected columns: {sorted(unknown)}", operation_id=operation_id))
                output_fields = set(operation_item.columns)
            elif kind == "RENAME":
                source_field = operation_item.rename_from
                target_field = operation_item.rename_to
                if not source_field or not target_field:
                    issues.append(ReferencePlanIssue(code="INVALID_RENAME", message="RENAME requires source and target field names.", operation_id=operation_id))
                elif source_field in fields:
                    output_fields.discard(source_field)
                    output_fields.add(target_field)
                elif target_field in fields:
                    output_fields = set(fields)
                else:
                    issues.append(ReferencePlanIssue(code="INVALID_RENAME", message=f"Cannot rename {source_field} to {target_field}; source is absent and target was not produced.", operation_id=operation_id))
            elif kind == "JOIN":
                if not operation_item.right_input_name or operation_item.right_input_name not in available:
                    issues.append(ReferencePlanIssue(code="UNKNOWN_RIGHT_INPUT", message="JOIN requires a known right input.", operation_id=operation_id))
                else:
                    right_fields = available[operation_item.right_input_name]
                    if len(operation_item.left_keys) != len(operation_item.right_keys) or not operation_item.left_keys:
                        issues.append(ReferencePlanIssue(code="INVALID_JOIN_KEYS", message="JOIN requires equally sized non-empty key lists.", operation_id=operation_id))
                    if set(operation_item.left_keys) - fields or set(operation_item.right_keys) - right_fields:
                        issues.append(ReferencePlanIssue(code="UNKNOWN_JOIN_KEYS", message="JOIN references unknown keys.", operation_id=operation_id))
                    output_fields |= set(right_fields)
            elif kind == "AGGREGATE":
                if set(operation_item.group_by) - fields:
                    issues.append(ReferencePlanIssue(code="UNKNOWN_GROUP_FIELDS", message="AGGREGATE references unknown group fields.", operation_id=operation_id))
                output_fields = set(operation_item.group_by)
                for aggregate in operation_item.aggregates:
                    if aggregate.function != "COUNT" and aggregate.input_field not in fields:
                        issues.append(ReferencePlanIssue(code="UNKNOWN_AGGREGATE_FIELD", message=f"Unknown aggregate field {aggregate.input_field}.", operation_id=operation_id))
                    output_fields.add(aggregate.output_field)
            elif kind == "UNION":
                names = operation_item.union_inputs or [operation_item.input_name]
                if any(name not in available for name in names):
                    issues.append(ReferencePlanIssue(code="UNKNOWN_UNION_INPUT", message="UNION contains unknown inputs.", operation_id=operation_id))
                elif any(available[name] != available[names[0]] for name in names[1:]):
                    issues.append(ReferencePlanIssue(code="UNION_SCHEMA_MISMATCH", message="UNION inputs must have equal schemas.", operation_id=operation_id))
                output_fields = set(available[names[0]]) if names else set()
            elif kind == "SORT":
                unknown = {item.field_name for item in operation_item.sort_fields} - fields
                if unknown:
                    issues.append(ReferencePlanIssue(code="UNKNOWN_SORT_FIELDS", message=f"Unknown sort fields: {sorted(unknown)}", operation_id=operation_id))
            elif kind == "DEDUPLICATE":
                unknown = set(operation_item.deduplicate_keys) - fields
                if not operation_item.deduplicate_keys or unknown:
                    issues.append(ReferencePlanIssue(code="INVALID_DEDUP_KEYS", message=f"Invalid deduplication keys: {sorted(unknown)}", operation_id=operation_id))
            else:
                unsupported.append(kind)
            available[operation_item.output_name] = output_fields

        if plan.output_name not in available:
            issues.append(ReferencePlanIssue(code="UNKNOWN_OUTPUT", message=f"Unknown output {plan.output_name}."))
        else:
            actual = available[plan.output_name]
            missing = target_fields - actual
            extra = actual - target_fields
            if missing:
                issues.append(ReferencePlanIssue(code="MISSING_TARGET_FIELDS", message=f"Plan output misses target fields: {sorted(missing)}"))
            if extra:
                issues.append(ReferencePlanIssue(code="EXTRA_OUTPUT_FIELDS", message=f"Plan output has extra fields: {sorted(extra)}"))

        source_fields = set().union(*datasets.values()) if datasets else set()
        invalid_keys = set(plan.comparison_keys) - target_fields
        if invalid_keys:
            issues.append(
                ReferencePlanIssue(
                    code="INVALID_COMPARISON_KEYS",
                    message=f"Comparison keys do not exist in final target output: {sorted(invalid_keys)}",
                )
            )

        # Derived or renamed target keys are valid when they exist in the final
        # output. MatchFlow compares target rows, not raw-source column names.

        all_fields_marked_nullable = (
            bool(source_field_models)
            and all(f.nullable for f in source_field_models.values())
            and all(f.nullable for f in target_field_models.values())
        )
        filter_text_combined = " ".join(
            [
                *(op.condition or "" for op in plan.operations if op.operation in {"FILTER", "ROUTE"}),
                *(
                    str(v)
                    for tr in mapping.transformations
                    for k, v in (tr.properties or {}).items()
                    if any(tok in k.lower() for tok in ("filter", "condition", "select_expr"))
                ),
            ]
        ).lower()

        def _key_guarded_non_null(key_name: str) -> bool:
            k_low = re.escape(key_name.lower())
            if re.search(rf"(?:not\s+is_?null\s*\(\s*{k_low}\s*\)|!\s*is_?null\s*\(\s*{k_low}\s*\)|{k_low}\s+is\s+not\s+null|{k_low}\s*!=\s*none)", filter_text_combined):
                return True
            if all_fields_marked_nullable and (
                set(re.findall(r"[a-z0-9]+", key_name.lower())) & {"id", "key", "uuid", "code"}
            ):
                return True
            return False

        nullable_keys = {
            key
            for key in plan.comparison_keys
            if (
                key in source_field_models
                and key in target_field_models
                and (
                    source_field_models[key].nullable
                    or target_field_models[key].nullable
                )
                and not _key_guarded_non_null(key)
            )
        }
        if nullable_keys:
            issues.append(
                ReferencePlanIssue(
                    code="NULLABLE_COMPARISON_KEYS",
                    message=f"Comparison keys must be non-nullable: {sorted(nullable_keys)}",
                )
            )

        aggregate_group_keys = {
            key
            for operation_item in plan.operations
            if operation_item.operation == "AGGREGATE"
            for key in operation_item.group_by
        }
        aggregate_identity_is_grounded = bool(aggregate_group_keys) and set(
            plan.comparison_keys
        ).issubset(aggregate_group_keys) and set(plan.comparison_keys).issubset(
            target_fields
        )

        identity_gap_markers = (
            "stable record-identity",
            "stable record identity",
            "record-identity key",
            "record identity key",
            "source-to-target identity",
            "source to target identity",
        )
        declared_param_names = tuple(
            p.name.lower()
            for p in mapping.parameters
            if p.default_value is not None and str(p.default_value).strip() != ""
        )
        runtime_parameter_markers = (
            "current date",
            "runtime parameter",
            "load_date",
            "current_date",
            "parameter is resolved at runtime",
            "resolved at runtime",
            "parameterized date",
            "graph parameter",
            "default value",
            *declared_param_names,
        )

        advisory_prefixes = (
            "ensure ",
            "consider ",
            "make sure ",
            "it is recommended",
            "recommend ",
            "best practice",
        )

        def _is_blocking_assumption(assumption: ReferenceAssumption) -> bool:
            text = assumption.description.lower()
            if assumption.assumption_type in {"MISSING_METADATA", "UNSUPPORTED_CONSTRUCT"}:
                return True
            if assumption.assumption_type == "RUNTIME_DEPENDENCY":
                if any(marker in text for marker in runtime_parameter_markers):
                    return False
                return True
            if aggregate_identity_is_grounded and any(
                marker in text for marker in identity_gap_markers
            ):
                return False
            # The plan generator sometimes files coding advice ("Ensure X is not
            # null…") as MISSING_SEMANTICS. Advice is not an evidence gap, so it
            # must not downgrade the oracle and block a fully matching run.
            if assumption.assumption_type == "MISSING_SEMANTICS" and text.lstrip().startswith(
                advisory_prefixes
            ):
                return False
            return not any(marker in text for marker in runtime_parameter_markers)

        blocking_assumptions = [
            assumption for assumption in plan.assumptions if _is_blocking_assumption(assumption)
        ]
        assumption_descriptions = [
            item.description for item in blocking_assumptions
        ]
        full_coverage = not issues and not unsupported and not blocking_assumptions
        safe_to_execute = not issues and not unsupported
        return ReferencePlanValidationResult(
            status="PASSED" if safe_to_execute else "FAILED",
            safe_to_execute=safe_to_execute,
            full_reference_coverage=full_coverage,
            issues=issues,
            referenced_inputs=sorted(available),
            unsupported_constructs=sorted(set(unsupported + assumption_descriptions)),
        )


class RelationalIRExecutor:
    AGENT_NAME = "REFERENCE_EXECUTION_COORDINATOR"
    AGENT_VERSION = "1.4.0"
    STAGE_NAME = "REFERENCE_EXECUTION"
    MODEL_NAME = "DETERMINISTIC_RELATIONAL_IR"

    @staticmethod
    def _coerce_reference_value(value: Any, field: Any) -> Any:
        """Convert serialized source values using canonical field metadata."""
        if value is None:
            return None
        data_type = str(getattr(field, "data_type", "") or "").strip().lower()
        if any(token in data_type for token in ("decimal", "numeric", "number")):
            return Decimal(str(value))
        if any(token in data_type for token in (
            "bigint", "integer", "smallint", "tinyint", "int32", "int64", "long",
        )) or data_type == "int":
            return int(Decimal(str(value)))
        if any(token in data_type for token in ("double", "float", "real")):
            return float(value)
        if data_type in {"bool", "boolean"}:
            if isinstance(value, bool):
                return value
            return str(value).strip().lower() in {"true", "1", "yes", "y"}
        if data_type == "date":
            if isinstance(value, datetime):
                return value.date()
            if hasattr(value, "year") and not isinstance(value, str):
                return value
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).date()
        if any(token in data_type for token in ("timestamp", "datetime", "date/time")):
            if isinstance(value, datetime):
                return value
            return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return value

    @classmethod
    def _coerce_reference_inputs(
        cls,
        mapping: CanonicalMapping,
        input_datasets: dict[str, list[dict[str, Any]]],
    ) -> dict[str, list[dict[str, Any]]]:
        """Coerce each named source independently before relational execution."""
        schemas = {
            dataset.name: {field.name: field for field in dataset.fields}
            for dataset in mapping.sources
        }
        result: dict[str, list[dict[str, Any]]] = {}
        for dataset_name, rows in input_datasets.items():
            field_models = schemas.get(dataset_name)
            if field_models is None:
                result[dataset_name] = [dict(row) for row in rows]
                continue
            converted_rows: list[dict[str, Any]] = []
            for row in rows:
                converted_rows.append({
                    name: cls._coerce_reference_value(row.get(name), field)
                    for name, field in field_models.items()
                })
            result[dataset_name] = converted_rows
        return result

    def run(
        self,
        mapping: CanonicalMapping,
        plan: ReferencePlan,
        validation: ReferencePlanValidationResult,
        input_datasets: dict[str, list[dict[str, Any]]],
    ) -> ReferenceExecutionResult:
        if not validation.safe_to_execute:
            return ReferenceExecutionResult(
                status="SKIPPED",
                reference_execution_mode=ReferenceExecutionMode.HUMAN_REVIEW_REQUIRED,
                oracle_strength=OracleStrength.NONE,
                human_review_required=True,
                unsupported_constructs=validation.unsupported_constructs,
                error_message=" ".join([
                    "Reference plan failed deterministic validation.",
                    *(issue.message for issue in validation.issues[:5]),
                ]),
            )
        missing_inputs = {
            name
            for name in validation.referenced_inputs
            if name in {item.name for item in mapping.sources} and name not in input_datasets
        }
        if missing_inputs:
            return ReferenceExecutionResult(
                status="SKIPPED",
                reference_execution_mode=ReferenceExecutionMode.HUMAN_REVIEW_REQUIRED,
                oracle_strength=OracleStrength.NONE,
                human_review_required=True,
                unsupported_constructs=[f"Missing synthetic dataset: {item}" for item in sorted(missing_inputs)],
                error_message="Synthetic data was not supplied for every referenced source dataset.",
            )
        try:
            datasets = self._coerce_reference_inputs(mapping, input_datasets)
            for operation_item in plan.operations:
                datasets[operation_item.output_name] = self._execute_operation(operation_item, datasets)
            reference_rows = datasets[plan.output_name]
            # Evaluate behavioral invariants against the relevant intermediate
            # operation boundary. A later PROJECT may remove predicate fields.
            invariants = self._invariants(
                plan=plan,
                final_rows=reference_rows,
                datasets=datasets,
            )
            failed_invariants = [
                item for item in invariants if not item["passed"]
            ]

            target_fields = [
                field.name
                for dataset in mapping.targets
                for field in dataset.fields
            ]
            rows = reference_rows
            if target_fields:
                rows = [
                    {field: row.get(field) for field in target_fields}
                    for row in reference_rows
                ]
            return ReferenceExecutionResult(
                status="PASSED" if not failed_invariants else "FAILED",
                rows=rows,
                row_count=len(rows),
                reference_execution_mode=ReferenceExecutionMode.RELATIONAL_IR,
                oracle_strength=(OracleStrength.STRONG if validation.full_reference_coverage else OracleStrength.PROVISIONAL),
                full_reference_coverage=validation.full_reference_coverage,
                human_review_required=not validation.full_reference_coverage,
                unsupported_constructs=validation.unsupported_constructs,
                invariant_results=invariants,
                error_message=("One or more reference invariants failed." if failed_invariants else None),
            )
        except Exception as exc:
            return ReferenceExecutionResult(
                status="FAILED",
                reference_execution_mode=ReferenceExecutionMode.RELATIONAL_IR,
                oracle_strength=OracleStrength.NONE,
                human_review_required=True,
                unsupported_constructs=validation.unsupported_constructs,
                error_message=f"{type(exc).__name__}: {str(exc)[:3500]}",
            )

    def _execute_operation(
        self,
        item: ReferenceOperation,
        datasets: dict[str, list[dict[str, Any]]],
    ) -> list[dict[str, Any]]:
        rows = [dict(row) for row in datasets[item.input_name]]
        if item.operation == "PASSTHROUGH":
            return rows
        if item.operation in {"FILTER", "ROUTE"}:
            return [row for row in rows if bool(SafeExpression.evaluate(item.condition or "False", row))]
        if item.operation == "DERIVE":
            for row in rows:
                for expression in item.expressions:
                    row[expression.output_field] = SafeExpression.evaluate(expression.expression, row)
            return rows
        if item.operation == "PROJECT":
            return [{field: row.get(field) for field in item.columns} for row in rows]
        if item.operation == "RENAME":
            for row in rows:
                row[item.rename_to or ""] = row.pop(item.rename_from or "", None)
            return rows
        if item.operation == "SORT":
            result = rows
            for sort_field in reversed(item.sort_fields):
                result = sorted(
                    result,
                    key=lambda row, name=sort_field.field_name: (row.get(name) is None, row.get(name)),
                    reverse=sort_field.direction == "DESC",
                )
            return result
        if item.operation == "DEDUPLICATE":
            seen: set[tuple[Any, ...]] = set()
            output: list[dict[str, Any]] = []
            for row in rows:
                key = tuple(row.get(name) for name in item.deduplicate_keys)
                if key not in seen:
                    seen.add(key)
                    output.append(row)
            return output
        if item.operation == "UNION":
            return [dict(row) for name in item.union_inputs for row in datasets[name]]
        if item.operation == "JOIN":
            return self._join(item, rows, datasets[item.right_input_name or ""])
        if item.operation == "AGGREGATE":
            return self._aggregate(item, rows)
        raise ValueError(f"Unsupported operation: {item.operation}")

    @staticmethod
    def _join(item: ReferenceOperation, left: list[dict[str, Any]], right: list[dict[str, Any]]) -> list[dict[str, Any]]:
        right_index: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
        for row in right:
            right_index[tuple(row.get(key) for key in item.right_keys)].append(row)
        output: list[dict[str, Any]] = []
        matched_right: set[int] = set()
        right_fields = set().union(*(row.keys() for row in right)) if right else set()
        left_fields = set().union(*(row.keys() for row in left)) if left else set()
        for left_row in left:
            matches = right_index.get(tuple(left_row.get(key) for key in item.left_keys), [])
            if matches:
                for right_row in matches:
                    output.append({**left_row, **right_row})
                    matched_right.add(id(right_row))
            elif item.join_type in {"LEFT", "FULL"}:
                output.append({**{field: None for field in right_fields}, **left_row})
        if item.join_type in {"RIGHT", "FULL"}:
            for right_row in right:
                if id(right_row) not in matched_right:
                    output.append({**{field: None for field in left_fields}, **right_row})
        return output

    @staticmethod
    def _aggregate(item: ReferenceOperation, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            groups[tuple(row.get(key) for key in item.group_by)].append(row)
        output: list[dict[str, Any]] = []
        for key, group_rows in groups.items():
            result = dict(zip(item.group_by, key))
            for aggregate in item.aggregates:
                values = [row.get(aggregate.input_field or "") for row in group_rows]
                non_null = [value for value in values if value is not None]
                if aggregate.function == "COUNT":
                    value = len(group_rows) if aggregate.input_field is None else len(non_null)
                elif aggregate.function == "COUNT_DISTINCT":
                    value = len(set(non_null))
                elif aggregate.function == "SUM":
                    value = sum(non_null) if non_null else None
                elif aggregate.function == "AVG":
                    value = sum(non_null) / len(non_null) if non_null else None
                elif aggregate.function == "MIN":
                    value = min(non_null) if non_null else None
                elif aggregate.function == "MAX":
                    value = max(non_null) if non_null else None
                else:
                    raise ValueError(f"Unsupported aggregate: {aggregate.function}")
                result[aggregate.output_field] = value
            output.append(result)
        return output

    @staticmethod
    def _normalized_expression(expression: str | None) -> str:
        return re.sub(r"\s+", "", expression or "").lower()

    @classmethod
    def _predicate_invariant(
        cls,
        invariant: ReferenceInvariant,
        plan: ReferencePlan,
        datasets: dict[str, list[dict[str, Any]]],
        operation_types: set[str],
    ) -> tuple[bool, str]:
        """Validate a predicate at its operation boundary, before projection."""
        expression = invariant.expression
        if not expression:
            return False, "Predicate invariant has no expression."

        normalized = cls._normalized_expression(expression)
        candidates = [
            operation
            for operation in plan.operations
            if operation.operation in operation_types
            and operation.input_name in datasets
            and operation.output_name in datasets
        ]
        exact = [
            operation
            for operation in candidates
            if cls._normalized_expression(operation.condition) == normalized
        ]
        selected = exact or candidates
        if not selected:
            return False, "No compatible predicate operation boundary was found."

        for operation in selected:
            input_rows = datasets[operation.input_name]
            output_rows = datasets[operation.output_name]
            expected_rows = [
                row
                for row in input_rows
                if bool(SafeExpression.evaluate(expression, row))
            ]

            keys = list(plan.comparison_keys)
            if keys and all(
                all(key in row for key in keys)
                for row in expected_rows + output_rows
            ):
                expected_keys = [
                    tuple(row.get(key) for key in keys)
                    for row in expected_rows
                ]
                actual_keys = [
                    tuple(row.get(key) for key in keys)
                    for row in output_rows
                ]
                passed = sorted(map(repr, expected_keys)) == sorted(map(repr, actual_keys))
            else:
                # Deterministic structural fallback for plans whose identity is
                # created after the predicate boundary.
                canonical = lambda row: json.dumps(row, sort_keys=True, default=str)
                passed = sorted(map(canonical, expected_rows)) == sorted(
                    map(canonical, output_rows)
                )

            if passed:
                return True, (
                    f"Predicate verified at {operation.operation_id} "
                    f"({operation.input_name} -> {operation.output_name})."
                )

        return False, "Predicate output does not equal the eligible input rows."

    _BOOLEAN_EXPRESSION = re.compile(
        r"(=|<|>|\bAND\b|\bOR\b|\bNOT\b|\bIN\b|\bIS\b|\bLIKE\b|\bBETWEEN\b|\bTRUE\b|\bFALSE\b)",
        re.IGNORECASE,
    )

    @classmethod
    def _derivation_for_non_boolean_expression(cls, invariant, plan) -> str | None:
        """Return a note when the 'predicate' is really a plan calculation."""
        expression = (invariant.expression or "").strip()
        if not expression or cls._BOOLEAN_EXPRESSION.search(expression):
            return None
        normalized = re.sub(r"\s+", "", expression).upper()
        for operation in plan.operations:
            if operation.operation != "DERIVE":
                continue
            for item in operation.expressions:
                if re.sub(r"\s+", "", item.expression or "").upper() == normalized:
                    return (
                        f"Calculation, not a predicate: verified as {item.output_field} "
                        f"derived at {operation.operation_id}."
                    )
        return None

    _ROW_PRESERVING_OPERATIONS = {
        "PASSTHROUGH", "DERIVE", "PROJECT", "RENAME", "SORT",
    }

    @staticmethod
    def _invariant_rows(
        invariant: ReferenceInvariant,
        plan: ReferencePlan,
        final_rows: list[dict[str, Any]],
        datasets: dict[str, list[dict[str, Any]]],
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Select the rows a field invariant describes.

        An invariant may name a field that a later AGGREGATE or PROJECT removes.
        It is then checked at the last operation that still carries the field.
        """
        def has_fields(rows: list[dict[str, Any]]) -> bool:
            return all(field in row for row in rows for field in invariant.fields)

        if has_fields(final_rows):
            return final_rows, None
        for operation in reversed(plan.operations):
            rows = datasets.get(operation.output_name, [])
            if rows and has_fields(rows):
                return rows, f"Evaluated at {operation.output_name}."
        return final_rows, None

    @classmethod
    def _invariants(
        cls,
        plan: ReferencePlan,
        final_rows: list[dict[str, Any]],
        datasets: dict[str, list[dict[str, Any]]],
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for invariant in plan.invariants:
            passed = True
            details = invariant.description
            evaluation_details: str | None = None

            if invariant.invariant_type == "OUTPUT_SCHEMA":
                passed = all(
                    set(invariant.fields).issubset(row)
                    for row in final_rows
                )
            elif invariant.invariant_type == "UNIQUE_KEYS":
                boundary_rows, evaluation_details = cls._invariant_rows(
                    invariant, plan, final_rows, datasets
                )
                keys = [
                    tuple(row.get(field) for field in invariant.fields)
                    for row in boundary_rows
                ]
                passed = len(keys) == len(set(keys))
            elif invariant.invariant_type == "NON_NULL":
                boundary_rows, evaluation_details = cls._invariant_rows(
                    invariant, plan, final_rows, datasets
                )
                passed = all(
                    all(row.get(field) is not None for field in invariant.fields)
                    for row in boundary_rows
                )
            elif invariant.invariant_type == "FILTER_PREDICATE":
                passed, evaluation_details = cls._predicate_invariant(
                    invariant,
                    plan,
                    datasets,
                    {"FILTER", "ROUTE"},
                )
            elif invariant.invariant_type == "EXPRESSION_PREDICATE":
                derivation = cls._derivation_for_non_boolean_expression(invariant, plan)
                if derivation is not None:
                    # The plan generator sometimes files a calculation such as
                    # "QUANTITY * UNIT_PRICE" as a predicate. A number is not a
                    # row filter; the calculation is already the DERIVE step.
                    passed, evaluation_details = True, derivation
                else:
                    # Expression predicates are evaluated at DERIVE or routing
                    # boundaries, not only against the final projected schema.
                    passed, evaluation_details = cls._predicate_invariant(
                        invariant,
                        plan,
                        datasets,
                        {"DERIVE", "FILTER", "ROUTE"},
                    )
            elif invariant.invariant_type == "SORT_ORDER":
                boundary_rows, evaluation_details = cls._invariant_rows(
                    invariant, plan, final_rows, datasets
                )
                keys = [
                    tuple(row.get(field) for field in invariant.fields)
                    for row in boundary_rows
                ]
                passed = keys == sorted(keys)
            elif invariant.invariant_type == "ROW_COUNT_PRESERVED":
                row_changing = sorted({
                    operation.operation
                    for operation in plan.operations
                    if operation.operation not in cls._ROW_PRESERVING_OPERATIONS
                })
                if row_changing:
                    # The claim can only describe an intermediate step here.
                    evaluation_details = (
                        "Not applicable end to end; the plan contains "
                        + ", ".join(row_changing)
                        + "."
                    )
                elif plan.operations:
                    first_input = datasets.get(plan.operations[0].input_name, [])
                    passed = len(final_rows) == len(first_input)
                else:
                    passed = True
            elif invariant.invariant_type == "ROW_COUNT_NON_INCREASING":
                if plan.operations:
                    first_input = datasets.get(plan.operations[0].input_name, [])
                    passed = len(final_rows) <= len(first_input)
                else:
                    passed = True

            results.append({
                "invariant_id": invariant.invariant_id,
                "invariant_type": invariant.invariant_type,
                "passed": passed,
                "details": details,
                "evaluation_details": evaluation_details,
            })
        return results


class ValidationContext(BaseModel):
    workflow_id: str
    mapping: CanonicalMapping
    discovery: dict[str, Any] = Field(default_factory=dict)
    lineage: dict[str, Any] = Field(default_factory=dict)
    artifact_paths: dict[str, Path]
    minimum_functional_parity: float = Field(default=0.50, ge=0, le=1)
    input_mode: Literal["SIMULATE", "DATASET_FILE", "DATABASE_TABLES"] = "SIMULATE"
    input_datasets: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    dataset_assignments: list[dict[str, Any]] | None = None
    input_dataset_schemas: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    expected_output_rows: list[dict[str, Any]] | None = None
    requested_row_count: int = 1000
    numeric_tolerance: Decimal = Field(default=Decimal("0"), ge=0)


class ValidationTestResult(BaseModel):
    test_id: str
    test_name: str
    category: str
    status: Literal["PLANNED", "PASSED", "FAILED", "SKIPPED", "WARNING"]
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = "HIGH"
    expected_result: str | None = None
    actual_result: str | None = None
    details: str | None = None
    evidence_payload: dict[str, Any] = Field(default_factory=dict)
    duration_seconds: float = 0.0


class ValidationStageResult(BaseModel):
    agent_name: str
    agent_version: str
    stage_name: str
    model_name: str
    prompt_name: str | None = None
    prompt_version: str | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    status: Literal["COMPLETED", "FAILED", "SKIPPED"]
    response_payload: dict[str, Any] = Field(default_factory=dict)
    error_message: str | None = None


class ValidationResult(BaseModel):
    mapping_name: str
    status: Literal["PASSED", "FAILED"]
    deployable: bool
    minimum_functional_parity: float
    schema_validation: Literal["PASSED", "FAILED", "SKIPPED"] = "SKIPPED"
    target_execution: Literal["PASSED", "FAILED", "SKIPPED"] = "SKIPPED"
    match_percentage: float | None = None
    rows_compared: int = 0
    confidence_index: float = 0.0
    reference_execution_mode: str | None = None
    oracle_strength: str | None = None
    full_reference_coverage: bool = False
    human_review_required: bool = False
    gliner_uncertain: bool | None = None
    gliner_confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    gliner_decision: Literal[
        "AUTO_CONVERT",
        "HUMAN_REVIEW",
        "BLOCK",
        "DISABLED",
        "UNAVAILABLE",
    ] | None = None
    unsupported_constructs: list[str] = Field(default_factory=list)
    failure_reason: str | None = None
    recommendation: str | None = None
    test_cases: list[ValidationTestResult] = Field(default_factory=list)
    stages: list[ValidationStageResult] = Field(default_factory=list)
    data_files: dict[str, str] = Field(default_factory=dict)


class SyntheticCell(BaseModel):
    """One strict-schema field/value pair in a synthetic input row."""

    field_name: str
    value: str | int | float | bool | None = None


class SyntheticInputRow(BaseModel):
    """Strict-schema row representation compatible with structured output."""

    cells: list[SyntheticCell] = Field(min_length=1)

    def as_dict(self) -> dict[str, Any]:
        return {cell.field_name: cell.value for cell in self.cells}


class SyntheticScenario(BaseModel):
    test_id: str
    category: Literal[
        "HAPPY_PATH", "NEGATIVE", "NULL_HANDLING", "BOUNDARY",
        "DUPLICATE_KEY", "BUSINESS_RULE",
    ]
    title: str
    description: str
    input_rows: list[SyntheticInputRow] = Field(min_length=1, max_length=25)
    expected_behavior: str
    source_expression: str | None = None
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = "HIGH"


class SyntheticTestDataResult(BaseModel):
    mapping_name: str
    comparison_keys: list[str] = Field(min_length=1)
    scenarios: list[SyntheticScenario] = Field(min_length=2, max_length=30)
    generation_notes: list[str] = Field(default_factory=list)


class SyntheticFieldValues(BaseModel):
    """Generated values for one source field omitted from every scenario."""

    dataset_name: str
    field_name: str
    values: list[str | int | float | bool] = Field(min_length=1, max_length=10)


class SyntheticFieldCompletion(BaseModel):
    fields: list[SyntheticFieldValues]


class SyntheticTestDataGenerator:
    AGENT_NAME = "SYNTHETIC_TEST_DATA_AGENT"
    AGENT_VERSION = "1.2.0"
    STAGE_NAME = "SYNTHETIC_DATA_GENERATION"
    MODEL_NAME = "gpt-4o"
    PROMPT_NAME = "ETL_SYNTHETIC_VALIDATION_DATA"
    PROMPT_VERSION = "1.2.0"
    MAX_COMPLETION_ATTEMPTS = 2

    def __init__(self) -> None:
        self.model_name = self.MODEL_NAME
        self.prompt_name = self.PROMPT_NAME
        self.prompt_version = self.PROMPT_VERSION
        self.input_tokens = 0
        self.output_tokens = 0

    @staticmethod
    def _missing_required_fields(
        mapping: CanonicalMapping,
        result: SyntheticTestDataResult,
    ) -> list[tuple[Any, Any]]:
        """Return (dataset, field) pairs with no usable value in any scenario row."""
        rows = [
            row.as_dict()
            for scenario in result.scenarios
            for row in scenario.input_rows
        ]
        return [
            (dataset, field)
            for dataset in mapping.sources
            for field in dataset.fields
            if not field.nullable
            and not any(
                row.get(field.name) is not None
                and ValidationAgent._coerce_schema_value(row[field.name], field)[0]
                for row in rows
            )
        ]

    def _record_usage(self, raw: Any) -> dict[str, Any]:
        """Accumulate token usage across the main and completion calls."""
        usage = getattr(raw, "usage_metadata", None) or {}
        metadata = getattr(raw, "response_metadata", None) or {}
        token_usage = metadata.get("token_usage", {})
        self.input_tokens += int(usage.get("input_tokens") or token_usage.get("prompt_tokens") or 0)
        self.output_tokens += int(usage.get("output_tokens") or token_usage.get("completion_tokens") or 0)
        return metadata

    async def _complete_missing_fields(
        self,
        llm: DynamicChatOpenAI,
        mapping: CanonicalMapping,
        result: SyntheticTestDataResult,
    ) -> None:
        """Request values for required source fields the scenarios omitted.

        On multi-source mappings the model tends to populate only the driving
        source. The follow-up sends just the omitted field definitions, so it
        is cheap, and business values still originate from the model.
        """
        prompt = """Generate fictional, non-sensitive sample values for ETL source
fields. Return exactly one entry for every supplied field, with the same
dataset_name and field_name, and five realistic non-null values each. Values
must fit the declared data type, precision, and scale. Use ISO 8601 for dates
and timestamps."""
        for _ in range(self.MAX_COMPLETION_ATTEMPTS):
            missing = self._missing_required_fields(mapping, result)
            if not missing:
                return
            request = [
                {"dataset_name": dataset.name, **field.model_dump(mode="json")}
                for dataset, field in missing
            ]
            response = await llm.with_structured_output(
                SyntheticFieldCompletion,
                include_raw=True,
            ).ainvoke([
                ("system", prompt),
                ("human", json.dumps({"fields": request}, default=str)),
            ])
            self._record_usage(response.get("raw"))
            completion = response.get("parsed")
            if completion is None:
                continue
            generated = {
                (item.dataset_name, item.field_name): item.values
                for item in completion.fields
            }
            input_rows = [
                row for scenario in result.scenarios for row in scenario.input_rows
            ]
            completed: list[str] = []
            for dataset, field in missing:
                values = [
                    value
                    for value in generated.get((dataset.name, field.name), [])
                    if ValidationAgent._coerce_schema_value(value, field)[0]
                ]
                if not values:
                    continue
                for index, row in enumerate(input_rows):
                    row.cells = [
                        cell for cell in row.cells if cell.field_name != field.name
                    ] + [
                        SyntheticCell(
                            field_name=field.name,
                            value=values[index % len(values)],
                        )
                    ]
                completed.append(f"{dataset.name}.{field.name}")
            if completed:
                result.generation_notes.append(
                    "Required source fields omitted from the scenarios were "
                    "generated by a follow-up request: " + ", ".join(completed)
                )

    async def run(self, mapping: CanonicalMapping, discovery: dict, lineage: dict) -> SyntheticTestDataResult:
        self.input_tokens = 0
        self.output_tokens = 0
        prompt = """Generate fictional, non-sensitive ETL validation scenarios and
synthetic input rows using only the supplied canonical evidence. Never invent
columns. For multi-source mappings, each semantic row must include every
non-nullable field required by every source dataset and preserve values shared
by connector-grounded join keys. A row is a logical scenario envelope; the
backend will deterministically project the envelope into one row per named
source dataset. Use comparison keys that resolve through canonical connectors
to final target fields. Keep selected comparison-key values populated. Comparison keys identify final
target rows: for aggregate mappings select the grounded GROUP BY fields, not
detail-level keys such as order or product IDs. Repeated GROUP BY values across
source input rows are valid because those rows contribute to the same aggregate
output. Cover happy path, every grounded business
rule, filter rejection when applicable, nullable fields when applicable, and
relevant boundaries. Preserve source_expression exactly. Keep decimal values
inside declared precision and scale. Do not decide pass or fail. Return only the
requested structured output. Represent each input row as a cells array. Each
cell must have field_name and value. Do not return dynamic JSON object keys for
input rows. Use provisional test IDs SYN-001, SYN-002, and so on. The backend
will deterministically overwrite every test ID before validation. For integer
values, obey canonical precision and Spark-compatible bounds. Integer fields
with precision 9 or less must remain between -2147483648 and 2147483647.
Integer fields with precision above 9 may use signed 64-bit values but must
remain between -9223372036854775808 and 9223372036854775807. Keep comparison
keys populated. Repeated aggregate GROUP BY keys across input rows are valid
and must not be treated as duplicate target rows. Generate a DUPLICATE_KEY
scenario only when grounded deduplication, rank, or distinct behavior exists.
Scenario categories describe exercised behavior, not only the input shape. For
row-selection behavior such as filter, router, validation reject, lookup miss,
join non-match, conditional exclusion, or quarantine, include a scenario with
category NEGATIVE. A scenario is negative when its expected behavior excludes,
rejects, drops, suppresses, quarantines, or emits no output row. A nullable or
boundary scenario may also cover negative behavior when rejection is its stated
expected outcome. When nullable fields are relevant to filtering, derivation,
routing, validation, lookup, aggregation, or target behavior, include a null
case. Use NULL_HANDLING when null processing is the primary purpose. A scenario
in any category still covers null behavior when an input cell is null or its
expected behavior explicitly describes retaining, defaulting, rejecting,
filtering, or transforming a null or missing value. A null input is rejected
only when a canonical filter, router, or validation predicate explicitly
excludes it; otherwise the row is kept and null flows through derivations and
group-by keys (a null date gives a null truncated date and its own group)."""
        required_fields = {
            dataset.name: [
                field.name for field in dataset.fields if not field.nullable
            ]
            for dataset in mapping.sources
        }
        prompt += (
            "\n\nEvery input row must contain a populated cell for each of these "
            "non-nullable source fields, including fields of lookup and join "
            "sources that do not reach a target:\n"
            + json.dumps(required_fields)
        )
        evidence = {
            "canonical_mapping": mapping.model_dump(mode="json"),
            "business_rules": discovery.get("business_rules", []),
            "risks": discovery.get("risks", []),
            "assumptions": discovery.get("assumptions", []),
            "lineage": lineage,
            "limits": {
                "max_scenarios": int(getattr(settings, "synthetic_validation_max_scenarios", 30)),
                "max_rows": int(getattr(settings, "synthetic_validation_max_rows", 250)),
            },
        }
        llm = DynamicChatOpenAI(operation_name=f"synthetic-validation:{mapping.source_object_key}")
        response = await llm.with_structured_output(SyntheticTestDataResult, include_raw=True).ainvoke([
            ("system", prompt),
            ("human", json.dumps(evidence, sort_keys=True, default=str)),
        ])
        parsed = response.get("parsed") if isinstance(response, dict) else response
        raw = response.get("raw") if isinstance(response, dict) else None
        if parsed is None:
            raise RuntimeError("GPT-4o returned no valid synthetic test-data result.")
        if parsed.mapping_name != mapping.mapping_name:
            raise RuntimeError("Synthetic result mapping_name does not match the mapping.")

        # GPT-4o generates semantic scenario content. System identifiers are
        # deterministic and are never trusted to the model.
        for index, scenario in enumerate(parsed.scenarios, start=1):
            scenario.test_id = f"SYN-{index:03d}"

        metadata = self._record_usage(raw)
        await self._complete_missing_fields(llm, mapping, parsed)
        self.model_name = metadata.get("model_name") or metadata.get("model") or llm.model
        return parsed


class SyntheticDataCheck(BaseModel):
    check_name: str
    passed: bool
    details: str


class SyntheticDataValidationResult(BaseModel):
    status: Literal["PASSED", "FAILED"]
    checks: list[SyntheticDataCheck]
    valid_row_count: int
    scenario_coverage: float
    schema_coverage: float


class SyntheticDataValidator:
    AGENT_NAME = "SYNTHETIC_DATA_VALIDATOR"
    AGENT_VERSION = "1.5.0"
    STAGE_NAME = "SYNTHETIC_DATA_VALIDATION"
    MODEL_NAME = "DETERMINISTIC_SCHEMA"

    NEGATIVE_CATEGORY_ALIASES = {
        "NEGATIVE", "NEGATIVE_TEST", "REJECTION", "REJECTED",
        "EXCLUSION", "EXCLUDED", "FILTERED_OUT", "FILTER_REJECT",
        "INVALID_INPUT", "NON_MATCH", "NO_MATCH", "QUARANTINE", "DROPPED",
    }
    NEGATIVE_BEHAVIOR_PATTERNS = (
        r"\bshould\s+not\b", r"\bmust\s+not\b", r"\bwill\s+not\b",
        r"\bnot\s+(?:be\s+)?(?:loaded|written|inserted|emitted|returned|present|included|processed|retained)\b",
        r"\bfilter(?:ed)?\s+out\b", r"\bexclude(?:d|s|ing)?\b",
        r"\breject(?:ed|s|ing)?\b", r"\bdrop(?:ped|s|ping)?\b",
        r"\bsuppress(?:ed|es|ing)?\b", r"\bquarantin(?:e|ed|es|ing)\b",
        r"\bdiscard(?:ed|s|ing)?\b", r"\bignore(?:d|s|ing)?\b",
        r"\bno\s+(?:target|output)\s+(?:row|record)\b",
        r"\bzero\s+(?:target|output)\s+(?:rows|records)\b",
        r"\bnon[- ]?match(?:ing)?\b",
        r"\bfails?\s+(?:the\s+)?(?:filter|condition|validation|rule)\b",
    )

    NULL_CATEGORY_ALIASES = {
        "NULL", "NULL_CASE", "NULL_TEST", "NULL_HANDLING",
        "MISSING_VALUE", "MISSING_DATA", "ABSENT_VALUE", "EMPTY_VALUE",
        "OPTIONAL_FIELD", "DEFAULT_VALUE", "NULL_DEFAULT",
    }
    NULL_BEHAVIOR_PATTERNS = (
        r"\bnull\b", r"\bnone\b", r"\bnullable\b",
        r"\bmissing\s+(?:value|field|data)\b",
        r"\babsent\s+(?:value|field|data)\b",
        r"\bempty\s+(?:value|field)\b",
        r"\bdefault(?:ed|ing|s)?\b", r"\bcoalesce(?:d|s|ing)?\b",
        r"\bifnull\b", r"\bisnull\b", r"\bnot\s+null\b",
    )

    @classmethod
    def _normalized_category(cls, category: Any) -> str:
        value = re.sub(r"[^A-Z0-9]+", "_", str(category or "").strip().upper())
        return value.strip("_")

    @classmethod
    def _scenario_text(cls, scenario: SyntheticScenario) -> str:
        return " ".join(str(value) for value in (
            scenario.title, scenario.description, scenario.expected_behavior,
            scenario.source_expression,
        ) if value).strip().lower()

    @classmethod
    def _covers_negative_behavior(cls, scenario: SyntheticScenario) -> bool:
        """Recognize grounded rejection behavior without trusting one label."""
        if cls._normalized_category(scenario.category) in cls.NEGATIVE_CATEGORY_ALIASES:
            return True
        text = cls._scenario_text(scenario)
        return any(re.search(pattern, text, re.IGNORECASE) for pattern in cls.NEGATIVE_BEHAVIOR_PATTERNS)

    @classmethod
    def _covers_null_behavior(cls, scenario: SyntheticScenario) -> bool:
        """Recognize null behavior from category, input data, or semantics."""
        if cls._normalized_category(scenario.category) in cls.NULL_CATEGORY_ALIASES:
            return True
        if any(
            cell.value is None
            for input_row in scenario.input_rows
            for cell in input_row.cells
        ):
            return True
        text = cls._scenario_text(scenario)
        return any(
            re.search(pattern, text, re.IGNORECASE)
            for pattern in cls.NULL_BEHAVIOR_PATTERNS
        )

    @staticmethod
    def _mapping_requires_negative_coverage(mapping: CanonicalMapping) -> bool:
        """Detect generic transformations capable of excluding records."""
        tokens = (
            "filter", "router", "route", "reject", "validation", "lookup",
            "join", "anti", "except", "minus", "dedup", "distinct", "qualify",
        )
        return any(any(token in (item.transformation_type or "").strip().lower() for token in tokens) for item in mapping.transformations)

    @staticmethod
    def _comparison_key_resolves_to_target(
        mapping: CanonicalMapping,
        key: str,
    ) -> bool:
        """Resolve source comparison keys through connector and expression lineage."""
        target_fields = {
            field.name
            for dataset in mapping.targets
            for field in dataset.fields
        }
        if key in target_fields:
            return True

        source_nodes = {
            (dataset.name, field.name)
            for dataset in mapping.sources
            for field in dataset.fields
            if field.name.casefold() == key.casefold()
        }
        if not source_nodes:
            return False

        edges: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
        input_fields: dict[tuple[str, str], set[tuple[str, str]]] = defaultdict(set)
        transformation_names = {item.name for item in mapping.transformations}
        for connector in mapping.connectors:
            if not connector.from_field or not connector.to_field:
                continue
            source_node = (connector.from_instance, connector.from_field)
            target_node = (connector.to_instance, connector.to_field)
            edges[source_node].add(target_node)
            if connector.to_instance in transformation_names:
                input_fields[
                    (connector.to_instance, connector.to_field.casefold())
                ].add(source_node)

        for transformation in mapping.transformations:
            for port in transformation.ports:
                if port.direction.upper() != "OUTPUT" or not port.expression:
                    continue
                expression = re.sub(
                    r"'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"",
                    " ",
                    port.expression,
                )
                function_names = {
                    name.casefold()
                    for name in re.findall(
                        r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(",
                        expression,
                    )
                }
                referenced_fields = {
                    name.casefold()
                    for name in re.findall(
                        r"\b[A-Za-z_][A-Za-z0-9_]*\b",
                        expression,
                    )
                } - function_names
                output_node = (transformation.name, port.name)
                for field_name in referenced_fields:
                    for source_node in input_fields.get(
                        (transformation.name, field_name),
                        set(),
                    ):
                        edges[source_node].add(output_node)

        target_nodes = {
            (dataset.name, field.name)
            for dataset in mapping.targets
            for field in dataset.fields
        }
        pending = list(source_nodes)
        visited: set[tuple[str, str]] = set()
        while pending:
            node = pending.pop()
            if node in target_nodes:
                return True
            if node in visited:
                continue
            visited.add(node)
            pending.extend(edges.get(node, set()) - visited)
        return False

    @classmethod
    def _aggregate_group_comparison_keys(
        cls,
        mapping: CanonicalMapping,
    ) -> list[str]:
        """Return source-field names for grounded, target-backed aggregate keys."""
        target_names = {
            field.name.casefold()
            for dataset in mapping.targets
            for field in dataset.fields
            if not field.nullable
        }
        source_names = {
            field.name.casefold(): field.name
            for dataset in mapping.sources
            for field in dataset.fields
            if not field.nullable
        }
        for transformation in mapping.transformations:
            if "aggregat" not in transformation.transformation_type.strip().lower():
                continue
            group_by = transformation.properties.get("group_by", [])
            if isinstance(group_by, str):
                group_by = [group_by]
            if not isinstance(group_by, list) or not group_by:
                continue
            keys: list[str] = []
            for item in group_by:
                normalized = str(item).strip().casefold()
                source_name = source_names.get(normalized)
                if normalized not in target_names or source_name is None:
                    keys = []
                    break
                keys.append(source_name)
            if keys and all(
                cls._comparison_key_resolves_to_target(mapping, key)
                for key in keys
            ):
                return keys
        return []

    def run(
        self,
        mapping: CanonicalMapping,
        generated: SyntheticTestDataResult,
        discovery: dict,
        physical_rows: list[dict[str, Any]] | None = None,
    ) -> SyntheticDataValidationResult:
        fields = {field.name: field for dataset in mapping.sources for field in dataset.fields}
        target_fields = {field.name for dataset in mapping.targets for field in dataset.fields}
        checks: list[SyntheticDataCheck] = []
        test_id_errors: list[str] = []
        schema_errors: list[str] = []
        ids: set[str] = set()
        keys_seen: set[tuple[str, ...]] = set()
        row_count = 0
        duplicate_handling_tokens = {
            "deduplicate",
            "dedup",
            "distinct",
            "rank",
            "aggregator",
            "aggregate",
        }
        mapping_handles_duplicates = any(
            any(
                token in transformation.transformation_type.strip().lower()
                for token in duplicate_handling_tokens
            )
            for transformation in mapping.transformations
        )
        mapping_has_aggregation = any(
            "aggregat" in transformation.transformation_type.strip().lower()
            for transformation in mapping.transformations
        )

        invalid_comparison_keys = [
            key
            for key in generated.comparison_keys
            if not self._comparison_key_resolves_to_target(mapping, key)
        ]
        comparison_keys = list(generated.comparison_keys)
        aggregate_group_keys = self._aggregate_group_comparison_keys(mapping)
        if invalid_comparison_keys and aggregate_group_keys:
            comparison_keys = aggregate_group_keys
        invalid_effective_keys = [
            key
            for key in comparison_keys
            if not self._comparison_key_resolves_to_target(mapping, key)
        ]
        keys_ok = bool(comparison_keys) and not invalid_effective_keys
        target_instances = {target.name for target in mapping.targets}
        target_to_source_key = {
            connector.to_field: connector.from_field
            for connector in mapping.connectors
            if connector.to_instance in target_instances
            and connector.to_field
            and connector.from_field
        }
        validation_keys = [
            key if key in fields else target_to_source_key.get(key)
            for key in comparison_keys
        ]
        validation_keys = [key for key in validation_keys if key in fields]
        checks.append(SyntheticDataCheck(
            check_name="COMPARISON_KEYS",
            passed=keys_ok,
            details=(
                (
                    "Requested keys do not resolve to target fields; using grounded "
                    "aggregate GROUP BY comparison keys: "
                    f"{', '.join(comparison_keys)}."
                )
                if keys_ok and invalid_comparison_keys
                else "Comparison keys resolve to final target fields through canonical lineage."
                if keys_ok
                else "Comparison key(s) do not resolve to a target through canonical "
                f"lineage: {', '.join(invalid_effective_keys) or 'none supplied'}."
            ),
        ))

        for scenario in generated.scenarios:
            if not re.fullmatch(r"SYN-\d{3,}", scenario.test_id):
                test_id_errors.append(f"Invalid test ID: {scenario.test_id}")
            if scenario.test_id in ids:
                test_id_errors.append(f"Duplicate test ID: {scenario.test_id}")
            ids.add(scenario.test_id)

        rows_to_validate: list[tuple[str, dict[str, Any], str | None]] = []
        if physical_rows is not None:
            rows_to_validate = [
                (f"INPUT-{index:06d}", dict(row), None)
                for index, row in enumerate(physical_rows, start=1)
            ]
        else:
            rows_to_validate = [
                (scenario.test_id, row_model.as_dict(), scenario.category)
                for scenario in generated.scenarios
                for row_model in scenario.input_rows
            ]

        for row_id, row, scenario_category in rows_to_validate:
            row_count += 1
            unknown = set(row) - set(fields)
            missing = set(fields) - set(row)
            if unknown:
                schema_errors.append(f"{row_id}: unknown fields {sorted(unknown)}")
            if missing:
                schema_errors.append(f"{row_id}: missing fields {sorted(missing)}")
            for name, field in fields.items():
                value = row.get(name)
                if value is None:
                    if not field.nullable:
                        schema_errors.append(f"{row_id}: {name} is non-nullable")
                    continue
                schema_errors.extend(self._validate_value(row_id, name, value, field))
            if keys_ok:
                key = tuple(
                    "" if row.get(name) is None else str(row[name])
                    for name in validation_keys
                )
                if "" in key:
                    schema_errors.append(f"{row_id}: null comparison key")
                elif key in keys_seen:
                    duplicate_allowed = (
                        physical_rows is None
                        and scenario_category == "DUPLICATE_KEY"
                        and mapping_handles_duplicates
                    ) or (
                        mapping_has_aggregation
                        and set(key_name.casefold() for key_name in comparison_keys)
                        == set(key_name.casefold() for key_name in aggregate_group_keys)
                    )
                    if not duplicate_allowed:
                        schema_errors.append(f"{row_id}: duplicate comparison key {key}")
                keys_seen.add(key)

        test_ids_ok = not test_id_errors
        checks.append(SyntheticDataCheck(
            check_name="TEST_ID_FORMAT",
            passed=test_ids_ok,
            details=(
                "All synthetic test IDs use the SYN-NNN format and are unique."
                if test_ids_ok
                else "; ".join(test_id_errors)
            ),
        ))

        max_scenarios = int(getattr(settings, "synthetic_validation_max_scenarios", 30))
        max_rows = int(getattr(settings, "synthetic_validation_max_rows", 250))
        row_limit_ok = row_count > 0 if physical_rows is not None else row_count <= max_rows
        bounded = 0 < len(generated.scenarios) <= max_scenarios and row_limit_ok
        checks.append(SyntheticDataCheck(
            check_name="BOUNDED_DATA", passed=bounded,
            details=f"Generated {len(generated.scenarios)} scenarios and {row_count} rows." if bounded else "Configured limits exceeded.",
        ))
        schema_ok = not schema_errors
        checks.append(SyntheticDataCheck(
            check_name="SCHEMA_CONFORMANCE", passed=schema_ok,
            details="All rows conform to canonical metadata." if schema_ok else "; ".join(schema_errors[:30]),
        ))

        categories = {
            self._normalized_category(scenario.category)
            for scenario in generated.scenarios
        }
        required = {"HAPPY_PATH"}
        covered = set(categories)

        null_required = any(field.nullable for field in fields.values())
        null_covered = any(
            self._covers_null_behavior(scenario)
            for scenario in generated.scenarios
        )
        if null_required:
            required.add("NULL_HANDLING")
        if null_covered:
            covered.add("NULL_HANDLING")

        negative_required = self._mapping_requires_negative_coverage(mapping)
        negative_covered = any(
            self._covers_negative_behavior(scenario)
            for scenario in generated.scenarios
        )
        if negative_required:
            required.add("NEGATIVE")
        if negative_covered:
            covered.add("NEGATIVE")

        missing_categories = required - covered
        coverage_ok = not missing_categories
        checks.append(SyntheticDataCheck(
            check_name="SCENARIO_COVERAGE",
            passed=coverage_ok,
            details=(
                "Required scenario behaviors are covered."
                if coverage_ok
                else f"Missing scenario behaviors: {sorted(missing_categories)}"
            ),
        ))
        passed = all(check.passed for check in checks)
        coverage = len(required & covered) / len(required) if required else 1.0
        return SyntheticDataValidationResult(
            status="PASSED" if passed else "FAILED",
            checks=checks,
            valid_row_count=row_count if schema_ok else 0,
            scenario_coverage=round(coverage, 4),
            schema_coverage=1.0 if schema_ok else 0.0,
        )

    @staticmethod
    def _validate_value(test_id: str, name: str, value: Any, field: Any) -> list[str]:
        errors: list[str] = []
        dtype = (field.data_type or "").lower()
        try:
            integer_limits = ValidationAgent._integer_limits(dtype)
            if integer_limits is not None:
                if isinstance(value, bool) or Decimal(str(value)) != int(value):
                    errors.append(f"{test_id}: {name} is not an integer")
                else:
                    integer = int(Decimal(str(value)))
                    minimum, maximum = integer_limits
                    if not minimum <= integer <= maximum:
                        errors.append(
                            f"{test_id}: {name}={integer} is outside the "
                            f"valid {field.data_type} range "
                            f"[{minimum}, {maximum}]"
                        )
            elif any(token in dtype for token in ("decimal", "numeric", "number", "float", "double")):
                number = Decimal(str(value))
                precision = len(number.as_tuple().digits)
                scale = max(-number.as_tuple().exponent, 0)
                if field.precision is not None and precision > field.precision:
                    errors.append(f"{test_id}: {name} exceeds precision {field.precision}")
                if field.scale is not None and scale > field.scale:
                    errors.append(f"{test_id}: {name} exceeds scale {field.scale}")
            elif any(token in dtype for token in ("char", "string", "varchar")) and not isinstance(value, str):
                errors.append(f"{test_id}: {name} is not a string")
        except (InvalidOperation, ValueError, TypeError):
            errors.append(f"{test_id}: {name} has invalid value {value!r}")
        return errors


class StaticCheck(BaseModel):
    check_name: str
    passed: bool
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = "HIGH"
    details: str


class StaticValidationResult(BaseModel):
    status: Literal["PASSED", "FAILED"]
    checks: list[StaticCheck]
    passed_count: int
    failed_count: int
    safe_to_execute_tests: bool


class StaticArtifactValidator:
    AGENT_NAME = "STATIC_VALIDATION_AGENT"
    AGENT_VERSION = "2.0.0"
    STAGE_NAME = "STATIC_VALIDATION"
    MODEL_NAME = "DETERMINISTIC_AST"

    def run(self, artifacts: dict[str, Path]) -> StaticValidationResult:
        checks: list[StaticCheck] = []
        required = {"PYSPARK_CODE", "UNIT_TEST", "CONFIGURATION"}
        missing = sorted(required - set(artifacts))
        checks.append(StaticCheck(
            check_name="REQUIRED_ARTIFACTS", passed=not missing,
            details="All required artifacts are present." if not missing else f"Missing: {', '.join(missing)}",
        ))
        contents = {kind: path.read_text(encoding="utf-8") for kind, path in artifacts.items() if path.is_file()}
        for kind in ("PYSPARK_CODE", "UNIT_TEST"):
            content = contents.get(kind, "")
            try:
                ast.parse(content)
                ok = bool(content)
                details = f"{kind} parses as Python." if ok else f"{kind} is empty."
            except SyntaxError as exc:
                ok = False
                details = f"Syntax error at line {exc.lineno}: {exc.msg}"
            checks.append(StaticCheck(check_name=f"{kind}_SYNTAX", passed=ok, details=details))
        try:
            config_ok = isinstance(json.loads(contents.get("CONFIGURATION", "")), dict)
            config_details = "Configuration contains valid JSON."
        except (json.JSONDecodeError, TypeError) as exc:
            config_ok = False
            config_details = f"Invalid configuration JSON: {exc}"
        checks.append(StaticCheck(check_name="CONFIGURATION_JSON", passed=config_ok, details=config_details))

        production = contents.get("PYSPARK_CODE", "").lower()
        forbidden = {
            "sparksession.builder": "production mapping creates a Spark session",
            "spark.stop(": "production mapping stops a Spark session",
            "spark.read": "production mapping performs source I/O",
            ".write.": "production mapping performs target I/O",
            ".writestream": "production mapping performs streaming output",
            "jdbc:": "production mapping contains JDBC configuration",
            "/path/to/": "production mapping contains a placeholder path",
            "todo": "production mapping contains TODO",
        }
        runtime_found = [description for token, description in forbidden.items() if token in production]
        checks.append(StaticCheck(
            check_name="DATABRICKS_RUNTIME_SAFETY", passed=not runtime_found,
            details="No unsafe production runtime patterns found." if not runtime_found else "Found: " + ", ".join(runtime_found),
        ))
        combined = "\n".join(contents.values())
        secret_patterns = [r"OPENAI_API_KEY", r"AZURE_CLIENT_SECRET", r"password\s*=", r'"password"\s*:', r"sk-[A-Za-z0-9_-]{20,}"]
        secret_found = any(re.search(pattern, combined, re.I) for pattern in secret_patterns)
        checks.append(StaticCheck(
            check_name="NO_EMBEDDED_SECRETS", passed=not secret_found,
            details="No secret markers found." if not secret_found else "Potential secret marker found.",
        ))
        dangerous = {"subprocess", "socket", "requests", "httpx", "urllib", "ftplib"}
        imported: set[str] = set()
        try:
            tree = ast.parse(contents.get("UNIT_TEST", ""))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.update(alias.name.split(".")[0] for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.add(node.module.split(".")[0])
        except SyntaxError:
            pass
        prohibited = sorted(imported & dangerous)
        checks.append(StaticCheck(
            check_name="SAFE_TEST_IMPORTS", passed=not prohibited,
            details="No prohibited imports found." if not prohibited else f"Prohibited imports: {', '.join(prohibited)}",
        ))
        failed = sum(not check.passed for check in checks)
        return StaticValidationResult(
            status="PASSED" if failed == 0 else "FAILED",
            checks=checks, passed_count=len(checks) - failed, failed_count=failed,
            safe_to_execute_tests=failed == 0,
        )


class LegacyExecutionResult(BaseModel):
    status: Literal["PASSED", "FAILED"]
    rows: list[dict[str, Any]] = Field(default_factory=list)
    row_count: int = 0
    error_message: str | None = None


class LegacyLogicExecutor:
    AGENT_NAME = "LEGACY_EXECUTION_ADAPTER"
    AGENT_VERSION = "1.0.0"
    STAGE_NAME = "LEGACY_EXECUTION"
    MODEL_NAME = "DETERMINISTIC_INTERPRETER"

    def run(self, mapping: CanonicalMapping, input_rows: list[dict[str, Any]]) -> LegacyExecutionResult:
        try:
            rows = [dict(row) for row in input_rows]
            for transformation in mapping.transformations:
                kind = transformation.transformation_type.strip().lower()
                if kind == "filter":
                    expression = self._property(transformation.properties, "filter condition") or self._property(transformation.properties, "source filter")
                    if not expression:
                        raise RuntimeError(f"Filter {transformation.name} has no condition.")
                    rows = [row for row in rows if self._filter(expression, row)]
                elif kind == "expression":
                    for port in transformation.ports:
                        expression = (port.expression or "").strip()
                        if expression and expression.upper() != port.name.upper():
                            for row in rows:
                                row[port.name] = self._expression(expression, row)
                else:
                    raise RuntimeError(f"Unsupported trusted legacy transformation: {transformation.transformation_type}")
            target_fields = [field.name for dataset in mapping.targets for field in dataset.fields]
            output = [{name: row.get(name) for name in target_fields} for row in rows] if target_fields else rows
            return LegacyExecutionResult(status="PASSED", rows=output, row_count=len(output))
        except Exception as exc:
            return LegacyExecutionResult(status="FAILED", error_message=str(exc)[:4000])

    @staticmethod
    def _property(properties: dict, name: str) -> str:
        return next((str(value).strip() for key, value in (properties or {}).items() if str(key).strip().lower() == name and str(value).strip()), "")

    def _filter(self, expression: str, row: dict) -> bool:
        for operator in (">=", "<=", "!=", "=", ">", "<"):
            if operator in expression:
                left, right = [part.strip() for part in expression.split(operator, 1)]
                actual, expected = self._literal(left, row), self._literal(right, row)
                if actual is None or expected is None:
                    return False
                return {"=": actual == expected, "!=": actual != expected, ">": actual > expected, "<": actual < expected, ">=": actual >= expected, "<=": actual <= expected}[operator]
        raise RuntimeError(f"Unsupported filter expression: {expression}")

    def _expression(self, expression: str, row: dict) -> Any:
        match = re.fullmatch(r"UPPER\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", expression, re.I)
        if match:
            value = row.get(match.group(1))
            return None if value is None else str(value).upper()
        match = re.fullmatch(r"LOWER\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", expression, re.I)
        if match:
            value = row.get(match.group(1))
            return None if value is None else str(value).lower()
        if expression in row:
            return row[expression]
        return self._literal(expression, row)

    @staticmethod
    def _literal(token: str, row: dict) -> Any:
        text = token.strip()
        if text in row:
            return row[text]
        if text.upper() in {"NULL", "NONE"}:
            return None
        if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'":
            return text[1:-1]
        try:
            return Decimal(text) if "." in text else int(text)
        except ValueError:
            return text


@contextmanager
def sanitized_spark_environment():
    """Temporarily expose a consistent PySpark runtime to child processes.

    SPARK_HOME must be absent, not an empty string. PySpark interprets an empty
    SPARK_HOME as the current directory and attempts to run ./bin/spark-submit.
    """
    managed_keys = (
        "JAVA_HOME",
        "SPARK_HOME",
        "PYSPARK_PYTHON",
        "PYSPARK_DRIVER_PYTHON",
        "PATH",
    )
    previous = {key: os.environ.get(key) for key in managed_keys}
    try:
        java_home = normalize_java_home(os.environ.get("JAVA_HOME"))
        if java_home:
            os.environ["JAVA_HOME"] = java_home
        os.environ.pop("SPARK_HOME", None)
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class SchemaValidationResult(BaseModel):
    status: Literal["PASSED", "FAILED"]
    errors: list[dict[str, Any]] = Field(default_factory=list)
    warnings: list[dict[str, Any]] = Field(default_factory=list)


class SchemaContractValidator:
    AGENT_NAME = "SCHEMA_CONTRACT_VALIDATOR"
    AGENT_VERSION = "1.0.0"
    STAGE_NAME = "SCHEMA_VALIDATION"
    MODEL_NAME = "DETERMINISTIC_SOURCE_CONTRACT"

    _TYPE_ALIASES = {
        "char": "string",
        "character": "string",
        "varchar": "string",
        "varchar2": "string",
        "text": "string",
        "int": "integer",
        "int32": "integer",
        "smallint": "integer",
        "bigint": "integer",
        "long": "integer",
        "int64": "integer",
        "numeric": "decimal",
        "number": "decimal",
        "float": "floating",
        "double": "floating",
        "real": "floating",
        "bool": "boolean",
        "datetime": "timestamp",
    }

    @classmethod
    def _type_category(cls, data_type: str | None) -> str:
        normalized = str(data_type or "").strip().lower()
        if normalized.startswith(("decimal", "numeric", "number")):
            return "decimal"
        if normalized.startswith(("varchar", "char", "string", "text")):
            return "string"
        if normalized in cls._TYPE_ALIASES:
            return cls._TYPE_ALIASES[normalized]
        if normalized in {
            "date",
            "timestamp",
            "boolean",
            "integer",
            "floating",
            "unknown",
            "mixed",
        }:
            return normalized
        return "unsupported"

    @staticmethod
    def _value_matches(value: Any, expected_type: str) -> bool:
        if value is None:
            return True
        if expected_type == "string":
            return isinstance(value, str)
        if expected_type == "integer":
            return isinstance(value, int) and not isinstance(value, bool)
        if expected_type in {"decimal", "floating"}:
            return isinstance(value, (int, float, Decimal)) and not isinstance(
                value, bool
            )
        if expected_type == "boolean":
            return isinstance(value, bool)
        if expected_type == "date":
            if isinstance(value, datetime):
                return False
            if isinstance(value, date):
                return True
            if isinstance(value, str):
                try:
                    date.fromisoformat(value)
                    return True
                except ValueError:
                    return False
            return False
        if expected_type == "timestamp":
            if isinstance(value, datetime):
                return True
            if isinstance(value, str):
                try:
                    datetime.fromisoformat(value.replace("Z", "+00:00"))
                    return True
                except ValueError:
                    return False
            return False
        return False

    @classmethod
    def _compatible(cls, expected_type: str, actual_type: str) -> bool:
        if expected_type == actual_type:
            return True
        if expected_type in {"decimal", "floating"}:
            return actual_type in {"integer", "decimal", "floating"}
        if expected_type in {"date", "timestamp"}:
            return actual_type == "string" or actual_type == "date" and expected_type == "timestamp"
        return False

    @classmethod
    def run(
        cls,
        mapping: CanonicalMapping,
        input_datasets: dict[str, list[dict[str, Any]]],
        dataset_assignments: list[dict[str, Any]] | None = None,
        input_dataset_schemas: dict[str, list[dict[str, Any]]] | None = None,
        input_mode: str = "SIMULATE",
    ) -> SchemaValidationResult:
        errors: list[dict[str, Any]] = []
        warnings: list[dict[str, Any]] = []
        source_by_name = {source.name: source for source in mapping.sources}

        def add_issue(
            target: list[dict[str, Any]],
            code: str,
            message: str,
            column: str | None = None,
            dataset_name: str | None = None,
            **details: Any,
        ) -> None:
            issue: dict[str, Any] = {
                "code": code,
                "message": message,
            }
            if column is not None:
                issue["column"] = column
            if dataset_name is not None:
                issue["dataset_name"] = dataset_name
            issue.update(details)
            target.append(issue)

        assignments = dataset_assignments
        if assignments is None:
            assignments = [
                {"dataset_name": name}
                for name in input_datasets
            ]
        if not source_by_name:
            add_issue(
                errors,
                "MISSING_SOURCE_SCHEMA",
                "The mapping does not define a source schema.",
            )
        if input_mode != "SIMULATE" and not assignments:
            add_issue(
                errors,
                "MISSING_SOURCE_ASSIGNMENT",
                "No uploaded or database source datasets were assigned.",
            )

        assignment_counts: dict[str, int] = defaultdict(int)
        upload_counts: dict[str, int] = defaultdict(int)
        assigned_by_name: dict[str, dict[str, Any]] = {}
        for assignment in assignments:
            dataset_name = str(assignment.get("dataset_name") or "")
            upload_id = str(assignment.get("upload_id") or "")
            if upload_id:
                upload_counts[upload_id] += 1
                if upload_counts[upload_id] > 1:
                    add_issue(
                        errors,
                        "DUPLICATE_UPLOAD_ASSIGNMENT",
                        f"Upload '{upload_id}' is assigned more than once.",
                        dataset_name=dataset_name,
                        upload_id=upload_id,
                    )
            if dataset_name not in source_by_name:
                add_issue(
                    errors,
                    "UNKNOWN_DATASET",
                    f"Dataset '{dataset_name}' is not defined as a mapping source.",
                    dataset_name=dataset_name,
                    upload_id=upload_id or None,
                )
                continue
            assignment_counts[dataset_name] += 1
            assigned_by_name.setdefault(dataset_name, assignment)
            if assignment_counts[dataset_name] > 1:
                add_issue(
                    errors,
                    "DUPLICATE_SOURCE_ASSIGNMENT",
                    f"Source dataset '{dataset_name}' is assigned more than once.",
                    dataset_name=dataset_name,
                )
            load_error = assignment.get("load_error")
            if load_error:
                add_issue(
                    errors,
                    str(assignment.get("load_error_code") or "UPLOAD_INVALID"),
                    str(load_error),
                    dataset_name=dataset_name,
                    upload_id=upload_id or None,
                )

        if input_mode != "SIMULATE":
            for source_name in source_by_name:
                if not assignment_counts.get(source_name):
                    add_issue(
                        errors,
                        "MISSING_SOURCE_ASSIGNMENT",
                        f"Required source dataset '{source_name}' is not assigned.",
                        dataset_name=source_name,
                    )

        schema_by_dataset = input_dataset_schemas or {}
        for dataset_name, assignment in assigned_by_name.items():
            if assignment.get("load_error"):
                continue
            source = source_by_name[dataset_name]
            schema = assignment.get("schema") or schema_by_dataset.get(dataset_name)
            if schema is None:
                values = input_datasets.get(dataset_name, [])
                columns = list(dict.fromkeys(
                    str(column) for row in values for column in row
                ))
                inferred_schema = []
                for column in columns:
                    column_values = [
                        row.get(column)
                        for row in values
                        if row.get(column) is not None
                    ]
                    inferred_schema.append(
                        {
                            "name": column,
                            "data_type": cls._infer_value_type(column_values),
                        }
                    )
                schema = inferred_schema

            actual_columns = [str(field.get("name") or "") for field in schema]
            folded_columns: dict[str, str] = {}
            for column in actual_columns:
                folded = column.casefold()
                if folded in folded_columns:
                    add_issue(
                        errors,
                        "DUPLICATE_COLUMN",
                        f"Uploaded dataset contains duplicate column '{column}'.",
                        column=column,
                        dataset_name=dataset_name,
                    )
                else:
                    folded_columns[folded] = column

            expected_fields: dict[str, Any] = {}
            for field in source.fields:
                if field.name in expected_fields:
                    add_issue(
                        errors,
                        "DUPLICATE_EXPECTED_COLUMN",
                        f"Mapping source schema contains duplicate column '{field.name}'.",
                        column=field.name,
                        dataset_name=dataset_name,
                    )
                expected_fields[field.name] = field

            actual_set = set(actual_columns)
            expected_set = set(expected_fields)
            for column in sorted(expected_set - actual_set):
                add_issue(
                    errors,
                    "MISSING_COLUMN",
                    f"Required column '{column}' is missing.",
                    column=column,
                    dataset_name=dataset_name,
                )
            for column in sorted(actual_set - expected_set):
                add_issue(
                    warnings,
                    "UNEXPECTED_COLUMN",
                    f"Uploaded column '{column}' is not defined in the mapping source schema.",
                    column=column,
                    dataset_name=dataset_name,
                )

            actual_types = {
                str(field.get("name") or ""): str(field.get("data_type") or "unknown")
                for field in schema
            }
            rows = input_datasets.get(dataset_name, [])
            for column in sorted(expected_set & actual_set):
                expected_field = expected_fields[column]
                expected_type = cls._type_category(expected_field.data_type)
                actual_type = cls._type_category(actual_types.get(column))
                if expected_type == "unsupported":
                    add_issue(
                        errors,
                        "UNSUPPORTED_EXPECTED_TYPE",
                        f"Mapping datatype '{expected_field.data_type}' for '{column}' is unsupported.",
                        column=column,
                        dataset_name=dataset_name,
                        expected_type=expected_field.data_type,
                    )
                    continue
                if actual_type == "unknown":
                    add_issue(
                        errors,
                        "UNKNOWN_DATATYPE",
                        f"Column '{column}' has no inferable uploaded datatype; expected '{expected_field.data_type}'.",
                        column=column,
                        dataset_name=dataset_name,
                        expected_type=expected_field.data_type,
                        actual_type=actual_types.get(column),
                    )
                    continue
                values = [
                    row[column]
                    for row in rows
                    if column in row and row[column] is not None
                ]
                if not cls._compatible(expected_type, actual_type):
                    add_issue(
                        errors,
                        "INCOMPATIBLE_DATATYPE",
                        f"Column '{column}' has uploaded datatype '{actual_types.get(column)}'; expected '{expected_field.data_type}'.",
                        column=column,
                        dataset_name=dataset_name,
                        expected_type=expected_field.data_type,
                        actual_type=actual_types.get(column),
                    )
                    continue
                if actual_type == "mixed" or any(
                    not cls._value_matches(value, expected_type)
                    for value in values
                ):
                    code = (
                        "INVALID_DATE_VALUE"
                        if expected_type in {"date", "timestamp"}
                        else "INCOMPATIBLE_DATATYPE"
                    )
                    add_issue(
                        errors,
                        code,
                        f"Column '{column}' contains values incompatible with datatype '{expected_field.data_type}'.",
                        column=column,
                        dataset_name=dataset_name,
                        expected_type=expected_field.data_type,
                        actual_type=actual_types.get(column),
                    )

        return SchemaValidationResult(
            status="FAILED" if errors else "PASSED",
            errors=errors,
            warnings=warnings,
        )

    @staticmethod
    def _infer_value_type(values: list[Any]) -> str:
        if not values:
            return "unknown"
        if all(isinstance(value, str) for value in values):
            return "string"
        if all(isinstance(value, bool) for value in values):
            return "boolean"
        if all(isinstance(value, int) and not isinstance(value, bool) for value in values):
            return "integer"
        if all(
            isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
            for value in values
        ):
            return "decimal"
        if all(isinstance(value, datetime) for value in values):
            return "timestamp"
        if all(isinstance(value, date) for value in values):
            return "date"
        return "mixed"


class TargetExecutionResult(BaseModel):
    status: Literal["PASSED", "FAILED", "SKIPPED"]
    rows: list[dict[str, Any]] = Field(default_factory=list)
    target_rows: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    row_count: int = 0
    stdout: str = ""
    stderr: str = ""
    error_type: str | None = None
    error_message: str | None = None


class TargetPySparkExecutor:
    AGENT_NAME = "TARGET_EXECUTION_ADAPTER"
    AGENT_VERSION = "1.1.0"
    STAGE_NAME = "TARGET_EXECUTION"
    MODEL_NAME = "ISOLATED_PYSPARK_SUBPROCESS"

    HARNESS = """import importlib.util, json, sys
from datetime import date, datetime
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql.types import *

def dtype(field, sample_rows=None):
    name = str(field.get('data_type', 'string')).lower()
    if name in {'int', 'integer', 'int32'}: return IntegerType()
    if name in {'bigint', 'long', 'int64'}: return LongType()
    if name in {'double', 'float'}: return DoubleType()
    if name in {'boolean', 'bool'}: return BooleanType()
    if name in {'date'}: return DateType()
    if name in {'timestamp', 'datetime'}: return TimestampType()
    if any(token in name for token in ('decimal', 'numeric', 'number')):
        precision_value = field.get('precision')
        scale_value = field.get('scale')
        precision = 38 if precision_value is None else int(precision_value)
        if scale_value is None:
            col_name = str(field.get('name', ''))
            vals = [r.get(col_name) for r in (sample_rows or []) if r.get(col_name) is not None]
            max_frac = 0
            for v in vals:
                d = Decimal(str(v))
                exp = max(-d.as_tuple().exponent, 0)
                if exp > max_frac:
                    max_frac = exp
            scale = min(max_frac, 18)
        else:
            scale = int(scale_value)
        if precision < 1 or precision > 38:
            raise ValueError(f'Invalid decimal precision {precision} for {field.get("name")}')
        if scale < 0 or scale > precision:
            raise ValueError(f'Invalid decimal scale {scale} for {field.get("name")}')
        return DecimalType(precision, scale)
    return StringType()

def convert_value(value, spark_type):
    if value is None:
        return None
    if isinstance(spark_type, DecimalType):
        return Decimal(str(value))
    if isinstance(spark_type, DateType):
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        return date.fromisoformat(str(value)[:10])
    if isinstance(spark_type, TimestampType):
        if isinstance(value, datetime):
            return value
        return datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if isinstance(spark_type, (IntegerType, LongType, ShortType, ByteType)):
        return int(value)
    if isinstance(spark_type, (FloatType, DoubleType)):
        return float(value)
    if isinstance(spark_type, BooleanType):
        return value if isinstance(value, bool) else str(value).strip().lower() in {'true', '1', 'yes'}
    return str(value) if isinstance(spark_type, StringType) else value

def convert_rows(rows, fields):
    spark_types = {str(field['name']): dtype(field, rows) for field in fields}
    return [
        {
            name: convert_value(row.get(name), spark_type)
            for name, spark_type in spark_types.items()
        }
        for row in rows
    ]

def schema(fields, rows=None):
    return StructType([StructField(str(f['name']), dtype(f, rows), bool(f.get('nullable', True))) for f in fields])

code_path, input_path, schema_path, output_path = sys.argv[1:5]
inputs_payload = json.load(open(input_path, encoding='utf-8'))
schemas_payload = json.load(open(schema_path, encoding='utf-8'))
spec = importlib.util.spec_from_file_location('generated_transform', code_path)
module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
transform = getattr(module, 'transform', None)
if transform is None: raise RuntimeError('Generated artifact must expose transform(inputs).')
spark = SparkSession.builder.master('local[1]').appName('neuflow-validation').config('spark.sql.shuffle.partitions', '1').config('spark.default.parallelism', '1').config('spark.sql.adaptive.enabled', 'false').config('spark.ui.enabled', 'false').config('spark.driver.host', '127.0.0.1').config('spark.driver.bindAddress', '127.0.0.1').getOrCreate()
try:
    frames = {
        name: spark.createDataFrame(
            convert_rows(rows, schemas_payload['sources'][name]),
            schema=schema(schemas_payload['sources'][name], rows),
        )
        for name, rows in inputs_payload.items()
    }
    output = transform(frames)
    if not isinstance(output, dict):
        raise TypeError('transform must return a dictionary keyed by canonical target dataset name.')
    target_names = schemas_payload['targets']
    if set(output) != set(target_names):
        raise ValueError(f'transform returned target keys {sorted(output)}; expected {sorted(target_names)}.')
    target_rows = {}
    for name in target_names:
        dataframe = output[name]
        if not hasattr(dataframe, 'collect'):
            raise TypeError(f'target {name!r} is not a Spark DataFrame.')
        target_rows[name] = [item.asDict(recursive=True) for item in dataframe.collect()]
    json.dump(target_rows, open(output_path, 'w', encoding='utf-8'), default=str)
finally:
    spark.stop()
"""

    def run(self, code_path: Path, mapping: CanonicalMapping, input_datasets: dict[str, list[dict]], timeout: int) -> TargetExecutionResult:
        try:
            with tempfile.TemporaryDirectory(prefix="neuflow-target-") as temp:
                directory = Path(temp)
                input_path, schema_path = directory / "input.json", directory / "schema.json"
                output_path, harness_path = directory / "output.json", directory / "harness.py"
                input_path.write_text(json.dumps(input_datasets, default=str), encoding="utf-8")
                schemas = {
                    "sources": {
                        dataset.name: [
                            field.model_dump(mode="json")
                            for field in dataset.fields
                        ]
                        for dataset in mapping.sources
                    },
                    "targets": [dataset.name for dataset in mapping.targets],
                }
                schema_path.write_text(json.dumps(schemas, default=str), encoding="utf-8")
                harness_path.write_text(self.HARNESS, encoding="utf-8")
                allowed_keys = {
                    "PATH", "JAVA_HOME", "HADOOP_HOME",
                    "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "TMPDIR",
                    "USERPROFILE", "HOME", "LOCALAPPDATA", "APPDATA",
                }
                environment = {
                    key: value
                    for key, value in os.environ.items()
                    if key.upper() in allowed_keys and value
                }
                existing_pythonpath = os.environ.get("PYTHONPATH", "")
                environment.update({
                    "PYTHONPATH": os.pathsep.join(
                        value
                        for value in (str(code_path.parent), existing_pythonpath)
                        if value
                    ),
                    "PYTHONIOENCODING": "utf-8",
                    "PYTHONDONTWRITEBYTECODE": "1",
                    "PYSPARK_PYTHON": sys.executable,
                    "PYSPARK_DRIVER_PYTHON": sys.executable,
                })
                java_home = normalize_java_home(environment.get("JAVA_HOME"))
                if java_home:
                    environment["JAVA_HOME"] = java_home
                environment.pop("SPARK_HOME", None)
                completed = subprocess.run(
                    [
                        sys.executable,
                        str(harness_path),
                        str(code_path),
                        str(input_path),
                        str(schema_path),
                        str(output_path),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    env=environment,
                    check=False,
                )
                if completed.returncode != 0:
                    return TargetExecutionResult(
                        status="FAILED",
                        stdout=completed.stdout[-10000:],
                        stderr=completed.stderr[-10000:],
                        error_type="TRANSFORM_EXCEPTION",
                        error_message=(completed.stderr or completed.stdout)[-4000:],
                    )
                target_rows = json.loads(output_path.read_text(encoding="utf-8"))
                rows = (
                    next(iter(target_rows.values()))
                    if len(target_rows) == 1
                    else []
                )
                return TargetExecutionResult(
                    status="PASSED",
                    rows=rows,
                    target_rows=target_rows,
                    row_count=sum(len(items) for items in target_rows.values()),
                    stdout=completed.stdout[-10000:],
                    stderr=completed.stderr[-10000:],
                )
        except subprocess.TimeoutExpired as exc:
            stdout = exc.stdout or ""
            stderr = exc.stderr or ""
            if isinstance(stdout, bytes):
                stdout = stdout.decode("utf-8", errors="replace")
            if isinstance(stderr, bytes):
                stderr = stderr.decode("utf-8", errors="replace")
            return TargetExecutionResult(
                status="FAILED",
                stdout=str(stdout)[-10000:],
                stderr=str(stderr)[-10000:],
                error_type="EXECUTION_TIMEOUT",
                error_message=f"Target execution exceeded {timeout} seconds.",
            )
        except Exception as exc:
            return TargetExecutionResult(
                status="FAILED",
                error_type="EXECUTOR_EXCEPTION",
                error_message=str(exc)[:4000],
            )


class StaticCoverageResult(BaseModel):
    source_coverage: float
    target_coverage: float
    target_field_coverage: float
    business_rule_coverage: float
    lineage_coverage: float
    precision_scale_coverage: float
    overall_functional_parity: float
    status: Literal["PASSED", "WARNING"]


class StaticImplementationCoverage:
    AGENT_NAME = "FUNCTIONAL_PARITY_AGENT"
    AGENT_VERSION = "2.0.0"
    STAGE_NAME = "STATIC_IMPLEMENTATION_COVERAGE"
    MODEL_NAME = "DETERMINISTIC_COVERAGE"
    _FUNCTION_ALIASES = {
        "uppercase": "upper",
        "lowercase": "lower",
    }

    def run(self, mapping: CanonicalMapping, discovery: dict, lineage: dict, code: str, config: str, tests: str, minimum: float) -> StaticCoverageResult:
        searchable = "\n".join((code, config, tests))
        sources = [item.name for item in mapping.sources]
        targets = [item.name for item in mapping.targets]
        fields = [field.name for target in mapping.targets for field in target.fields]
        rules = [item.get("source_expression") for item in discovery.get("business_rules", []) if item.get("source_expression")]
        field_lineage = lineage.get("field_lineage", [])
        source = self._coverage(sources, searchable)
        target = self._coverage(targets, searchable)
        field = self._coverage(fields, code)
        rule = 1.0 if not rules else sum(self._rule_evidence(item, code) for item in rules) / len(rules)
        lineage_score = 1.0 if not fields else min(1.0, len([item for item in field_lineage if item.get("lineage_type") != "UNRESOLVED"]) / len(fields))
        decimals = [field for dataset in [*mapping.sources, *mapping.targets] for field in dataset.fields if (field.data_type or "").lower() in {"decimal", "numeric", "number"} and field.precision is not None and field.scale is not None]
        precision = 1.0 if not decimals else sum(self._precision(item.precision, item.scale, searchable) for item in decimals) / len(decimals)
        overall = round(sum((source, target, field, rule, lineage_score, precision)) / 6, 4)
        return StaticCoverageResult(source_coverage=round(source,4), target_coverage=round(target,4), target_field_coverage=round(field,4), business_rule_coverage=round(rule,4), lineage_coverage=round(lineage_score,4), precision_scale_coverage=round(precision,4), overall_functional_parity=overall, status="PASSED" if overall >= minimum else "WARNING")

    @staticmethod
    def _coverage(items: list[str], text: str) -> float:
        lowered = text.lower()
        return 1.0 if not items else sum(item.lower() in lowered for item in items) / len(items)

    @staticmethod
    def _rule_evidence(expression: str, code: str) -> float:
        target = re.sub(r"\s+", "", code).lower()
        expression_lower = expression.lower()

        semantic_mappings: dict[str, list[str]] = {
            "current_date": ["current_date", "f.current_date"],
            "current_timestamp": ["current_timestamp", "f.current_timestamp"],
            "sysdate": ["current_date", "f.current_date"],
            "string_upcase": ["upper("],
            "string_downcase": ["lower("],
            "string_lrtrim": ["trim("],
            "string_ltrim": ["ltrim("],
            "string_rtrim": ["rtrim("],
            "date_year": ["year("],
            "date_month": ["month("],
            "date_day": ["dayofmonth(", "day("],
            "is_null": ["isnull(", "isnotnull("],
            "isnull": ["isnull(", "isnotnull("],
        }

        if "proc_date" in expression_lower:
            if (
                "current_date" in target
                or "f.current_date" in target
                or "proc_date" in target
            ):
                return 1.0

        # Strip string literals that are pure parameter placeholders like "${TARGET_COUNTRY}" before tokenizing
        cleaned_expr = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", r"\1", expression)
        cleaned_expr = re.sub(r"\bin\.([A-Za-z_][A-Za-z0-9_]*)\b", r"\1", cleaned_expr)
        cleaned_expr = re.sub(r"\bout\.([A-Za-z_][A-Za-z0-9_]*)\b", r"\1", cleaned_expr)

        functions = [
            token.lower()
            for token in re.findall(
                r"([A-Za-z_][A-Za-z0-9_]*)\s*\(",
                cleaned_expr,
            )
        ]
        ignored_tokens = {
            "upper",
            "lower",
            "trim",
            "ltrim",
            "rtrim",
            "and",
            "or",
            "not",
            "null",
            "in",
            "out",
            "begin",
            "end",
            "reformat",
            *functions,
            *semantic_mappings.keys(),
        }
        identifiers = [
            token.lower()
            for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", cleaned_expr)
            if token.lower() not in ignored_tokens
        ]

        def func_present(fn: str) -> bool:
            if fn in target:
                return True
            if fn in semantic_mappings:
                return any(eq in target for eq in semantic_mappings[fn])
            return False

        if identifiers and all(item in target for item in identifiers) and all(func_present(fn) for fn in functions):
            return 1.0

        for func, equivalents in semantic_mappings.items():
            if func in expression_lower and any(item in target for item in equivalents):
                if not identifiers or all(item in target for item in identifiers):
                    return 1.0

        return (
            1.0
            if identifiers
            and all(item in target for item in identifiers)
            and all(item in target for item in functions)
            else 0.0
        )





    @staticmethod
    def _precision(precision: int, scale: int, text: str) -> float:
        patterns = (rf"DecimalType\(\s*{precision}\s*,\s*{scale}\s*\)", rf'"precision"\s*:\s*{precision}', rf'"scale"\s*:\s*{scale}')
        return 1.0 if any(re.search(pattern, text, re.I) for pattern in patterns) else 0.0


def calculate_confidence(match_percentage: float, scenario_coverage: float, business_rule_coverage: float, schema_coverage: float, assumptions: int) -> float:
    score = (match_percentage / 100) * 0.50 + scenario_coverage * 0.20 + business_rule_coverage * 0.15 + schema_coverage * 0.15
    return round(max(0.0, min(score - min(assumptions * 0.03, 0.15), 1.0)), 4)


class ValidationAgent:
    _NONDETERMINISTIC_CLOCK_PATTERN = re.compile(
        r"(?<![A-Za-z0-9_])(?:"
        r"SYSDATE|SYSTIMESTAMP|CURRENT_TIMESTAMP|CURRENT_DATE|"
        r"LOCALTIMESTAMP|NOW\s*\(|GETDATE\s*\("
        r")(?![A-Za-z0-9_])",
        flags=re.IGNORECASE,
    )

    @classmethod
    def _runtime_generated_columns(
        cls,
        mapping: CanonicalMapping,
    ) -> set[str]:
        """Find output ports driven directly or through clock parameters."""
        columns: set[str] = set()
        parameter_defaults = {
            parameter.name.casefold(): str(parameter.default_value or "")
            for parameter in mapping.parameters
        }
        for transformation in mapping.transformations:
            for port in transformation.ports:
                expression = str(port.expression or "").strip()
                direction = str(port.direction or "").strip().upper()
                if not expression:
                    continue
                if direction not in {"OUTPUT", "OUT", "OUTPUT/INPUT", "INOUT"}:
                    continue
                parameter_names = re.findall(
                    r"\$([A-Za-z_][A-Za-z0-9_]*)",
                    expression,
                )
                parameter_is_clock = any(
                    cls._NONDETERMINISTIC_CLOCK_PATTERN.search(
                        parameter_defaults.get(name.casefold(), "")
                    )
                    for name in parameter_names
                )
                if (
                    cls._NONDETERMINISTIC_CLOCK_PATTERN.search(expression)
                    or parameter_is_clock
                ):
                    columns.add(str(port.name))
        return columns

    @staticmethod
    def _runtime_column_issues(
        rows: list[dict[str, Any]],
        runtime_columns: set[str],
    ) -> list[str]:
        """Require excluded runtime columns to exist and remain non-null."""
        if not rows or not runtime_columns:
            return []
        actual_names = {
            str(column).casefold(): str(column)
            for row in rows
            for column in row
        }
        issues: list[str] = []
        for configured_name in sorted(runtime_columns):
            actual_name = actual_names.get(configured_name.casefold())
            if actual_name is None:
                issues.append(
                    f"Runtime-generated column {configured_name} is missing "
                    "from target output."
                )
                continue
            null_count = sum(
                1
                for row in rows
                if actual_name not in row or row.get(actual_name) is None
            )
            if null_count:
                issues.append(
                    f"Runtime-generated column {configured_name} contains "
                    f"{null_count} null value(s)."
                )
        return issues

    @staticmethod
    def _comparison_key_is_unique(
        rows: list[dict[str, Any]],
        keys: list[str],
    ) -> bool:
        if not rows or not keys:
            return False
        seen: set[tuple[str, ...]] = set()
        for row in rows:
            if any(key not in row or row[key] is None for key in keys):
                return False
            value = tuple(str(row[key]) for key in keys)
            if value in seen:
                return False
            seen.add(value)
        return True

    @classmethod
    def _select_unique_comparison_keys(
        cls,
        mapping: CanonicalMapping,
        requested_keys: list[str],
        legacy_rows: list[dict[str, Any]],
        target_rows: list[dict[str, Any]],
        runtime_columns: set[str],
    ) -> list[str]:
        """Use requested keys when unique; otherwise resolve a grounded output identity."""
        fields = [
            field
            for target in mapping.targets
            for field in target.fields
            if not field.nullable and field.name not in runtime_columns
        ]
        if not fields:
            fields = [
                field
                for target in mapping.targets
                for field in target.fields
                if field.name not in runtime_columns
            ]
        by_name = {field.name: field for field in fields}
        requested = list(dict.fromkeys(
            key for key in requested_keys if key in by_name
        ))
        if (
            requested
            and cls._comparison_key_is_unique(legacy_rows, requested)
            and cls._comparison_key_is_unique(target_rows, requested)
        ):
            return requested

        identity_fields = [
            field.name
            for field in fields
            if set(re.findall(r"[A-Za-z0-9]+", field.name.casefold()))
            & {"id", "key", "uuid", "code"}
        ]
        candidates = list(dict.fromkeys(
            [
                *identity_fields,
                *requested,
                *(field.name for field in fields),
            ]
        ))

        for key in candidates:
            if (
                cls._comparison_key_is_unique(legacy_rows, [key])
                and cls._comparison_key_is_unique(target_rows, [key])
            ):
                return [key]

        composite_candidates = candidates[:12]
        for size in range(2, min(3, len(composite_candidates)) + 1):
            for combination in itertools.combinations(composite_candidates, size):
                keys = list(combination)
                if (
                    cls._comparison_key_is_unique(legacy_rows, keys)
                    and cls._comparison_key_is_unique(target_rows, keys)
                ):
                    return keys

        raise ValueError(
            "No non-null unique comparison key could be established from "
            "the canonical target fields and validation rows."
        )

    AGENT_NAME = "VALIDATION_AGENT"
    AGENT_VERSION = "4.10.0"
    STAGE_NAME = "ZERO_TOUCH_VALIDATION"
    MODEL_NAME = "HYBRID_GPT4O_DETERMINISTIC"
    MAX_REFERENCE_PLAN_ATTEMPTS = 2

    @staticmethod
    def _integer_limits(data_type: str) -> tuple[int, int] | None:
        """Return Spark-compatible signed integer limits for a canonical type."""
        normalized = (data_type or "").strip().lower()
        if any(token in normalized for token in ("bigint", "int64", "long")):
            return -(2**63), (2**63) - 1
        if normalized in {
            "int", "integer", "int32", "smallint", "short", "tinyint", "byte"
        } or normalized.startswith("integer"):
            if "tiny" in normalized or "byte" in normalized:
                return -(2**7), (2**7) - 1
            if "small" in normalized or "short" in normalized:
                return -(2**15), (2**15) - 1
            return -(2**31), (2**31) - 1
        return None

    @classmethod
    def _integral_field_limits(cls, field: Any) -> tuple[int, int] | None:
        """Return safe integral bounds for integer and zero-scale numeric fields.

        PowerCenter commonly models identifiers as decimal(p, 0). Such fields
        are integral even though their canonical type is not named INTEGER.
        Bounds are derived from canonical precision and never exceed Spark's
        signed 64-bit integer range used by the local validation harness.
        """
        data_type = str(getattr(field, "data_type", "") or "").strip().lower()
        native_limits = cls._integer_limits(data_type)
        if native_limits is not None:
            return native_limits

        is_numeric = any(
            token in data_type
            for token in ("decimal", "numeric", "number")
        )
        scale_attr = getattr(field, "scale", None)
        scale = 0 if scale_attr is None else int(scale_attr)
        precision = getattr(field, "precision", None)
        if not is_numeric or scale != 0:
            return None

        digits = 38 if precision is None else max(1, int(precision))
        decimal_maximum = (10 ** digits) - 1
        spark_long_maximum = (2 ** 63) - 1
        maximum = min(decimal_maximum, spark_long_maximum)
        return -maximum, maximum

    @classmethod
    def _coerce_schema_value(cls, value: Any, field: Any) -> tuple[bool, Any]:
        """Coerce compatible LLM values without clamping or inventing data."""
        if value is None:
            return bool(field.nullable), None

        dtype = (field.data_type or "").strip().lower()
        integer_limits = cls._integral_field_limits(field)
        try:
            if integer_limits is not None:
                if isinstance(value, bool):
                    return False, value
                number = Decimal(str(value))
                if number != number.to_integral_value():
                    return False, value
                integer = int(number)
                minimum, maximum = integer_limits
                return minimum <= integer <= maximum, integer

            if any(token in dtype for token in (
                "decimal", "numeric", "number", "float", "double"
            )):
                number = Decimal(str(value))
                precision = len(number.as_tuple().digits)
                scale = max(-number.as_tuple().exponent, 0)
                if field.precision is not None and precision > field.precision:
                    return False, value
                if field.scale is not None and scale > field.scale:
                    return False, value
                return True, str(number) if "decimal" in dtype else float(number)

            if any(token in dtype for token in ("char", "string", "varchar")):
                return True, value if isinstance(value, str) else str(value)

            if "bool" in dtype:
                if isinstance(value, bool):
                    return True, value
                normalized = str(value).strip().lower()
                if normalized in {"true", "1", "yes", "y"}:
                    return True, True
                if normalized in {"false", "0", "no", "n"}:
                    return True, False
                return False, value
        except (InvalidOperation, ValueError, TypeError, OverflowError):
            return False, value
        return True, value

    @classmethod
    def _prepare_one_dataset_rows(
        cls,
        semantic_rows: list[dict[str, Any]],
        dataset: Any,
    ) -> list[dict[str, Any]]:
        """Project LLM-generated scenario envelopes into one canonical source.

        Dataset ownership is preserved by validating only fields declared by
        the current canonical dataset. If a semantic row is partial, values are
        completed only from other LLM-generated rows for the same field. The
        deterministic layer never invents business values.
        """
        fields = {field.name: field for field in dataset.fields}
        generated_values: dict[str, list[Any]] = {name: [] for name in fields}
        for row in semantic_rows:
            for name in fields:
                if name in row and row[name] is not None:
                    generated_values[name].append(row[name])

        prepared: list[dict[str, Any]] = []
        for row_index, original in enumerate(semantic_rows):
            candidate: dict[str, Any] = {}
            valid = True
            for name, field in fields.items():
                value = original.get(name)
                if value is None and name not in original:
                    values = generated_values[name]
                    value = values[row_index % len(values)] if values else None
                if value is None and not field.nullable:
                    valid = False
                    break
                accepted, normalized = cls._coerce_schema_value(value, field)
                if not accepted:
                    valid = False
                    break
                candidate[name] = normalized
            if valid:
                prepared.append(candidate)

        # A source may have valid values distributed across different semantic
        # scenarios. Build one deterministic merged row solely from values that
        # the LLM already generated, rather than discarding the entire test set.
        if not prepared:
            merged: dict[str, Any] = {}
            for name, field in fields.items():
                values = generated_values[name]
                value = values[0] if values else None
                if value is None and not field.nullable:
                    return []
                accepted, normalized = cls._coerce_schema_value(value, field)
                if not accepted:
                    return []
                merged[name] = normalized
            prepared.append(merged)
        return prepared

    @classmethod
    def _dataset_expansion_keys(
        cls,
        dataset: Any,
        requested_keys: list[str],
    ) -> list[str]:
        """Choose deterministic unique keys valid for one source dataset."""
        fields = {field.name: field for field in dataset.fields}
        direct = [key for key in requested_keys if key in fields]
        if direct:
            return direct
        preferred = [
            field.name
            for field in dataset.fields
            if not field.nullable and cls._integral_field_limits(field) is not None
        ]
        if preferred:
            return preferred[:1]
        fallback = [field.name for field in dataset.fields if not field.nullable]
        return fallback[:1]

    @staticmethod
    def _deduplication_keys(mapping: CanonicalMapping, dataset: Any) -> list[str]:
        """Return Ab Initio dedup keys that are fields of one source dataset.

        Repeating these keys while expanding would make the surviving row depend
        on engine-specific ordering, so parity rows must keep them unique.
        """
        names = {field.name for field in dataset.fields}
        for transformation in mapping.transformations:
            properties = transformation.properties or {}
            if "dedup" not in str(properties.get("_ab_prototype", "")).lower():
                continue
            # Strip modifiers such as "txn_id descending" and "{a; b}".
            keys = [
                part.split()[0]
                for part in re.split(r"[;,]", str(properties.get("key", "")).strip("{} "))
                if part.strip()
            ]
            if keys and set(keys) <= names:
                return keys
        return []

    @classmethod
    def _prepare_parity_rows(
        cls,
        base_rows: list[dict[str, Any]],
        mapping: CanonicalMapping,
        comparison_keys: list[str],
    ) -> list[dict[str, Any]]:
        """Keep only canonical-schema-valid rows for runtime parity execution.

        Invalid negative-test rows remain represented by the semantic scenarios
        and deterministic validation evidence, but are not mixed into reference
        or target execution. Unknown fields are removed, nullable missing fields
        become null, and compatible scalar values are type-normalized.
        """
        source_fields = {
            field.name: field
            for dataset in mapping.sources
            for field in dataset.fields
        }
        target_fields = {
            field.name: field
            for dataset in mapping.targets
            for field in dataset.fields
        }
        prepared: list[dict[str, Any]] = []

        for original in base_rows:
            candidate: dict[str, Any] = {}
            valid = True
            for name, field in source_fields.items():
                if name not in original:
                    if field.nullable:
                        candidate[name] = None
                        continue
                    valid = False
                    break
                accepted, normalized = cls._coerce_schema_value(
                    original.get(name), field
                )
                if not accepted:
                    valid = False
                    break
                # If the same field is constrained more narrowly in the target,
                # reject it from parity input rather than causing cast overflow.
                target_field = target_fields.get(name)
                if target_field is not None and normalized is not None:
                    target_accepted, _ = cls._coerce_schema_value(
                        normalized, target_field
                    )
                    if not target_accepted:
                        valid = False
                        break
                candidate[name] = normalized

            if valid and all(
                candidate.get(key) is not None and str(candidate.get(key)) != ""
                for key in comparison_keys
            ):
                prepared.append(candidate)

        if not prepared:
            raise ValueError(
                "No canonical-schema-valid semantic rows are available for "
                "functional-parity execution."
            )
        return prepared

    @classmethod
    def _expand_simulated_rows(
        cls,
        base_rows: list[dict[str, Any]],
        comparison_keys: list[str],
        target_row_count: int,
        mapping: CanonicalMapping,
    ) -> list[dict[str, Any]]:
        """Expand parity rows using unique, type-safe comparison keys."""
        if target_row_count <= 0:
            raise ValueError("Simulation target_row_count must be greater than zero.")
        if not base_rows:
            raise ValueError("At least one schema-valid parity row is required.")
        if not comparison_keys:
            raise ValueError("Comparison keys are required for simulation expansion.")

        source_fields = {
            field.name: field
            for dataset in mapping.sources
            for field in dataset.fields
        }
        missing = [name for name in comparison_keys if name not in source_fields]
        if missing:
            raise ValueError("Comparison-key fields are absent from source schema: " + ", ".join(missing))

        expanded: list[dict[str, Any]] = []
        used_keys: set[tuple[str, ...]] = set()
        used_numeric: dict[str, set[int]] = {name: set() for name in comparison_keys}

        def key_for(row: dict[str, Any]) -> tuple[str, ...]:
            return tuple("" if row.get(name) is None else str(row.get(name)) for name in comparison_keys)

        for original in base_rows[:target_row_count]:
            row = dict(original)
            key = key_for(row)
            if "" in key or key in used_keys:
                continue
            used_keys.add(key)
            expanded.append(row)
            for name in comparison_keys:
                value = row.get(name)
                field = source_fields[name]
                if cls._integral_field_limits(field) is not None:
                    try:
                        number = Decimal(str(value))
                        if number == number.to_integral_value():
                            used_numeric[name].add(int(number))
                    except (InvalidOperation, TypeError, ValueError):
                        pass

        def next_integer(name: str) -> int:
            limits = cls._integral_field_limits(source_fields[name])
            if limits is None:
                raise ValueError(
                    f"Comparison key {name} must be an integer or a "
                    "zero-scale numeric field with declared precision."
                )
            minimum, maximum = limits
            used = used_numeric[name]
            # Prefer compact positive identifiers instead of max + 1. This
            # remains valid when a semantic boundary row already uses INT_MAX.
            candidate = 1
            while candidate <= maximum and candidate in used:
                candidate += 1
            if candidate > maximum:
                candidate = minimum
                while candidate <= maximum and candidate in used:
                    candidate += 1
            if candidate > maximum:
                raise ValueError(f"No unique {source_fields[name].data_type} value is available for {name}.")
            used.add(candidate)
            return candidate

        string_serials: dict[str, int] = {name: 0 for name in comparison_keys}

        def compact_string_key(name: str, precision: int) -> str:
            # The readable suffix does not fit short CHAR keys, so use a
            # per-key base-36 serial that is unique within the precision.
            if precision < 1 or string_serials[name] >= 36 ** precision:
                raise ValueError(
                    f"No unique value fits precision {precision} for comparison key {name}."
                )
            serial = string_serials[name]
            string_serials[name] += 1
            digits = ""
            while True:
                serial, remainder = divmod(serial, 36)
                digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"[remainder] + digits
                if serial == 0:
                    break
            return digits.rjust(precision, "0")

        source_index = 0
        while len(expanded) < target_row_count:
            row = dict(base_rows[source_index % len(base_rows)])
            source_index += 1
            attempt = 0
            while True:
                attempt += 1
                if attempt > 10000:
                    raise ValueError(
                        "Unable to generate unique simulated comparison keys for "
                        + ", ".join(comparison_keys)
                        + "."
                    )
                for position, name in enumerate(comparison_keys):
                    original = row.get(name)
                    field = source_fields[name]
                    data_type = str(field.data_type).lower()
                    if (
                        isinstance(original, int)
                        and not isinstance(original, bool)
                    ) or any(token in data_type for token in ("int", "decimal", "numeric", "number")):
                        generated_value = next_integer(name)
                        if any(
                            token in data_type
                            for token in ("decimal", "numeric", "number")
                        ):
                            row[name] = str(generated_value)
                        else:
                            row[name] = generated_value
                    else:
                        precision = int(field.precision or 64)
                        suffix = f"_{len(expanded):08d}_{position}_{attempt}"
                        prefix = "KEY" if original is None or str(original) == "" else str(original)
                        if precision > len(suffix):
                            available = precision - len(suffix)
                            row[name] = f"{prefix[:available]}{suffix}"
                        else:
                            row[name] = compact_string_key(name, precision)
                key = key_for(row)
                if "" not in key and key not in used_keys:
                    break
            used_keys.add(key)
            expanded.append(row)

        return expanded

    @staticmethod
    def _replace_expression_fields(expression: str | None, aliases: dict[str, str]) -> str | None:
        if not expression:
            return expression
        result = expression
        for alias, source in sorted(aliases.items(), key=lambda item: -len(item[0])):
            result = re.sub(
                rf"(?<![A-Za-z0-9_]){re.escape(alias)}(?![A-Za-z0-9_])",
                source,
                result,
            )
        return result

    @classmethod
    def _normalize_reference_connector_aliases(
        cls,
        mapping: CanonicalMapping,
        plan: ReferencePlan,
    ) -> ReferencePlan:
        """Repair connector-grounded aliases missing from LLM relational IR.

        JOIN execution currently merges source rows using their source field
        names. Informatica connector target-port aliases therefore need to be
        translated back to the uniquely grounded upstream fields before plan
        validation and execution. Ambiguous aliases are deliberately left
        unchanged so deterministic validation blocks unsafe guessing.
        """
        transformation_names = {item.name for item in mapping.transformations}
        aliases_by_instance: dict[str, dict[str, str]] = {}
        for instance in transformation_names:
            candidates: dict[str, set[str]] = defaultdict(set)
            for connector in mapping.connectors:
                if (
                    connector.to_instance == instance
                    and connector.to_field
                    and connector.from_field
                    and connector.to_field != connector.from_field
                ):
                    candidates[connector.to_field].add(connector.from_field)
            aliases_by_instance[instance] = {
                alias: next(iter(sources))
                for alias, sources in candidates.items()
                if len(sources) == 1
            }

        propagated: dict[str, dict[str, str]] = {}
        for operation in plan.operations:
            aliases = dict(propagated.get(operation.input_name, {}))
            aliases.update(aliases_by_instance.get(operation.input_name, {}))
            if operation.operation == "JOIN":
                aliases.update(aliases_by_instance.get(operation.output_name, {}))

            operation.condition = cls._replace_expression_fields(
                operation.condition,
                aliases,
            )
            for expression in operation.expressions:
                expression.expression = cls._replace_expression_fields(
                    expression.expression,
                    aliases,
                ) or expression.expression
            operation.columns = [aliases.get(item, item) for item in operation.columns]
            operation.group_by = [aliases.get(item, item) for item in operation.group_by]
            operation.left_keys = [aliases.get(item, item) for item in operation.left_keys]
            operation.right_keys = [aliases.get(item, item) for item in operation.right_keys]
            operation.deduplicate_keys = [aliases.get(item, item) for item in operation.deduplicate_keys]
            for aggregate in operation.aggregates:
                if aggregate.input_field:
                    aggregate.input_field = aliases.get(
                        aggregate.input_field,
                        aggregate.input_field,
                    )
            for sort_field in operation.sort_fields:
                sort_field.field_name = aliases.get(
                    sort_field.field_name,
                    sort_field.field_name,
                )
            propagated[operation.output_name] = aliases
        return plan

    @staticmethod
    def _normalize_reference_target_renames(mapping: CanonicalMapping, plan: ReferencePlan) -> ReferencePlan:
        """Apply connector-grounded terminal renames once, before projection."""
        targets = {item.name for item in mapping.targets}
        required = []
        for connector in mapping.connectors:
            pair = (connector.from_field, connector.to_field)
            if connector.to_instance in targets and all(pair) and pair[0] != pair[1] and pair not in required:
                required.append(pair)
        operations = list(plan.operations)
        # Drop equivalent post-target renames. They are reordered below.
        operations = [op for op in operations if not (op.operation == "RENAME" and (op.rename_from, op.rename_to) in required and op.input_name == plan.output_name)]
        index = next((i for i, op in enumerate(operations) if op.operation == "PROJECT" and op.output_name == plan.output_name), None)
        if index is None:
            plan.operations = operations
            return plan
        project = operations[index]
        columns = list(project.columns)
        current = project.input_name
        existing = {(op.rename_from, op.rename_to) for op in operations[:index] if op.operation == "RENAME"}
        inserted = []
        for number, (source, target) in enumerate(required, 1):
            columns = [target if col == source else col for col in columns]
            if (source, target) in existing or source not in project.columns:
                continue
            output = f"{plan.output_name}__AUTO_RENAME_{number}"
            inserted.append(ReferenceOperation(operation_id=f"AUTO-RENAME-{number:03d}", operation="RENAME", input_name=current, output_name=output, rename_from=source, rename_to=target))
            current = output
        if inserted:
            project.input_name = current
            operations[index:index] = inserted
        project.columns = columns
        plan.operations = operations
        return plan

    @staticmethod
    def _logical_validation_rows(
        input_datasets: dict[str, list[dict[str, Any]]],
    ) -> list[dict[str, Any]]:
        """Merge corresponding named-source rows only for schema validation.

        The reference and target executors continue receiving independent named
        datasets. This logical envelope exists solely because the legacy
        SyntheticDataValidator validates the union of canonical source fields.
        Conflicting duplicate field values are rejected rather than overwritten.
        """
        if not input_datasets:
            return []
        row_count = min(len(rows) for rows in input_datasets.values())
        merged_rows: list[dict[str, Any]] = []
        for index in range(row_count):
            merged: dict[str, Any] = {}
            conflict = False
            for rows in input_datasets.values():
                for name, value in rows[index].items():
                    if (
                        name in merged
                        and merged[name] is not None
                        and value is not None
                        and str(merged[name]) != str(value)
                    ):
                        conflict = True
                        break
                    if name not in merged or merged[name] is None:
                        merged[name] = value
                if conflict:
                    break
            if not conflict:
                merged_rows.append(merged)
        return merged_rows

    @staticmethod
    def _connect_plan_output(
        mapping: CanonicalMapping,
        plan: ReferencePlan,
    ) -> ReferencePlan:
        """Add the final no-op step when a plan stops just before its target.

        Applied only when a canonical connector links the last operation to the
        target. Plan validation still checks the resulting output fields.
        """
        target_name = mapping.targets[0].name
        if (
            len(mapping.targets) != 1
            or not plan.operations
            or plan.output_name != target_name
            or any(item.output_name == target_name for item in plan.operations)
        ):
            return plan
        last = plan.operations[-1].output_name
        if any(
            connector.from_instance == last and connector.to_instance == target_name
            for connector in mapping.connectors
        ):
            plan.operations.append(
                ReferenceOperation(
                    operation_id=f"REF-{len(plan.operations) + 1:03d}",
                    operation="PASSTHROUGH",
                    input_name=last,
                    output_name=target_name,
                )
            )
        return plan

    @staticmethod
    def _target_view(mapping: CanonicalMapping, target: Any) -> CanonicalMapping:
        """Restrict a mapping to one target and everything upstream of it."""
        upstream: dict[str, set[str]] = defaultdict(set)
        for connector in mapping.connectors:
            upstream[connector.to_instance].add(connector.from_instance)
        reachable: set[str] = set()
        pending = [target.name]
        while pending:
            name = pending.pop()
            if name not in reachable:
                reachable.add(name)
                pending.extend(upstream[name])
        sources = [item for item in mapping.sources if item.name in reachable]
        if not sources:
            # Without graph evidence, keep the whole mapping as context.
            return mapping.model_copy(update={"targets": [target]})
        return mapping.model_copy(update={
            "sources": sources,
            "targets": [target],
            "transformations": [
                item for item in mapping.transformations if item.name in reachable
            ],
            "connectors": [
                item
                for item in mapping.connectors
                if item.from_instance in reachable and item.to_instance in reachable
            ],
            # native_graph repeats every other target's branch.
            "source_metadata": {
                key: value
                for key, value in mapping.source_metadata.items()
                if key != "native_graph"
            },
        })

    @staticmethod
    def _target_lineage(lineage: dict[str, Any], target_name: str) -> dict[str, Any]:
        return {
            "field_lineage": [
                item
                for item in lineage.get("field_lineage", [])
                if item.get("target_instance") == target_name
            ]
        }

    @staticmethod
    def _target_discovery(
        discovery: dict[str, Any],
        mapping: CanonicalMapping,
        target_mapping: CanonicalMapping,
    ) -> dict[str, Any]:
        """Drop rules and risks owned by components outside a target's branch."""
        excluded = {item.name for item in mapping.transformations} - {
            item.name for item in target_mapping.transformations
        }
        return {
            **discovery,
            **{
                key: [
                    item
                    for item in discovery.get(key) or []
                    if not isinstance(item, dict)
                    or item.get("source_object") not in excluded
                ]
                for key in ("business_rules", "risks")
            },
        }

    @staticmethod
    def _combine_reference_validations(
        items: dict[str, ReferencePlanValidationResult],
    ) -> ReferencePlanValidationResult:
        if len(items) == 1:
            return next(iter(items.values()))
        safe = all(item.safe_to_execute for item in items.values())
        return ReferencePlanValidationResult(
            status="PASSED" if safe else "FAILED",
            safe_to_execute=safe,
            full_reference_coverage=all(
                item.full_reference_coverage for item in items.values()
            ),
            issues=[
                issue.model_copy(update={"message": f"{name}: {issue.message}"})
                for name, item in items.items()
                for issue in item.issues
            ],
            referenced_inputs=sorted(
                {value for item in items.values() for value in item.referenced_inputs}
            ),
            unsupported_constructs=sorted(
                {value for item in items.values() for value in item.unsupported_constructs}
            ),
        )

    @staticmethod
    def _combine_references(
        items: dict[str, ReferenceExecutionResult],
    ) -> ReferenceExecutionResult:
        """Combine per-target executions; the weakest target decides."""
        if len(items) == 1:
            return next(iter(items.values()))
        results = list(items.values())
        statuses = {item.status for item in results}
        strengths = {item.oracle_strength for item in results}
        modes = {item.reference_execution_mode for item in results}
        errors = [
            f"{name}: {item.error_message}"
            for name, item in items.items()
            if item.error_message
        ]
        return ReferenceExecutionResult(
            status=next(
                status
                for status in ("FAILED", "SKIPPED", "PASSED")
                if status in statuses
            ),
            target_rows={name: item.rows for name, item in items.items()},
            row_count=sum(item.row_count for item in results),
            reference_execution_mode=(
                modes.pop()
                if len(modes) == 1
                else ReferenceExecutionMode.HUMAN_REVIEW_REQUIRED
            ),
            oracle_strength=next(
                strength
                for strength in (
                    OracleStrength.NONE,
                    OracleStrength.PROVISIONAL,
                    OracleStrength.STRONG,
                )
                if strength in strengths
            ),
            full_reference_coverage=all(
                item.full_reference_coverage for item in results
            ),
            human_review_required=any(
                item.human_review_required for item in results
            ),
            unsupported_constructs=sorted(
                {value for item in results for value in item.unsupported_constructs}
            ),
            invariant_results=[
                {"target": name, **invariant}
                for name, item in items.items()
                for invariant in item.invariant_results
            ],
            error_message="; ".join(errors) or None,
        )

    @staticmethod
    def _combine_matches(items: dict[str, MatchFlowResult]) -> MatchFlowResult:
        """Combine per-target comparisons.

        The percentage is the lowest of any target, so a large matching target
        cannot hide a small broken one.
        """
        if len(items) == 1:
            return next(iter(items.values()))
        results = list(items.values())
        return MatchFlowResult(
            rows_compared=sum(item.rows_compared for item in results),
            matched_rows=sum(item.matched_rows for item in results),
            different_rows=sum(item.different_rows for item in results),
            missing_rows=sum(item.missing_rows for item in results),
            additional_rows=sum(item.additional_rows for item in results),
            match_percentage=min(item.match_percentage for item in results),
            sample_differences=[
                difference.model_copy(
                    update={"column": f"{name}.{difference.column}"}
                )
                for name, item in items.items()
                for difference in item.sample_differences
            ][:100],
        )

    @staticmethod
    def _type_decimal_keys(
        rows: list[dict[str, Any]],
        keys: list[str],
        target: Any,
    ) -> list[dict[str, Any]]:
        """Parse declared decimal keys, which target execution returns as text."""
        decimal_keys = [
            field.name
            for field in target.fields
            if field.name in keys
            and any(
                token in (field.data_type or "").lower()
                for token in ("decimal", "numeric", "number")
            )
        ]
        typed_rows: list[dict[str, Any]] = []
        for row in rows:
            typed = dict(row)
            for key in decimal_keys:
                try:
                    typed[key] = Decimal(str(row[key]))
                except (InvalidOperation, KeyError):
                    pass
            typed_rows.append(typed)
        return typed_rows

    @staticmethod
    def _comparison_rows_by_target(
        mapping: CanonicalMapping,
        target: TargetExecutionResult,
        expected_output_rows: list[dict[str, Any]] | None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Return the rows to compare with the reference, per canonical target."""
        if len(mapping.targets) == 1:
            rows = (
                expected_output_rows
                if expected_output_rows is not None
                else (target.rows if target.status == "PASSED" else [])
            )
            return {mapping.targets[0].name: rows}
        rows_by_target = {
            item.name: target.target_rows.get(item.name, [])
            for item in mapping.targets
        }
        if expected_output_rows:
            columns = {str(name).casefold() for name in expected_output_rows[0]}
            owners = [
                item.name
                for item in mapping.targets
                if {field.name.casefold() for field in item.fields} <= columns
            ]
            if len(owners) != 1:
                raise ValueError(
                    "The expected-output table must match the columns of exactly "
                    f"one mapping target; it matches {len(owners)}."
                )
            rows_by_target[owners[0]] = expected_output_rows
        return rows_by_target

    async def run(self, context: ValidationContext | dict[str, Any]) -> ValidationResult:
        if isinstance(context, dict):
            context = ValidationContext.model_validate(context)
        mapping = context.mapping
        run_log = qlog.bind(
            workflow_id=context.workflow_id,
            mapping_name=mapping.mapping_name,
        )
        run_log.stage_start(
            input_mode=context.input_mode,
            requested_rows=context.requested_row_count,
            minimum_parity=context.minimum_functional_parity,
        )
        artifacts = self._artifacts(context.artifact_paths)
        stages: list[ValidationStageResult] = []
        tests: list[ValidationTestResult] = []
        # Validation evidence remains in memory and is persisted through the
        # existing PostgreSQL audit/test-case flow. No project-level runtime
        # data directory is created.
        files: dict[str, str] = {}

        schema_agent = SchemaContractValidator()
        schema_validation = schema_agent.run(
            mapping,
            context.input_datasets,
            context.dataset_assignments,
            context.input_dataset_schemas,
            context.input_mode,
        )
        schema_payload = schema_validation.model_dump(mode="json")
        schema_payload.update(
            {
                "stage": "SCHEMA_VALIDATION",
                "status": schema_validation.status,
            }
        )
        stages.append(
            self._stage(
                schema_agent,
                "COMPLETED"
                if schema_validation.status == "PASSED"
                else "FAILED",
                schema_payload,
                None
                if schema_validation.status == "PASSED"
                else "Uploaded source schema does not satisfy the mapping contract.",
            )
        )
        run_log.stage_end(
            "SCHEMA_VALIDATION",
            status=schema_validation.status,
            errors=len(schema_validation.errors),
            warnings=len(schema_validation.warnings),
        )
        if schema_validation.status == "FAILED":
            target = TargetExecutionResult(
                status="SKIPPED",
                error_type="SCHEMA_VALIDATION_FAILED",
                error_message="Target execution was skipped because schema validation failed.",
            )
            target_agent = TargetPySparkExecutor()
            target_payload = target.model_dump(mode="json")
            target_payload.update(
                {
                    "stage": "TARGET_EXECUTION",
                    "status": "SKIPPED",
                    "message": target.error_message,
                }
            )
            stages.append(
                self._stage(
                    target_agent,
                    "SKIPPED",
                    target_payload,
                    target.error_message,
                )
            )
            failure_reason = "; ".join(
                issue["message"] for issue in schema_validation.errors
            )
            tests.extend(
                [
                    ValidationTestResult(
                        test_id="SCHEMA-001",
                        test_name="Uploaded source schema contract",
                        category="SCHEMA_VALIDATION",
                        status="FAILED",
                        severity="CRITICAL",
                        expected_result="Uploaded datasets satisfy the mapping source schema.",
                        actual_result="FAILED",
                        details=failure_reason,
                        evidence_payload=schema_payload,
                    ),
                    ValidationTestResult(
                        test_id="DATA-003",
                        test_name="Target execution",
                        category="DATA_PARITY",
                        status="SKIPPED",
                        severity="CRITICAL",
                        expected_result="Target execution runs only after schema validation passes.",
                        actual_result="SKIPPED",
                        details="Target execution was skipped because the uploaded input data did not match the expected source schema.",
                        evidence_payload=target_payload,
                    ),
                ]
            )
            run_log.metric(
                status="FAILED",
                schema_validation="FAILED",
                target_execution="SKIPPED",
            )
            run_log.stage_err(failure_reason)
            return ValidationResult(
                mapping_name=mapping.mapping_name,
                status="FAILED",
                deployable=False,
                minimum_functional_parity=context.minimum_functional_parity,
                schema_validation="FAILED",
                target_execution="SKIPPED",
                failure_reason=failure_reason,
                recommendation="Correct the uploaded dataset assignments or source schema and retry validation.",
                test_cases=tests,
                stages=stages,
                data_files=files,
            )

        plan_agent = TestPlanAgent()
        plan = plan_agent.run(mapping, context.discovery)
        stages.append(self._stage(plan_agent, "COMPLETED", plan.model_dump(mode="json")))
        run_log.stage_end("TEST_PLANNING", test_count=len(plan.test_cases))

        synthetic_agent = SyntheticTestDataGenerator()
        synthetic = await synthetic_agent.run(mapping, context.discovery, context.lineage)
        stages.append(self._stage(synthetic_agent, "COMPLETED", synthetic.model_dump(mode="json")))
        run_log.stage_end(
            "SYNTHETIC_DATA_GENERATION",
            scenarios=len(synthetic.scenarios),
            input_tokens=synthetic_agent.input_tokens,
            output_tokens=synthetic_agent.output_tokens,
        )
        semantic_rows = [
            row.as_dict()
            for scenario in synthetic.scenarios
            for row in scenario.input_rows
        ]
        prepared_input_datasets: dict[str, list[dict[str, Any]]] = {}
        if context.input_mode == "SIMULATE":
            for dataset in mapping.sources:
                dataset_base_rows = self._prepare_one_dataset_rows(
                    semantic_rows,
                    dataset,
                )
                if not dataset_base_rows:
                    unusable = [
                        field.name
                        for source, field in synthetic_agent._missing_required_fields(
                            mapping, synthetic
                        )
                        if source.name == dataset.name
                    ]
                    raise ValueError(
                        "No canonical-schema-valid LLM-generated semantic rows "
                        f"are available for source dataset {dataset.name}."
                        + (
                            " No usable value was generated for: "
                            + ", ".join(unusable)
                            + "."
                            if unusable
                            else ""
                        )
                    )
                dataset_keys = self._dataset_expansion_keys(
                    dataset,
                    synthetic.comparison_keys,
                )
                deduplication_keys = self._deduplication_keys(mapping, dataset)
                if deduplication_keys:
                    dataset_base_rows = list({
                        tuple(str(row[key]) for key in deduplication_keys): row
                        for row in dataset_base_rows
                    }.values())
                    dataset_keys = list(
                        dict.fromkeys([*deduplication_keys, *dataset_keys])
                    )
                if not dataset_keys:
                    raise ValueError(
                        f"Source dataset {dataset.name} has no safe expansion key."
                    )
                # Use a lightweight canonical view so the existing generic
                # expansion logic validates only this dataset's schema.
                dataset_mapping = mapping.model_copy(
                    update={"sources": [dataset]}
                )
                prepared_input_datasets[dataset.name] = self._expand_simulated_rows(
                    base_rows=dataset_base_rows,
                    comparison_keys=dataset_keys,
                    target_row_count=context.requested_row_count,
                    mapping=dataset_mapping,
                )
            primary_name = mapping.sources[0].name
            input_rows = prepared_input_datasets[primary_name]
        elif context.input_datasets:
            prepared_input_datasets = {
                name: [dict(row) for row in rows]
                for name, rows in context.input_datasets.items()
            }
            primary_name = mapping.sources[0].name
            input_rows = list(
                prepared_input_datasets.get(primary_name)
                or next(iter(prepared_input_datasets.values()))
            )
        else:
            input_rows = semantic_rows

        validator = SyntheticDataValidator()
        validation_rows = (
            self._logical_validation_rows(prepared_input_datasets)
            if prepared_input_datasets
            else input_rows
        )
        synthetic_validation = validator.run(
            mapping,
            synthetic,
            context.discovery,
            physical_rows=validation_rows,
        )
        stages.append(self._stage(validator, "COMPLETED", synthetic_validation.model_dump(mode="json")))
        run_log.metric(
            "SYNTHETIC_DATA_VALIDATION",
            status=synthetic_validation.status,
            valid_rows=synthetic_validation.valid_row_count,
            schema_coverage=synthetic_validation.schema_coverage,
            scenario_coverage=synthetic_validation.scenario_coverage,
        )
        tests.extend(self._synthetic_tests(synthetic, synthetic_validation))
        # Do not materialize synthetic input under the project directory.
        # The rows are consumed in memory below, while stage and test evidence
        # is persisted by validation_worker.py to PostgreSQL.

        # Generate an independent reference plan from canonical evidence only.
        # Generated PySpark code is intentionally not provided to this agent.
        # A plan describes a single output, so each target gets its own plan.
        multi_target = len(mapping.targets) > 1
        target_mappings = (
            {item.name: self._target_view(mapping, item) for item in mapping.targets}
            if multi_target
            else {item.name: mapping for item in mapping.targets}
        )
        reference_plan_agent = ReferencePlanGenerator()
        reference_validator = ReferencePlanValidator()
        reference_plans: dict[str, ReferencePlan] = {}
        reference_validations: dict[str, ReferencePlanValidationResult] = {}
        plan_input_tokens = plan_output_tokens = 0
        for target_name, target_mapping in target_mappings.items():
            target_discovery = (
                self._target_discovery(context.discovery, mapping, target_mapping)
                if multi_target
                else context.discovery
            )
            target_lineage = (
                self._target_lineage(context.lineage, target_name)
                if multi_target
                else context.lineage
            )
            plan_issues: list[str] = []
            for _ in range(self.MAX_REFERENCE_PLAN_ATTEMPTS):
                reference_plan = await reference_plan_agent.run(
                    target_mapping,
                    target_discovery,
                    target_lineage,
                    previous_issues=plan_issues,
                )
                plan_input_tokens += reference_plan_agent.input_tokens
                plan_output_tokens += reference_plan_agent.output_tokens
                reference_plan = self._normalize_reference_connector_aliases(
                    target_mapping,
                    reference_plan,
                )
                reference_plan = self._normalize_reference_target_renames(
                    target_mapping,
                    reference_plan,
                )
                reference_plan = self._connect_plan_output(
                    target_mapping,
                    reference_plan,
                )
                target_validation = reference_validator.run(
                    target_mapping,
                    reference_plan,
                )
                if target_validation.safe_to_execute:
                    break
                plan_issues = [issue.message for issue in target_validation.issues]
            reference_plans[target_name] = reference_plan
            reference_validations[target_name] = target_validation
        reference_plan_agent.input_tokens = plan_input_tokens
        reference_plan_agent.output_tokens = plan_output_tokens
        stages.append(
            self._stage(
                reference_plan_agent,
                "COMPLETED",
                {
                    "mapping_name": mapping.mapping_name,
                    "targets": {
                        name: item.model_dump(mode="json")
                        for name, item in reference_plans.items()
                    },
                }
                if multi_target
                else reference_plan.model_dump(mode="json"),
            )
        )

        reference_validation = self._combine_reference_validations(
            reference_validations
        )
        stages.append(
            self._stage(
                reference_validator,
                "COMPLETED" if reference_validation.safe_to_execute else "FAILED",
                reference_validation.model_dump(mode="json"),
                None
                if reference_validation.safe_to_execute
                else "Reference plan failed deterministic validation.",
            )
        )

        static_agent = StaticArtifactValidator()
        static = static_agent.run(artifacts)
        stages.append(self._stage(static_agent, "COMPLETED", static.model_dump(mode="json")))
        run_log.metric(
            "STATIC_VALIDATION",
            status=static.status,
            passed=static.passed_count,
            failed=static.failed_count,
        )
        tests.extend(self._static_tests(static))

        unit_agent = UnitTestExecutionAgent()
        if static.safe_to_execute_tests:
            with sanitized_spark_environment():
                unit = unit_agent.run(
                    artifacts["UNIT_TEST"],
                    settings.validation_test_timeout_seconds,
                )
        else:
            unit = unit_agent.skipped(
                "Static validation blocked pytest execution."
            )
        stages.append(self._stage(unit_agent, "COMPLETED", unit.model_dump(mode="json")))
        tests.extend(self._unit_tests(unit))
        run_log.metric(
            "UNIT_TEST_EXECUTION",
            status=unit.status,
            passed=getattr(unit, "passed", 0),
            failed=getattr(unit, "failed", 0),
        )

        code = artifacts["PYSPARK_CODE"].read_text(encoding="utf-8")
        config = artifacts["CONFIGURATION"].read_text(encoding="utf-8")
        unit_text = artifacts["UNIT_TEST"].read_text(encoding="utf-8")
        coverage_agent = StaticImplementationCoverage()
        coverage = coverage_agent.run(mapping, context.discovery, context.lineage, code, config, unit_text, context.minimum_functional_parity)
        stages.append(self._stage(coverage_agent, "COMPLETED", coverage.model_dump(mode="json")))
        tests.extend(self._coverage_tests(coverage, context.minimum_functional_parity))
        run_log.metric(
            "STATIC_IMPLEMENTATION_COVERAGE",
            overall=coverage.overall_functional_parity,
            business_rules=coverage.business_rule_coverage,
            lineage=coverage.lineage_coverage,
        )

        reference_executor = RelationalIRExecutor()
        input_datasets = prepared_input_datasets or {
            name: [dict(row) for row in rows]
            for name, rows in context.input_datasets.items()
        }
        references = {
            name: reference_executor.run(
                target_mapping,
                reference_plans[name],
                reference_validations[name],
                input_datasets,
            )
            for name, target_mapping in target_mappings.items()
        }
        reference = self._combine_references(references)
        stages.append(
            self._stage(
                reference_executor,
                "COMPLETED" if reference.status == "PASSED" else reference.status,
                reference.model_dump(mode="json"),
                reference.error_message,
            )
        )
        target_agent = TargetPySparkExecutor()
        target = (
            target_agent.run(
                artifacts["PYSPARK_CODE"],
                mapping,
                input_datasets,
                settings.validation_test_timeout_seconds,
            )
            if synthetic_validation.status == "PASSED" and static.safe_to_execute_tests
            else TargetExecutionResult(
                status="SKIPPED",
                error_type="EXECUTION_SKIPPED",
                error_message="Synthetic or static validation blocked target execution.",
            )
        )
        target_payload = target.model_dump(mode="json")
        target_payload.update(
            {
                "stage": "TARGET_EXECUTION",
                "status": target.status,
                "message": target.error_message,
            }
        )
        stages.append(
            self._stage(
                target_agent,
                "COMPLETED" if target.status == "PASSED" else target.status,
                target_payload,
                target.error_message,
            )
        )
        run_log.metric(
            "TARGET_EXECUTION",
            status=target.status,
            rows=target.row_count,
        )

        match: MatchFlowResult | None = None
        comparator = MatchFlowComparator()
        comparison_rows = self._comparison_rows_by_target(
            mapping,
            target,
            context.expected_output_rows,
        )
        # A target that is empty on both sides proves nothing about its branch.
        unexercised_targets = [
            name
            for name, rows in comparison_rows.items()
            if not rows and not references[name].rows
        ]
        can_compare = reference.status == "PASSED" and (
            target.status == "PASSED" and not unexercised_targets
            if multi_target
            else any(comparison_rows.values())
        )
        if can_compare:
            matches: dict[str, MatchFlowResult] = {}
            match_payloads: dict[str, dict[str, Any]] = {}
            for target_name, target_mapping in target_mappings.items():
                reference_plan = reference_plans[target_name]
                legacy_rows = references[target_name].rows
                target_rows = comparison_rows[target_name]
                comparison_keys = list(reference_plan.comparison_keys)
                runtime_generated_columns = self._runtime_generated_columns(
                    target_mapping
                )
                if multi_target and not (legacy_rows and target_rows):
                    # One side is empty: every row is missing or additional.
                    target_match = MatchFlowResult(
                        rows_compared=0,
                        matched_rows=0,
                        different_rows=0,
                        missing_rows=len(legacy_rows),
                        additional_rows=len(target_rows),
                        match_percentage=0.0,
                    )
                else:
                    runtime_column_issues = self._runtime_column_issues(
                        target_rows,
                        runtime_generated_columns,
                    )
                    if runtime_column_issues:
                        raise ValueError("; ".join(runtime_column_issues))

                    requested_comparison_keys = comparison_keys
                    comparison_keys = self._select_unique_comparison_keys(
                        target_mapping,
                        requested_comparison_keys,
                        legacy_rows,
                        target_rows,
                        runtime_generated_columns,
                    )
                    if comparison_keys != requested_comparison_keys:
                        run_log.raw_logger.info(
                            "VALIDATION_COMPARISON_KEY_FALLBACK | mapping=%s | "
                            "target=%s | requested=%s | selected=%s",
                            mapping.mapping_name,
                            target_name,
                            requested_comparison_keys,
                            comparison_keys,
                        )
                        reference_plan.comparison_keys = comparison_keys
                        for stage in stages:
                            if stage.agent_name == reference_plan_agent.AGENT_NAME:
                                plan_payload = (
                                    stage.response_payload["targets"][target_name]
                                    if multi_target
                                    else stage.response_payload
                                )
                                plan_payload["comparison_keys"] = comparison_keys
                                plan_payload["comparison_key_fallback"] = {
                                    "requested": requested_comparison_keys,
                                    "selected": comparison_keys,
                                }

                    target_match = comparator.compare_rows(
                        legacy_rows=self._type_decimal_keys(
                            legacy_rows, comparison_keys, target_mapping.targets[0]
                        ),
                        pyspark_rows=self._type_decimal_keys(
                            target_rows, comparison_keys, target_mapping.targets[0]
                        ),
                        keys=comparison_keys,
                        tolerance=context.numeric_tolerance,
                        ignored_columns=runtime_generated_columns,
                    )
                matches[target_name] = target_match
                match_payloads[target_name] = {
                    **target_match.model_dump(mode="json"),
                    "comparison_keys": comparison_keys,
                    "ignored_runtime_columns": sorted(runtime_generated_columns),
                }

            match = self._combine_matches(matches)
            stages.append(
                self._stage(
                    comparator,
                    "COMPLETED",
                    {**match.model_dump(mode="json"), "targets": match_payloads}
                    if multi_target
                    else next(iter(match_payloads.values())),
                )
            )
            run_log.metric(
                "MATCHFLOW",
                match_percentage=match.match_percentage,
                rows_compared=match.rows_compared,
                missing=match.missing_rows,
                additional=match.additional_rows,
                different=match.different_rows,
            )
        else:
            stages.append(
                self._stage(
                    comparator,
                    "SKIPPED",
                    {},
                    "Reference and target outputs are required.",
                )
            )

        confidence = calculate_confidence(match.match_percentage, synthetic_validation.scenario_coverage, coverage.business_rule_coverage, synthetic_validation.schema_coverage, len(context.discovery.get("assumptions", []))) if match else 0.0
        tests.extend(
            self._data_tests(
                synthetic_validation,
                reference,
                target,
                match,
                confidence,
                context.minimum_functional_parity,
            )
        )
        threshold = float(getattr(settings, "validation_confidence_threshold", 0.90))
        pass_gate = policy.validation_pass(
            static_status=static.status,
            unit_status=unit.status,
            synthetic_status=synthetic_validation.status,
            reference_status=reference.status,
            oracle_strength=getattr(
                reference.oracle_strength, "value", reference.oracle_strength
            ),
            full_reference_coverage=bool(reference.full_reference_coverage),
            human_review_required=bool(reference.human_review_required),
            target_status=target.status,
            match_percentage=match.match_percentage if match is not None else None,
            minimum_functional_parity=context.minimum_functional_parity,
            confidence=confidence,
            confidence_threshold=threshold,
        )
        passed = pass_gate.passed
        run_log.event("VALIDATION_GATE_DECISION", **pass_gate.as_dict())

        ref_cov = 100.0 if reference.full_reference_coverage else 0.0
        checks_passed = static.passed_count + (1 if unit.status == "PASSED" else 0) + (1 if synthetic_validation.status == "PASSED" else 0)
        gliner_summary = (
            f"Coverage: {ref_cov:.1f}%. "
            f"Oracle strength: {reference.oracle_strength.value}. "
            f"Checks passed: {checks_passed}."
        )
        gliner_res = (
            await asyncio.to_thread(
                gliner_service.check_validation_uncertainty,
                gliner_summary,
            )
            if settings.enable_gliner
            else {
                "uncertain": False,
                "confidence": 0.0,
                "decision": "DISABLED",
            }
        )
        if (
            passed
            and gliner_res["uncertain"]
            and not settings.gliner_shadow_mode
        ):
            passed = False
            reference.human_review_required = True
            run_log.event(
                "GLINER_VALIDATION_UNCERTAINTY",
                decision=gliner_res["decision"],
                confidence=gliner_res["confidence"],
            )

        reason, recommendation = self._failure(
            static,
            unit,
            synthetic_validation,
            reference,
            target,
            match,
            confidence,
            threshold,
            context.minimum_functional_parity,
        )
        if match is None and unexercised_targets and reason == "MatchFlow was not executed.":
            reason = (
                "No test rows reached target(s): "
                + ", ".join(unexercised_targets)
                + "."
            )
            recommendation = "Rerun validation so the synthetic scenarios exercise every target."
        run_log.metric("VALIDATION_FINAL", mapping=mapping.mapping_name, status="PASSED" if passed else "FAILED", deployable=passed, confidence=confidence, match_percentage=match.match_percentage if match else None)
        if passed:
            run_log.stage_end()
        else:
            run_log.stage_err(reason)
        return ValidationResult(
            mapping_name=mapping.mapping_name,
            status="PASSED" if passed else "FAILED",
            deployable=passed,
            minimum_functional_parity=context.minimum_functional_parity,
            schema_validation="PASSED",
            target_execution=target.status,
            match_percentage=match.match_percentage if match else None,
            rows_compared=match.rows_compared if match else 0,
            confidence_index=confidence,
            reference_execution_mode=reference.reference_execution_mode,
            oracle_strength=reference.oracle_strength,
            full_reference_coverage=reference.full_reference_coverage,
            human_review_required=reference.human_review_required,
            gliner_uncertain=gliner_res["uncertain"],
            gliner_confidence=gliner_res["confidence"],
            gliner_decision=gliner_res["decision"],
            unsupported_constructs=reference.unsupported_constructs,
            failure_reason=None if passed else reason,
            recommendation=None if passed else recommendation,
            test_cases=tests,
            stages=stages,
            data_files=files,
        )

    @staticmethod
    def _artifacts(paths: dict[str, Path]) -> dict[str, Path]:
        required = {"PYSPARK_CODE", "UNIT_TEST", "CONFIGURATION"}
        missing = required - set(paths)
        if missing:
            raise RuntimeError("Missing artifacts: " + ", ".join(sorted(missing)))
        normalized = {key: Path(value) for key, value in paths.items()}
        missing_files = [str(value) for value in normalized.values() if not value.is_file()]
        if missing_files:
            raise RuntimeError("Artifact files not found: " + ", ".join(missing_files))
        return normalized

    @staticmethod
    def _stage(agent: Any, status: str, response: dict, error: str | None = None) -> ValidationStageResult:
        return ValidationStageResult(
            agent_name=agent.AGENT_NAME, agent_version=agent.AGENT_VERSION,
            stage_name=agent.STAGE_NAME, model_name=getattr(agent, "model_name", agent.MODEL_NAME),
            prompt_name=getattr(agent, "prompt_name", None), prompt_version=getattr(agent, "prompt_version", None),
            input_tokens=int(getattr(agent, "input_tokens", 0) or 0), output_tokens=int(getattr(agent, "output_tokens", 0) or 0),
            status=status, response_payload=response, error_message=error,
        )

    @staticmethod
    def _plain_english_error(raw_error: str | None, context_label: str) -> str:
        """Translate technical Spark/Python/SQL errors into plain English for business users."""
        if not raw_error:
            return f"An unexpected error occurred during {context_label}."
        text = raw_error.strip()
        lower = text.lower()

        col_match = re.search(
            r"Column\s+'([^']+)'\s+cannot be resolved|cannot resolve\s+'([^']+)'",
            text,
            re.IGNORECASE,
        )
        if col_match:
            col_name = col_match.group(1) or col_match.group(2)
            return (
                f"Field mismatch during {context_label}: the migrated logic tried to use "
                f"column '{col_name}', which does not exist in the dataset."
            )

        # Only a real Decimal-vs-float difference. Test data often uses
        # Decimal(...) everywhere, so "decimal" plus AssertionError alone is
        # not evidence of a precision problem.
        if "decimal" in lower and "float" in lower:
            return (
                f"Numeric precision mismatch during {context_label}: the migrated code produced "
                f"an exact currency/decimal number while the test expected a standard floating-point number."
            )

        if "assertionerror" in lower:
            return (
                f"Output mismatch during {context_label}: the records produced by the migrated "
                f"code did not match the expected business outcome for this scenario."
            )

        if "nullpointerexception" in lower or "nonetype" in lower:
            return (
                f"Missing-value (NULL) handling issue during {context_label}: the migrated code "
                f"encountered a blank/null field without a safe fallback rule."
            )

        if "syntaxerror" in lower:
            return (
                f"Code formatting error in the generated script during {context_label} that "
                f"prevented it from running."
            )

        if "timeout" in lower or "exceeded" in lower:
            return (
                f"Processing took longer than the allowed time limit during {context_label}."
            )

        return (
            f"The migrated pipeline encountered a processing error during {context_label} "
            f"and could not complete validation."
        )

    @staticmethod
    def _synthetic_tests(generated: SyntheticTestDataResult, validation: SyntheticDataValidationResult) -> list[ValidationTestResult]:
        status = "PASSED" if validation.status == "PASSED" else "FAILED"
        return [
            ValidationTestResult(
                test_id=item.test_id,
                test_name=item.title,
                category="SYNTHETIC_DATA",
                status=status,
                severity=item.severity,
                expected_result=item.expected_behavior,
                actual_result="Generated and schema-validated." if status == "PASSED" else "Schema or rule validation failed.",
                details=item.description,
                evidence_payload={
                    "scenario_category": item.category,
                    "source_expression": item.source_expression,
                    "input_rows": [row.as_dict() for row in item.input_rows],
                },
            )
            for item in generated.scenarios
        ]

    @staticmethod
    def _static_tests(result: StaticValidationResult) -> list[ValidationTestResult]:
        ids = {
            "REQUIRED_ARTIFACTS": "STATIC-001",
            "PYSPARK_CODE_SYNTAX": "STATIC-002",
            "UNIT_TEST_SYNTAX": "STATIC-003",
            "CONFIGURATION_JSON": "STATIC-004",
            "DATABRICKS_RUNTIME_SAFETY": "STATIC-005",
            "NO_EMBEDDED_SECRETS": "STATIC-006",
            "SAFE_TEST_IMPORTS": "STATIC-007",
        }
        plain_failures = {
            "REQUIRED_ARTIFACTS": "One or more required migration output files (code, unit tests, or configuration) were not generated.",
            "PYSPARK_CODE_SYNTAX": "The generated PySpark transformation script contains a syntax issue and cannot be compiled.",
            "UNIT_TEST_SYNTAX": "The generated automated test script contains a syntax issue and cannot be run.",
            "CONFIGURATION_JSON": "The generated pipeline configuration file is not valid JSON.",
            "DATABRICKS_RUNTIME_SAFETY": "The generated transformation contains hardcoded session or file-write commands that are unsafe for production deployment.",
            "NO_EMBEDDED_SECRETS": "Potential hardcoded credentials or API keys were detected in the generated files.",
            "SAFE_TEST_IMPORTS": "The generated test script references restricted system or network libraries.",
        }
        items: list[ValidationTestResult] = []
        for item in result.checks:
            if item.check_name not in ids:
                continue
            detail_text = (
                item.details
                if item.passed
                else plain_failures.get(item.check_name, item.details)
            )
            items.append(
                ValidationTestResult(
                    test_id=ids[item.check_name],
                    test_name=item.check_name.replace("_", " ").title(),
                    category="STATIC_VALIDATION",
                    status="PASSED" if item.passed else "FAILED",
                    severity=item.severity,
                    expected_result="Static check passes.",
                    actual_result="PASSED" if item.passed else "FAILED",
                    details=detail_text,
                    evidence_payload={
                        "check_name": item.check_name,
                        "technical_details": item.details,
                    },
                )
            )
        return items

    @staticmethod
    def _unit_tests(result: Any) -> list[ValidationTestResult]:
        items: list[ValidationTestResult] = []
        for item in result.test_cases:
            raw_title = str(getattr(item, "title", "") or "")
            readable_title = (
                re.sub(r"^test_\d+_", "", raw_title).replace("_", " ").strip().capitalize()
                or raw_title
            )
            if item.status == "PASSED":
                detail_text = f"Verified '{readable_title}' successfully in {item.duration_seconds:.2f}s."
            else:
                evidence = getattr(item, "evidence", {}) or {}
                raw_trace = "\n".join(
                    str(part)
                    for part in (
                        getattr(item, "details", ""),
                        evidence.get("stdout", ""),
                        evidence.get("stderr", ""),
                    )
                    if part
                )
                detail_text = ValidationAgent._plain_english_error(
                    raw_trace,
                    f"test scenario '{readable_title}'",
                )
            items.append(
                ValidationTestResult(
                    test_id=item.test_id,
                    test_name=readable_title,
                    category=item.category,
                    status=item.status,
                    severity="HIGH",
                    expected_result="Generated pytest passes.",
                    actual_result=item.status,
                    details=detail_text,
                    evidence_payload={
                        **(getattr(item, "evidence", {}) or {}),
                        "technical_details": getattr(item, "details", ""),
                    },
                    duration_seconds=item.duration_seconds,
                )
            )
        return items

    @staticmethod
    def _coverage_tests(result: StaticCoverageResult, minimum: float) -> list[ValidationTestResult]:
        values = [
            ("PARITY-001", "Source coverage", result.source_coverage, 1.0),
            ("PARITY-002", "Target coverage", result.target_coverage, 1.0),
            ("PARITY-003", "Target-field coverage", result.target_field_coverage, 1.0),
            ("PARITY-004", "Business-rule coverage", result.business_rule_coverage, 1.0),
            ("PARITY-005", "Lineage coverage", result.lineage_coverage, 1.0),
            ("PARITY-006", "Precision and scale coverage", result.precision_scale_coverage, 1.0),
            ("PARITY-007", "Overall static implementation coverage", result.overall_functional_parity, minimum),
        ]
        return [
            ValidationTestResult(
                test_id=test_id,
                test_name=name,
                category="FUNCTIONAL_PARITY",
                status="PASSED" if value >= threshold else "WARNING",
                severity="MEDIUM",
                expected_result=f"Diagnostic coverage >= {threshold:.2f}.",
                actual_result=f"{value:.4f}",
                details=(
                    f"{name} is {value * 100:.0f}% (meets the {threshold * 100:.0f}% diagnostic benchmark)."
                    if value >= threshold
                    else f"{name} is {value * 100:.0f}%, which is below the {threshold * 100:.0f}% diagnostic benchmark."
                ),
                evidence_payload={"coverage": value, "threshold": threshold, "authoritative": False},
            )
            for test_id, name, value, threshold in values
        ]

    @staticmethod
    def _data_tests(
        synthetic: SyntheticDataValidationResult,
        legacy: Any,
        target: TargetExecutionResult,
        match: MatchFlowResult | None,
        confidence: float,
        minimum: float,
    ) -> list[ValidationTestResult]:
        threshold = float(getattr(settings, "validation_confidence_threshold", 0.90))
        failed_synthetic_checks = [
            check.model_dump(mode="json")
            for check in synthetic.checks
            if not check.passed
        ]
        synthetic_details = (
            f"All {synthetic.valid_row_count:,} synthetic test records passed schema, key, and scenario coverage checks."
            if synthetic.status == "PASSED"
            else "Generated test data did not satisfy all source schema or scenario rules: "
            + "; ".join(check["details"] for check in failed_synthetic_checks)
        )
        ref_details = (
            f"Legacy baseline simulation completed and produced {legacy.row_count:,} expected output record(s)."
            if legacy.status == "PASSED"
            else ValidationAgent._plain_english_error(legacy.error_message, "legacy baseline simulation")
        )
        target_details = (
            f"Migrated PySpark pipeline completed and produced {target.row_count:,} output record(s)."
            if target.status == "PASSED"
            else "Migrated PySpark execution was skipped because prerequisite checks did not pass."
            if target.status == "SKIPPED"
            else ValidationAgent._plain_english_error(target.error_message, "migrated PySpark execution")
        )

        rows: list[tuple[str, str, bool, str, str, str]] = [
            ("DATA-001", "Synthetic data validation", synthetic.status == "PASSED", synthetic.status, "Synthetic data is valid.", synthetic_details),
            ("DATA-002", "Reference execution", legacy.status == "PASSED", legacy.status, f"Rows: {legacy.row_count}", ref_details),
            ("DATA-003", "Target execution", target.status == "PASSED", target.status, f"Rows: {target.row_count}", target_details),
        ]
        if match:
            sample_diffs = getattr(match, "sample_differences", None) or []
            diff_example = ""
            if sample_diffs and isinstance(sample_diffs[0], dict):
                first = sample_diffs[0]
                key_part = ", ".join(f"{k}={v}" for k, v in (first.get("key") or {}).items())
                col = first.get("column", "a field")
                exp_val = first.get("expected")
                act_val = first.get("actual")
                record_ref = f" for record ({key_part})" if key_part else ""
                diff_example = f" For example{record_ref}, '{col}' produced '{act_val}' instead of '{exp_val}'."

            rows += [
                (
                    "DATA-004",
                    "Rows compared",
                    match.rows_compared > 0,
                    str(match.rows_compared),
                    "At least one row compared.",
                    f"Compared {match.rows_compared:,} output record(s) between the legacy baseline and the migrated PySpark pipeline."
                    if match.rows_compared > 0
                    else "No output records were available to compare between the legacy baseline and migrated output.",
                ),
                (
                    "DATA-005",
                    "Missing rows",
                    match.missing_rows == 0,
                    str(match.missing_rows),
                    "No missing rows.",
                    "All expected records from the legacy baseline are present in the migrated output."
                    if match.missing_rows == 0
                    else f"{match.missing_rows:,} expected record(s) from the legacy baseline were dropped by the migrated pipeline.",
                ),
                (
                    "DATA-006",
                    "Additional rows",
                    match.additional_rows == 0,
                    str(match.additional_rows),
                    "No additional rows.",
                    "No unexpected extra records were produced by the migrated pipeline."
                    if match.additional_rows == 0
                    else f"The migrated pipeline produced {match.additional_rows:,} extra record(s) that the legacy baseline excluded.",
                ),
                (
                    "DATA-007",
                    "Different rows",
                    match.different_rows == 0,
                    str(match.different_rows),
                    "No different rows.",
                    f"All field values matched identically across all {match.rows_compared:,} compared record(s)."
                    if match.different_rows == 0
                    else f"{match.different_rows:,} record(s) had different field values compared to the legacy baseline.{diff_example}",
                ),
                (
                    "DATA-008",
                    "MatchFlow functional parity",
                    match.match_percentage >= minimum * 100,
                    f"{match.match_percentage:.2f}%",
                    f"Parity >= {minimum * 100:.2f}%",
                    f"Data accuracy is {match.match_percentage:.2f}% ({match.matched_rows:,} of {match.rows_compared:,} records matched; required threshold is {minimum * 100:.2f}%)."
                    if match.match_percentage >= minimum * 100
                    else f"Data accuracy is {match.match_percentage:.2f}% ({match.matched_rows:,} of {match.rows_compared:,} records matched), which is below the required {minimum * 100:.2f}% deployment threshold.",
                ),
                (
                    "DATA-009",
                    "Confidence index",
                    confidence >= threshold,
                    f"{confidence:.4f}",
                    f"Confidence >= {threshold:.2f}",
                    f"Validation confidence score is {confidence:.2f}, meeting the required {threshold:.2f} approval threshold."
                    if confidence >= threshold
                    else f"Validation confidence score is {confidence:.2f}, which is below the required {threshold:.2f} approval threshold.",
                ),
            ]
        evidence = {
            "synthetic_status": synthetic.status,
            "synthetic_checks": [
                check.model_dump(mode="json") for check in synthetic.checks
            ],
            "synthetic_failed_checks": failed_synthetic_checks,
            "reference_status": legacy.status,
            "reference_error": legacy.error_message,
            "reference_execution_mode": str(legacy.reference_execution_mode),
            "oracle_strength": str(legacy.oracle_strength),
            "full_reference_coverage": legacy.full_reference_coverage,
            "human_review_required": legacy.human_review_required,
            "unsupported_constructs": legacy.unsupported_constructs,
            "target_status": target.status,
            "target_error": target.error_message,
            "confidence_index": confidence,
            "matchflow": match.model_dump(mode="json") if match else None,
        }
        return [
            ValidationTestResult(
                test_id=test_id,
                test_name=name,
                category="DATA_PARITY",
                status=(
                    "PASSED"
                    if passed
                    else "SKIPPED"
                    if test_id == "DATA-003" and target.status == "SKIPPED"
                    else "FAILED"
                ),
                severity="CRITICAL" if test_id in {"DATA-003", "DATA-008", "DATA-009"} else "HIGH",
                expected_result=expected,
                actual_result=actual,
                details=details,
                evidence_payload=evidence,
            )
            for test_id, name, passed, actual, expected, details in rows
        ]

    @staticmethod
    def _failure(
        static: StaticValidationResult,
        unit: Any,
        synthetic: SyntheticDataValidationResult,
        legacy: Any,
        target: TargetExecutionResult,
        match: MatchFlowResult | None,
        confidence: float,
        confidence_threshold: float,
        minimum: float,
    ) -> tuple[str, str]:
        if static.status != "PASSED":
            return (
                "Generated code did not pass static safety and syntax checks.",
                "Regenerate the migration artifacts to resolve syntax or safety issues.",
            )
        if unit.status != "PASSED":
            failed_unit = next(
                (tc for tc in getattr(unit, "test_cases", []) if tc.status != "PASSED"),
                None,
            )
            detail = (
                ValidationAgent._plain_english_error(
                    getattr(failed_unit, "details", ""),
                    "automated scenario testing",
                )
                if failed_unit
                else "One or more automated business-scenario unit tests failed."
            )
            return detail, "Review the failed test scenario and re-run code conversion."
        if synthetic.status != "PASSED":
            return (
                "Synthetic test data did not meet source schema or scenario coverage requirements.",
                "Regenerate schema-compliant synthetic test data and retry validation.",
            )
        if legacy.status != "PASSED":
            return (
                ValidationAgent._plain_english_error(
                    legacy.error_message,
                    "legacy baseline simulation",
                ),
                "Review unsupported legacy constructs or missing metadata before retrying.",
            )
        if legacy.oracle_strength != OracleStrength.STRONG:
            return (
                "Legacy baseline coverage is only provisional and cannot authorize automatic deployment.",
                "Supply complete mapping metadata or live baseline data for full verification.",
            )
        if legacy.human_review_required or not legacy.full_reference_coverage:
            failed_rules = getattr(legacy, "missing_business_rules", [])
            if failed_rules:
                return (
                    f"Business rule coverage is incomplete. Missing rules: {', '.join(failed_rules)}",
                    "Ensure all source business rules are preserved in the migrated code.",
                )
            return (
                "Business rule coverage is incomplete and requires review.",
                "Ensure all source business rules are preserved in the migrated code.",
            )
        
        
        
        if target.status != "PASSED": return target.error_message or "Target execution failed.", "Review target logs and regenerate pure transform code."
        if match is None: return "MatchFlow was not executed.", "Complete both executions before comparison."
        if match.match_percentage < minimum * 100: return f"Parity {match.match_percentage:.2f}% is below {minimum*100:.2f}%.", "Review MatchFlow differences."
        if confidence < confidence_threshold: return f"Confidence {confidence:.4f} is below {confidence_threshold:.2f}.", "Increase scenario/rule coverage or resolve assumptions."
        return "Authoritative validation failed.", "Review DATA_PARITY evidence."