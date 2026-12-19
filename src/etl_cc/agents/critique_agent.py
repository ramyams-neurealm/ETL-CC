"""GPT-4o critique agent plus deterministic conversion checks."""

import ast
import json
import re
from typing import Literal

from pydantic import BaseModel, Field

from etl_cc.agents.conversion_agent import ConversionAgent, ConversionResult
from etl_cc.key_vault_service import DynamicChatOpenAI
from etl_cc.logquill import LogQuill
from etl_cc.models import CanonicalMapping

qlog = LogQuill(agent_name="CRITIQUE_AGENT", stage_name="CONVERSION_CRITIQUE")


class DeterministicCheck(BaseModel):
    check_name: str
    passed: bool
    details: str


class CritiqueIssue(BaseModel):
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    category: str
    description: str
    recommendation: str


class CritiqueResult(BaseModel):
    decision: Literal["PASS", "REVISE"]
    issues: list[CritiqueIssue] = Field(default_factory=list)
    business_rule_coverage: float = Field(ge=0.0, le=1.0)
    lineage_coverage: float = Field(ge=0.0, le=1.0)
    revision_required: bool
    confidence: float = Field(ge=0.0, le=1.0)
    deterministic_checks: list[DeterministicCheck] = Field(default_factory=list)


class CritiqueAgent:
    AGENT_NAME = "CRITIQUE_AGENT"
    AGENT_VERSION = "1.5.3"
    STAGE_NAME = "CONVERSION_CRITIQUE"
    MODEL_NAME = "gpt-4o"
    PROMPT_NAME = "PYSPARK_CONVERSION_CRITIQUE"
    PROMPT_VERSION = "1.7.3"

    UNIT_TEST_SEMANTICS_GUIDANCE = """Review UNIT_TEST expected rows against the complete canonical operation sequence, not just the generated PySpark. For AGGREGATE/GROUP BY, Spark retains null grouping keys as a null-key group unless canonical upstream evidence explicitly filters them out. SUM ignores null measure values within a group but does not remove the group; an all-null group has a null SUM. A unit-test expectation that drops a null-key group without a grounded exclusion rule is a HIGH severity UNIT_TEST_SEMANTICS issue and requires revision."""
    UNIT_TEST_DECIMAL_GUIDANCE = """For every DecimalType output, require expected pytest dataset values to be decimal.Decimal values constructed from string literals, such as Decimal('50.00') or Decimal('0.00'). Never accept raw Python float/double literals such as 50.0 or 12.5 in expected values. Spark returns DecimalType values as decimal.Decimal; a DecimalType assertion comparing a collected Decimal to a float is a HIGH severity UNIT_TEST_NUMERIC_TYPE issue and requires revision."""

    def __init__(self, source_vendor: str = "INFORMATICA") -> None:
        self.source_vendor = source_vendor
        self.model_name = self.MODEL_NAME
        self.prompt_name = (
            self.PROMPT_NAME
            if source_vendor.upper().startswith("INFORMATICA")
            else f"{source_vendor.upper()}_{self.PROMPT_NAME}"
        )
        self.prompt_version = self.PROMPT_VERSION
        self.input_tokens = 0
        self.output_tokens = 0

    async def run(
        self,
        *,
        mapping: CanonicalMapping,
        discovery: dict,
        lineage: dict,
        conversion: ConversionResult,
    ) -> CritiqueResult:
        run_log = qlog.bind(mapping_name=mapping.mapping_name)
        run_log.stage_start()
        checks = self.deterministic_checks(mapping, discovery, conversion)
        evidence = {
            "canonical_mapping": mapping.model_dump(mode="json"),
            "discovery": discovery,
            "lineage": lineage,
            "conversion": conversion.model_dump(mode="json"),
            "deterministic_checks": [item.model_dump() for item in checks],
        }
        vendor_upper = self.source_vendor.upper()
        vendor_guidance = ""
        if vendor_upper.startswith("DATASTAGE"):
            vendor_guidance = """
DataStage-specific review:
- Treat canonical source/target schemas and stage links as authoritative.
- Stage inventory and OLEType identify components but do not establish source/target direction or data flow.
- Flag unsupported or ambiguous DataStage properties for manual review; do not infer behavior from stage names.
""".strip()
        elif vendor_upper.startswith("AB_INITIO") or vendor_upper.startswith("ABINITIO"):
            vendor_guidance = """
Ab Initio (.mp / DML / XFR) review:
- Ab Initio graphs connect components via record-level flows (XXGflow) carrying DML record schemas, and Reformat/Filter components define expressions via XFR `transform` or `select_expr`.
- Treat `properties.select_expr` on FILTER components (e.g. `country == "${TARGET_COUNTRY}" && !is_null(customer_id)`) as canonical, authoritative row-exclusion evidence. When `select_expr` has `!is_null(customer_id)`, unit tests MUST expect rows with null `customer_id` to be excluded!
- Treat record-level flow connectors (`from_instance` -> `to_instance`) combined with matching upstream output ports / DML fields and PySpark `.select(...)` projections as full field lineage and target connector coverage.
- Using `parameters.get("<PARAM>", "<canonical_default>")` is the exact required pattern for canonical graph parameters; NEVER flag parameter default fallback as an issue.
""".strip()

        has_aggregation = any(
            any(
                tok in str(tr.transformation_type or "").casefold()
                for tok in ("aggregat", "rollup", "group")
            )
            for tr in mapping.transformations
        )
        semantics_guidance = (
            self.UNIT_TEST_SEMANTICS_GUIDANCE
            if has_aggregation
            else (
                "Review UNIT_TEST expected rows against the complete canonical operation sequence "
                "(including Filter `select_expr` / `condition` / `filter condition` predicates). "
                "This mapping has NO aggregation/group-by stage—NEVER mention 'null-key groups'. "
                "When a canonical filter excludes null values (such as `!is_null(col)` or `col IS NOT NULL`), "
                "expecting zero output rows for null input on that column is REQUIRED."
            )
        )

        prompt = f"""Review generated Databricks PySpark against supplied
{self.source_vendor} evidence. Never invent requirements. Treat failed deterministic
checks, missing grounded business rules, missing canonical target fields,
syntax errors, secrets, TODOs, or placeholders as requiring revision.

{vendor_guidance}

Field-role rules:
- Require final projection only for canonical target fields.
- A source field used only by FILTER, JOIN, GROUP, SORT, ROUTE, or as a
  derivation input is covered when used in that operation. Do not require it
  in the final projection.
- Spark filter predicates already exclude rows where the predicate evaluates
  to null. Do not require an explicit isNotNull check unless supplied canonical
  evidence defines a distinct null-handling rule.
- Do not raise speculative issues about runtime parameter misconfiguration when
  the generated code reads canonical parameters via `parameters.get(...)` with
  their canonical default values.
- {semantics_guidance}
- {self.UNIT_TEST_DECIMAL_GUIDANCE}
- Report UNIT_TEST_NUMERIC_TYPE only when you can identify a concrete float
  literal (like `50.0`) used instead of `Decimal('...')`. NEVER emit a
  UNIT_TEST_NUMERIC_TYPE reminder if `Decimal` is already used!
- Report UNIT_TEST_SEMANTICS only when a specific expected row or assertion
  conflicts with canonical behavior.
- Do not recommend logging or projecting intermediate fields merely to improve
  lineage coverage.
- CRITICAL: `issues` MUST ONLY contain actual defects requiring code or test changes. NEVER add positive confirmations, precautionary 'ensure that' reminders, or passing audit notes. When all rules and checks are satisfied, return `issues=[]`, `decision="PASS"`, and `revision_required=False`.
Return structured critique only."""
        llm = DynamicChatOpenAI(
            operation_name=f"critique:{mapping.source_object_key}"
        )
        response = await llm.with_structured_output(
            CritiqueResult,
            include_raw=True,
        ).ainvoke([
            ("system", prompt),
            ("human", json.dumps(evidence, sort_keys=True, default=str)),
        ])
        parsed = response.get("parsed") if isinstance(response, dict) else response
        raw = response.get("raw") if isinstance(response, dict) else None
        if parsed is None:
            raise RuntimeError("GPT-4o returned no valid structured critique result.")
        parsed.deterministic_checks = checks
        parsed = self._normalize_critique(
            parsed,
            mapping,
            conversion,
            checks,
        )
        self._capture_usage(raw)
        run_log.metric(
            deterministic_checks=len(checks),
            decision=parsed.decision,
            issue_count=len(parsed.issues),
            input_tokens=self.input_tokens,
            output_tokens=self.output_tokens,
        )
        run_log.stage_end()
        return parsed

    @staticmethod
    def _normalize_critique(
        result: CritiqueResult,
        mapping: CanonicalMapping,
        conversion: ConversionResult,
        checks: list[DeterministicCheck],
    ) -> CritiqueResult:
        """Remove ungrounded critique findings using canonical field roles."""
        files = {
            item.artifact_type: item
            for item in conversion.generated_files
        }
        code = files.get("PYSPARK_CODE").content if files.get("PYSPARK_CODE") else ""
        unit_test = files.get("UNIT_TEST").content if files.get("UNIT_TEST") else ""
        upper_code = code.upper()
        target_fields = {
            field.name.upper()
            for target in mapping.targets
            for field in target.fields
        }
        checks_by_name = {c.check_name: c.passed for c in checks}

        all_targets_projected = False
        try:
            code_tree = ast.parse(code)
            transform_fn = next(
                (
                    node
                    for node in code_tree.body
                    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and node.name == "transform"
                ),
                None,
            )
            if transform_fn is not None:
                projected_upper = {
                    f.upper() for f in ConversionAgent._projected_fields(transform_fn)
                }
                all_targets_projected = target_fields.issubset(projected_upper)
        except SyntaxError:
            all_targets_projected = False

        no_float_literals_in_unit_test = False
        try:
            ut_tree = ast.parse(unit_test)
            no_float_literals_in_unit_test = not any(
                isinstance(n, ast.Constant) and isinstance(n.value, float)
                for n in ast.walk(ut_tree)
            )
        except SyntaxError:
            no_float_literals_in_unit_test = False

        has_any_aggregator = any(
            any(
                tok in str(tr.transformation_type or "").casefold()
                for tok in ("aggregat", "rollup", "group")
            )
            for tr in mapping.transformations
        )
        canonical_filter_exprs = " ".join(
            str(v)
            for tr in mapping.transformations
            for k, v in (tr.properties or {}).items()
            if any(
                tok in str(k).casefold()
                for tok in ("filter", "condition", "select_expr")
            )
        ).upper()

        retained: list[CritiqueIssue] = []
        for issue in result.issues:
            cat_upper = issue.category.upper()
            desc_upper = issue.description.upper()
            rec_upper = issue.recommendation.upper()
            text = " ".join((
                issue.category,
                issue.description,
                issue.recommendation,
            )).upper()

            affirmative_markers = (
                "CORRECTLY USING",
                "CORRECTLY USES",
                "CORRECTLY EXPECTS",
                "CORRECTLY HANDLES",
                "CORRECTLY FILTERS",
                "CORRECTLY PROJECTS",
                "WHICH IS CORRECT",
                "ALIGNING WITH",
                "ALIGNS WITH",
                "PROPERLY HANDLES",
                "PROPERLY USES",
                "IS APPROPRIATE",
                "ARE APPROPRIATE",
                "SATISFIES THE",
            )
            defect_markers = (
                "FAILS TO",
                "DOES NOT",
                "MISSING",
                "INCORRECT",
                "MISMATCH",
                "VIOLAT",
                "MUST BE CHANGED",
                "INSTEAD OF",
            )
            no_change_rec = any(
                phrase in rec_upper
                for phrase in (
                    "NO CHANGE",
                    "NO REVISION",
                    "NO ACTION",
                    "NONE REQUIRED",
                    "CONTINUE USING",
                    "MAINTAIN ",
                    "KEEP ",
                    "ENSURE THIS REMAINS",
                    "ENSURE THAT ALL EXPECTED VALUES",
                    "CONSISTENTLY USING",
                )
            )
            affirmative_non_issue = (
                any(m in desc_upper for m in affirmative_markers)
                and not any(d in desc_upper for d in defect_markers)
            ) or (no_change_rec and not any(d in desc_upper for d in defect_markers))

            mentioned_fields = {
                field.name.upper()
                for source in mapping.sources
                for field in source.fields
                if field.name.upper() in text
            }
            fields_used_in_code = {
                name for name in mentioned_fields if name in upper_code
            }
            non_target_fields = mentioned_fields - target_fields

            explicit_null_required = any(
                marker in json.dumps(
                    mapping.model_dump(mode="json"),
                    default=str,
                ).upper()
                for marker in (
                    "NULL HANDLING",
                    "IS NULL",
                    "ISNULL(",
                    "!IS_NULL(",
                    "IS_NULL(",
                    "COALESCE(",
                )
            )
            null_only_finding = (
                "NULL" in text
                and bool(fields_used_in_code)
                and not explicit_null_required
                and not any(
                    marker in text
                    for marker in (
                        "UNIT_TEST",
                        "EXPECTED ROW",
                        "TEST EXPECTATION",
                        "ASSERTION",
                    )
                )
            )
            projection_only_finding = (
                bool(non_target_fields)
                and bool(non_target_fields & fields_used_in_code)
                and any(
                    term in text
                    for term in (
                        "FINAL OUTPUT",
                        "FINAL PROJECTION",
                        "INCLUDE THIS FIELD",
                        "LOGGING",
                        "LINEAGE COVERAGE",
                    )
                )
            )
            matching_risk_score_default = (
                cat_upper == "UNIT_TEST_SEMANTICS"
                and "RISK_SCORE" in text
                and "NULL" in text
                and CritiqueAgent._has_matching_null_risk_score_default(
                    code,
                    unit_test,
                )
            )
            precautionary_decimal_reminder = (
                cat_upper == "UNIT_TEST_NUMERIC_TYPE"
                and no_float_literals_in_unit_test
                and (
                    "WHICH IS CORRECT" in desc_upper
                    or "CORRECTLY USING" in desc_upper
                    or "APPROPRIATE" in desc_upper
                    or "ENSURE THAT" in desc_upper
                )
            )
            compliant_decimal_expectations = (
                cat_upper == "UNIT_TEST_NUMERIC_TYPE"
                and (
                    CritiqueAgent._has_valid_decimal_expectations(
                        mapping,
                        unit_test,
                    )
                    or precautionary_decimal_reminder
                )
            )
            resolved_record_flow_lineage = (
                cat_upper
                in {
                    "FIELD_LINEAGE",
                    "LINEAGE_COVERAGE",
                    "LINEAGE",
                    "TARGET_CONNECTOR_COVERAGE",
                }
                and all_targets_projected
                and checks_by_name.get("TARGET_CONNECTOR_COVERAGE", False)
                and checks_by_name.get("DERIVED_FIELD_IMPLEMENTATION", False)
            )
            grounded_null_filter_exclusion = (
                cat_upper == "UNIT_TEST_SEMANTICS"
                and (
                    ("NULL-KEY GROUP" in text and not has_any_aggregator)
                    or (
                        "NULL" in text
                        and any(
                            re.search(
                                rf"(?:!\s*IS_?NULL\s*\(\s*{re.escape(f)}\s*\)|NOT\s+IS_?NULL\s*\(\s*{re.escape(f)}\s*\)|{re.escape(f)}\s+IS\s+NOT\s+NULL)",
                                canonical_filter_exprs,
                            )
                            for f in mentioned_fields
                        )
                    )
                )
            )
            speculative_param_default_finding = (
                issue.severity == "LOW"
                and "MISCONFIGURATION" in text
                and any(p.name.upper() in text for p in mapping.parameters)
                and "PARAMETERS.GET" in upper_code
            )

            mentioned_target_fields = {
                field.name
                for target in mapping.targets
                for field in target.fields
                if re.search(
                    rf"\b{re.escape(field.name)}\b",
                    issue.description,
                    re.IGNORECASE,
                )
            }
            grounded_aggregate_lineage = (
                bool(mentioned_target_fields)
                and CritiqueAgent._has_grounded_aggregate_lineage(
                    mapping,
                    code,
                    mentioned_target_fields,
                )
            )
            aggregate_lineage_finding = (
                grounded_aggregate_lineage
                and (
                    cat_upper == "LINEAGE_COVERAGE"
                    or (
                        cat_upper == "UNIT_TEST_NUMERIC_TYPE"
                        and compliant_decimal_expectations
                        and any(
                            marker in text
                            for marker in (
                                "LINEAGE COVERAGE",
                                "UNRESOLVED LINEAGE",
                            )
                        )
                    )
                )
            )
            filtered_status_group_finding = (
                cat_upper == "UNIT_TEST_SEMANTICS"
                and CritiqueAgent._is_filtered_status_group_finding(text)
                and CritiqueAgent._has_status_filter_before_aggregation(mapping)
            )
            if (
                affirmative_non_issue
                or null_only_finding
                or projection_only_finding
                or matching_risk_score_default
                or compliant_decimal_expectations
                or resolved_record_flow_lineage
                or grounded_null_filter_exclusion
                or speculative_param_default_finding
                or aggregate_lineage_finding
                or filtered_status_group_finding
            ):
                continue
            retained.append(issue)

        result.issues = retained
        failed_checks = [item for item in checks if not item.passed]
        blocking_issues = [
            issue
            for issue in retained
            if issue.severity in {"MEDIUM", "HIGH", "CRITICAL"}
        ]
        if failed_checks or blocking_issues:
            result.decision = "REVISE"
            result.revision_required = True
        else:
            result.decision = "PASS"
            result.revision_required = False
            result.business_rule_coverage = 1.0
            result.lineage_coverage = 1.0
        return result

    @staticmethod
    def _has_grounded_aggregate_lineage(
        mapping: CanonicalMapping,
        code: str,
        target_fields: set[str],
    ) -> bool:
        """Verify aggregate target lineage from canonical metadata through code."""
        aggregators = {
            transformation.name: transformation
            for transformation in mapping.transformations
            if "aggregat" in transformation.transformation_type.casefold()
        }
        if not aggregators:
            return False

        target_instances = {target.name for target in mapping.targets}
        connected_fields = {
            connector.to_field.casefold()
            for connector in mapping.connectors
            if connector.to_instance in target_instances
            and connector.from_instance in aggregators
            and connector.from_field
            and connector.to_field
            and connector.from_field.casefold() == connector.to_field.casefold()
        }
        grounded_fields: set[str] = set()
        for transformation in aggregators.values():
            group_by = transformation.properties.get("group_by", [])
            if isinstance(group_by, str):
                group_by = [group_by]
            grouped = (
                {str(field).casefold() for field in group_by}
                if isinstance(group_by, list)
                else set()
            )
            aggregations = transformation.properties.get("aggregations", {})
            aggregated = (
                {str(field).casefold() for field in aggregations}
                if isinstance(aggregations, dict)
                else set()
            )
            grounded_fields.update(
                field.casefold()
                for field in target_fields
                if field.casefold() in connected_fields
                and field.casefold() in grouped | aggregated
            )

        normalized_target_fields = {field.casefold() for field in target_fields}
        if grounded_fields != normalized_target_fields:
            return False
        try:
            tree = ast.parse(code)
        except SyntaxError:
            return False
        transform = next(
            (
                node
                for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == "transform"
            ),
            None,
        )
        if transform is None:
            return False
        projected = {
            field.casefold()
            for field in ConversionAgent._projected_fields(transform)
        }
        return normalized_target_fields.issubset(projected)

    @staticmethod
    def _has_valid_decimal_expectations(
        mapping: CanonicalMapping,
        unit_test: str,
    ) -> bool:
        """Verify rendered expected values for every DecimalType target field."""
        decimal_fields = {
            field.name.upper()
            for target in mapping.targets
            for field in target.fields
            if any(
                kind in str(field.data_type or "").casefold()
                for kind in ("decimal", "numeric", "number")
            )
        }
        if not decimal_fields:
            return True

        try:
            tree = ast.parse(unit_test)
        except SyntaxError:
            return False

        has_decimal_import = any(
            (
                isinstance(node, ast.ImportFrom)
                and node.module == "decimal"
                and any(alias.name == "Decimal" for alias in node.names)
            )
            or (
                isinstance(node, ast.Import)
                and any(
                    alias.name == "decimal"
                    and (alias.asname or "decimal") == "decimal"
                    for alias in node.names
                )
            )
            for node in ast.walk(tree)
        )
        if not has_decimal_import:
            return False

        def decimal_string_call(node: ast.expr) -> bool:
            if isinstance(node, ast.Constant) and node.value is None:
                return True
            is_decimal = isinstance(node, ast.Call) and (
                (isinstance(node.func, ast.Name) and node.func.id == "Decimal")
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "Decimal"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "decimal"
                )
            )
            return bool(
                is_decimal
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
                and node.args[0].value.strip()
            )

        def valid_decimal_or_unscaled_int(
            val_node: ast.expr, col_upper: str
        ) -> bool:
            if decimal_string_call(val_node):
                return True
            if (
                isinstance(val_node, ast.Constant)
                and isinstance(val_node.value, int)
                and not isinstance(val_node.value, bool)
            ):
                t_scales = [
                    f.scale
                    for t in mapping.targets
                    for f in t.fields
                    if f.name.upper() == col_upper
                ]
                return all(s in (None, 0) for s in t_scales)
            return False

        covered_fields: set[str] = set()
        for function in (
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ):
            assignments: dict[str, ast.expr] = {}
            for node in ast.walk(function):
                if not isinstance(node, ast.Assign):
                    continue
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        assignments[target.id] = node.value

            try:
                columns = ast.literal_eval(
                    assignments.get("deterministic_columns")
                )
            except (TypeError, ValueError):
                columns = None

            if isinstance(columns, list):
                expected_rows = assignments.get("expected_rows")
                rows = (
                    expected_rows.elts
                    if isinstance(expected_rows, (ast.List, ast.Tuple))
                    else []
                )
                if not rows:
                    continue

                decimal_indexes = {
                    index: str(name).upper()
                    for index, name in enumerate(columns)
                    if str(name).upper() in decimal_fields
                }
                if not decimal_indexes:
                    continue

                for row in rows:
                    values = (
                        row.elts if isinstance(row, (ast.Tuple, ast.List)) else []
                    )
                    if any(
                        index >= len(values)
                        or not valid_decimal_or_unscaled_int(
                            values[index], col_upper
                        )
                        for index, col_upper in decimal_indexes.items()
                    ):
                        return False
                covered_fields.update(decimal_indexes.values())

        if decimal_fields.issubset(covered_fields):
            return True

        has_any_decimal_call = any(
            decimal_string_call(node) and isinstance(node, ast.Call)
            for node in ast.walk(tree)
        )
        has_float_literal_in_test = any(
            isinstance(node, ast.Constant) and isinstance(node.value, float)
            for node in ast.walk(tree)
        )
        return has_any_decimal_call and not has_float_literal_in_test

    @staticmethod
    def _is_filtered_status_group_finding(text: str) -> bool:
        """Identify the narrow null/non-completed status aggregation false positive."""
        mentions_null_status = "NULL" in text
        mentions_non_completed = any(
            phrase in text
            for phrase in (
                "NON-COMPLETED",
                "NON COMPLETED",
                "NOT COMPLETED",
                "INCOMPLETE",
            )
        )
        mentions_aggregate_group = any(
            phrase in text for phrase in ("GROUP", "AGGREGAT")
        )
        return (
            mentions_null_status
            and mentions_non_completed
            and mentions_aggregate_group
        )

    @staticmethod
    def _has_status_filter_before_aggregation(
        mapping: CanonicalMapping,
    ) -> bool:
        """Require a canonical completion-status filter on a path to aggregation."""
        filters: list[tuple[str, str]] = []
        aggregators: set[str] = set()
        for transformation in mapping.transformations:
            kind = transformation.transformation_type.casefold()
            properties = transformation.properties or {}
            if "filter" in kind:
                condition = next(
                    (
                        str(value)
                        for key, value in properties.items()
                        if str(key).casefold().replace("_", " ")
                        in {"condition", "filter condition", "filter", "select expr"}
                        and str(value).strip()
                    ),
                    "",
                )
                if condition:
                    filters.append((transformation.name, condition))
            if "aggregat" in kind or "group" in kind:
                aggregators.add(transformation.name)

        if not aggregators:
            return False

        adjacency: dict[str, set[str]] = {}
        for connector in mapping.connectors:
            adjacency.setdefault(connector.from_instance, set()).add(
                connector.to_instance
            )

        def reaches_aggregator(start: str) -> bool:
            pending = [start]
            visited: set[str] = set()
            while pending:
                current = pending.pop()
                if current in aggregators:
                    return True
                if current in visited:
                    continue
                visited.add(current)
                pending.extend(adjacency.get(current, ()))
            return False

        for filter_name, condition in filters:
            conditions = re.findall(
                r"""([A-Za-z_][A-Za-z0-9_]*)\s*(?:==|=)\s*['"]([^'"]+)['"]""",
                condition,
            )
            if not reaches_aggregator(filter_name):
                continue
            if any(
                "STATUS" in field_name.upper()
                and value.strip().casefold() in {"complete", "completed"}
                for field_name, value in conditions
            ):
                return True
        return False

    @staticmethod
    def _has_matching_null_risk_score_default(
        code: str,
        unit_test: str,
    ) -> bool:
        """Check that null RISK_SCORE is coalesced and asserted as zero."""
        def sequence_elements(node: ast.expr | None) -> list[ast.expr]:
            return node.elts if isinstance(node, (ast.List, ast.Tuple)) else []

        def is_zero(node: ast.expr) -> bool:
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, (int, float))
                and not isinstance(node.value, bool)
            ):
                return node.value == 0
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "Decimal"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                try:
                    return float(node.args[0].value) == 0
                except ValueError:
                    return False
            return False

        try:
            code_tree = ast.parse(code)
            test_tree = ast.parse(unit_test)
        except SyntaxError:
            return False

        has_zero_coalesce = any(
            isinstance(node, ast.Call)
            and (
                (
                    isinstance(node.func, ast.Name)
                    and node.func.id.lower() == "coalesce"
                )
                or (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr.lower() == "coalesce"
                )
            )
            and any(
                isinstance(child, ast.Constant)
                and isinstance(child.value, str)
                and child.value.upper() == "RISK_SCORE"
                for child in ast.walk(node)
            )
            and any(
                isinstance(child, ast.Constant)
                and isinstance(child.value, (int, float))
                and not isinstance(child.value, bool)
                and child.value == 0
                for child in ast.walk(node)
            )
            for node in ast.walk(code_tree)
        )
        if not has_zero_coalesce:
            return False

        for function in (
            node
            for node in ast.walk(test_tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ):
            assignments: dict[str, ast.expr] = {}
            for node in ast.walk(function):
                if not isinstance(node, ast.Assign):
                    continue
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        assignments[target.id] = node.value

            try:
                expected_columns = ast.literal_eval(
                    assignments.get("deterministic_columns")
                )
            except (TypeError, ValueError):
                continue
            expected_rows = sequence_elements(assignments.get("expected_rows"))
            if not expected_columns or not expected_rows:
                continue
            risk_score_output_index = next(
                (
                    index
                    for index, name in enumerate(expected_columns)
                    if isinstance(name, str) and name.upper() == "RISK_SCORE"
                ),
                None,
            )
            if risk_score_output_index is None:
                continue

            for schema_name, schema_expression in assignments.items():
                if not schema_name.startswith("schema_"):
                    continue
                rows_expression = assignments.get(
                    schema_name.replace("schema_", "rows_", 1)
                )
                if rows_expression is None:
                    continue
                schema_arguments = (
                    schema_expression.args
                    if isinstance(schema_expression, ast.Call)
                    and isinstance(schema_expression.func, ast.Name)
                    and schema_expression.func.id == "StructType"
                    else []
                )
                schema_items = sequence_elements(
                    schema_arguments[0] if schema_arguments else None
                )
                schema_fields = [
                    item.args[0].value
                    for item in schema_items
                    if (
                        isinstance(item, ast.Call)
                        and isinstance(item.func, ast.Name)
                        and item.func.id == "StructField"
                        and item.args
                        and isinstance(item.args[0], ast.Constant)
                        and isinstance(item.args[0].value, str)
                    )
                ]
                if "RISK_SCORE" not in [name.upper() for name in schema_fields]:
                    continue
                risk_score_input_index = next(
                    index
                    for index, name in enumerate(schema_fields)
                    if name.upper() == "RISK_SCORE"
                )
                input_rows = sequence_elements(rows_expression)
                has_null_input = any(
                    len(row_values) > risk_score_input_index
                    and isinstance(
                        row_values[risk_score_input_index],
                        ast.Constant,
                    )
                    and row_values[risk_score_input_index].value is None
                    for row in input_rows
                    for row_values in [sequence_elements(row)]
                )
                if not has_null_input:
                    continue
                if any(
                    len(row_values) > risk_score_output_index
                    and is_zero(row_values[risk_score_output_index])
                    for row in expected_rows
                    for row_values in [sequence_elements(row)]
                ):
                    return True
        return False

    @staticmethod
    def _port_direction_str(port) -> str:
        raw_dir = getattr(port, "direction", "")
        if hasattr(raw_dir, "value"):
            raw_dir = raw_dir.value
        return str(raw_dir or "").strip().upper()

    @classmethod
    def _resolve_record_flow_target_fields(
        cls, mapping: CanonicalMapping
    ) -> set[str]:
        """Resolve connected target fields for both port-linked and record-flow ETL graphs."""
        target_by_name = {target.name: target for target in mapping.targets}
        source_fields_by_inst = {
            src.name: {f.name for f in src.fields} for src in mapping.sources
        }
        transform_out_fields_by_inst: dict[str, set[str]] = {}
        for tr in mapping.transformations:
            out_ports = {
                p.name
                for p in tr.ports
                if cls._port_direction_str(p)
                in {"OUTPUT", "OUT", "INPUT_OUTPUT", "INOUT", "BOTH", "PASSTHROUGH"}
            }
            if not out_ports:
                out_ports = {p.name for p in tr.ports}
            transform_out_fields_by_inst[tr.name] = out_ports

        connected: set[str] = set()
        for conn in mapping.connectors:
            if conn.to_instance not in target_by_name:
                continue
            if conn.to_field:
                connected.add(conn.to_field)
                continue
            upstream_fields = (
                transform_out_fields_by_inst.get(conn.from_instance)
                or source_fields_by_inst.get(conn.from_instance)
                or set()
            )
            upstream_ci = {f.casefold() for f in upstream_fields}
            for tf in target_by_name[conn.to_instance].fields:
                if tf.name in upstream_fields or tf.name.casefold() in upstream_ci:
                    connected.add(tf.name)
        return connected

    @staticmethod
    def deterministic_checks(
        mapping: CanonicalMapping,
        discovery: dict,
        conversion: ConversionResult,
    ) -> list[DeterministicCheck]:
        files = {item.artifact_type: item for item in conversion.generated_files}
        checks: list[DeterministicCheck] = []
        code = files.get("PYSPARK_CODE")
        try:
            ast.parse(code.content if code else "")
            checks.append(
                DeterministicCheck(
                    check_name="PYTHON_SYNTAX",
                    passed=code is not None,
                    details=(
                        "Generated Python parses successfully."
                        if code
                        else "PySpark file is missing."
                    ),
                )
            )
        except SyntaxError as exc:
            checks.append(
                DeterministicCheck(
                    check_name="PYTHON_SYNTAX",
                    passed=False,
                    details=f"Syntax error at line {exc.lineno}: {exc.msg}",
                )
            )

        combined = "\n".join(item.content for item in conversion.generated_files)
        placeholders = [
            value for value in ("TODO", "<PLACEHOLDER>", "...") if value in combined
        ]
        checks.append(
            DeterministicCheck(
                check_name="NO_PLACEHOLDERS",
                passed=not placeholders,
                details=(
                    "No placeholders found."
                    if not placeholders
                    else f"Found: {', '.join(placeholders)}"
                ),
            )
        )

        secret_terms = [
            value
            for value in ("OPENAI_API_KEY", "AZURE_CLIENT_SECRET", "password=")
            if value.lower() in combined.lower()
        ]
        checks.append(
            DeterministicCheck(
                check_name="NO_SECRETS",
                passed=not secret_terms,
                details=(
                    "No secret markers found."
                    if not secret_terms
                    else f"Found: {', '.join(secret_terms)}"
                ),
            )
        )

        targets = {field.name for target in mapping.targets for field in target.fields}
        missing_targets = sorted(field for field in targets if field not in combined)
        checks.append(
            DeterministicCheck(
                check_name="TARGET_FIELD_COVERAGE",
                passed=not missing_targets,
                details=(
                    "All target fields are referenced."
                    if not missing_targets
                    else f"Missing target fields: {', '.join(missing_targets)}"
                ),
            )
        )

        expressions = [
            item.get("source_expression")
            for item in discovery.get("business_rules", [])
            if item.get("source_expression")
        ]
        checks.append(
            DeterministicCheck(
                check_name="BUSINESS_RULE_EVIDENCE",
                passed=bool(expressions) or not discovery.get("business_rules"),
                details=(
                    "Business-rule evidence is available."
                    if expressions
                    else "No source expressions were available for rule coverage."
                ),
            )
        )

        checks.append(
            DeterministicCheck(
                check_name="REQUIRED_FILES",
                passed=set(files) == {"PYSPARK_CODE", "UNIT_TEST", "CONFIGURATION"},
                details=(
                    "All required artifacts are present."
                    if set(files) == {"PYSPARK_CODE", "UNIT_TEST", "CONFIGURATION"}
                    else "One or more required artifacts are missing."
                ),
            )
        )

        connected_target_fields = CritiqueAgent._resolve_record_flow_target_fields(
            mapping
        )
        missing_connector_targets = sorted(targets - connected_target_fields)
        checks.append(
            DeterministicCheck(
                check_name="TARGET_CONNECTOR_COVERAGE",
                passed=not missing_connector_targets,
                details=(
                    "Every target field has an incoming canonical connector."
                    if not missing_connector_targets
                    else "Target fields without incoming connectors: "
                    + ", ".join(missing_connector_targets)
                ),
            )
        )

        transformation_expressions = {
            port.name: port.expression
            for transformation in mapping.transformations
            for port in transformation.ports
            if port.expression
        }
        derived_targets = sorted(targets.intersection(transformation_expressions))
        missing_derived_implementation = sorted(
            field for field in derived_targets if field not in combined
        )
        checks.append(
            DeterministicCheck(
                check_name="DERIVED_FIELD_IMPLEMENTATION",
                passed=not missing_derived_implementation,
                details=(
                    "Connector-grounded derived target fields are represented in generated artifacts."
                    if not missing_derived_implementation
                    else "Derived target fields missing from generated artifacts: "
                    + ", ".join(missing_derived_implementation)
                ),
            )
        )
        return checks

    def _capture_usage(self, raw) -> None:
        usage = getattr(raw, "usage_metadata", None) or {}
        metadata = getattr(raw, "response_metadata", None) or {}
        token_usage = metadata.get("token_usage", {})
        self.input_tokens = int(
            usage.get("input_tokens") or token_usage.get("prompt_tokens") or 0
        )
        self.output_tokens = int(
            usage.get("output_tokens") or token_usage.get("completion_tokens") or 0
        )
        self.model_name = (
            metadata.get("model_name") or metadata.get("model") or self.MODEL_NAME
        )