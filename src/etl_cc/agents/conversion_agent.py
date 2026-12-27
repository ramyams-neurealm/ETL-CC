"""GPT-4o conversion agent for ETL-to-Databricks PySpark migration."""

import ast
import json
import re
from functools import lru_cache
from typing import Any, Literal

import tiktoken
from pydantic import BaseModel, Field

from etl_cc.agents.rag_retrieval_agent import RAGRetrievalResult
from etl_cc.agents.unit_test_renderer import UnitTestRenderer
from etl_cc.agents.unit_test_specification import (
    UnitTestSpecification,
    UnitTestSpecificationValidator,
)
from etl_cc.config import settings
from etl_cc.harness.context_builder import ContextBuilder, ContextSection
from etl_cc.harness.tokens import token_encoder
from etl_cc.key_vault_service import DynamicChatOpenAI
from etl_cc.logging_config import (
    configure_logging,
    metric,
    stage_completed,
    stage_started,
)
from etl_cc.models import CanonicalMapping
from etl_cc.logquill import LogQuill
from etl_cc.logging_config import configure_logging, metric, stage_completed, stage_started


class GeneratedFile(BaseModel):
    """One generated conversion artifact."""

    artifact_type: Literal["PYSPARK_CODE", "UNIT_TEST", "CONFIGURATION"]
    file_name: str
    content: str
    media_type: str


class ConversionResult(BaseModel):
    """Structured output returned by the Conversion Agent."""

    mapping_name: str
    target_platform: Literal["DATABRICKS"]
    target_framework: Literal["PYSPARK"]
    generated_files: list[GeneratedFile]
    assumptions: list[str] = Field(default_factory=list)
    manual_actions: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)
    baseline_prompt_tokens: int = Field(default=0, ge=0)
    actual_prompt_tokens: int = Field(default=0, ge=0)
    retrieved_context_tokens: int = Field(default=0, ge=0)


class ConversionOutputValidationError(RuntimeError):
    """Raised when generated artifacts violate the conversion contract."""


class ConversionInputValidationError(ValueError):
    """Raised when canonical source evidence is insufficient for conversion."""


logger = configure_logging("CONVERSION_AGENT")


class ConversionAgent:
    """Generate validation-friendly Databricks PySpark artifacts."""

    AGENT_NAME = "CONVERSION_AGENT"
    AGENT_VERSION = "3.6.0"
    STAGE_NAME = "CODE_CONVERSION"
    MODEL_NAME = "gpt-4o"
    PROMPT_NAME = "ETL_TO_DATABRICKS_PYSPARK"
    PROMPT_VERSION = "3.6.0"
    max_retrieval_context_tokens = 8000

    REQUIRED_ARTIFACT_TYPES = {
        "PYSPARK_CODE",
        "UNIT_TEST",
        "CONFIGURATION",
    }

    UNIT_TEST_SEMANTICS_GUIDANCE = """For AGGREGATE/GROUP BY operations, Spark retains rows with null grouping keys as a null-key group unless canonical upstream evidence explicitly filters them out. SUM ignores null measure values within a group; it does not remove the group. A group whose measure values are all null produces a null SUM. Unit-test expected rows must follow these semantics and the complete canonical operation sequence. Mark a row absent only when grounded filter, route, join, or other canonical behavior excludes it; null or boundary input alone is not grounds for exclusion."""
    UNIT_TEST_DECIMAL_GUIDANCE = """CRITICAL: Every expected value representing a DecimalType field (e.g. ORDER_AMOUNT, GROSS_MARGIN, UNIT_PRICE, DISCOUNT_PCT, UNIT_COST, customer_id, signup_year) MUST use a string-initialized decimal.Decimal object (like Decimal('50.00') or Decimal('101')). NEVER use raw float literals (like 50.0 or 12.5) or integer literals (like 50) for decimal fields. Expected data tuples must explicitly be constructed as Decimal('value') to avoid float comparison precision errors."""

    FORBIDDEN_PYSPARK_PATTERNS = {
        "SparkSession.builder": "Generated mapping creates a SparkSession.",
        "spark.stop(": "Generated mapping stops a SparkSession.",
        "spark.read": "Generated mapping performs source I/O.",
        ".write.": "Generated mapping performs target I/O.",
        ".writestream": "Generated mapping performs streaming output.",
        "jdbc:": "Generated mapping contains a JDBC URL.",
        "dbtable": "Generated mapping contains a physical database table option.",
        "password=": "Generated mapping contains a password option.",
        '"password"': "Generated mapping contains a password field.",
        "'password'": "Generated mapping contains a password field.",
        "<host>": "Generated mapping contains a host placeholder.",
        "<port>": "Generated mapping contains a port placeholder.",
        "<service>": "Generated mapping contains a service placeholder.",
        "<username>": "Generated mapping contains a username placeholder.",
        "<password>": "Generated mapping contains a password placeholder.",
        "/path/to/": "Generated mapping contains a path placeholder.",
    }

    FORBIDDEN_CONFIGURATION_KEYS = {
        "password",
        "passwd",
        "pwd",
        "username",
        "user",
        "access_token",
        "token",
        "secret",
        "client_secret",
        "api_key",
        "host",
        "hostname",
        "port",
        "service",
        "url",
        "jdbc_url",
    }

    def __init__(self, source_vendor: str = "INFORMATICA") -> None:
        self.source_vendor = source_vendor
        self.model_name = self.MODEL_NAME
        self.prompt_name = (
            self.PROMPT_NAME
            if source_vendor.upper().startswith("INFORMATICA")
            else f"{source_vendor.upper()}_TO_DATABRICKS_PYSPARK"
        )
        self.prompt_version = self.PROMPT_VERSION
        self.input_tokens = 0
        self.output_tokens = 0
        # Manifest of the last prompt built by run(); stored on the audit row.
        self.context_manifest: dict[str, Any] = {}

    def _build_evidence(
        self,
        evidence_without_rag: dict[str, Any],
        compact_rag: dict[str, Any],
        feedback: list[dict[str, Any]],
        history: list[dict[str, Any]] | None,
        system_prompt: str,
    ) -> dict[str, Any]:
        """Assemble prompt evidence under the harness token budget.

        Under budget the payload is identical to the pre-harness evidence
        (same keys and values); ``prior_attempt_history`` is added only when
        episodic memory supplied some.
        """
        sections = [
            ContextSection(
                "requirements", evidence_without_rag["requirements"],
                priority=0, required=True,
            ),
            ContextSection(
                "canonical_mapping", evidence_without_rag["canonical_mapping"],
                priority=0, required=True,
            ),
            ContextSection(
                "critique_feedback", list(feedback),
                priority=10, trim="keep_tail",
                max_tokens=int(settings.harness_feedback_max_tokens),
            ),
            ContextSection("discovery", evidence_without_rag["discovery"], priority=20),
            ContextSection("lineage", evidence_without_rag["lineage"], priority=30),
            ContextSection(
                "dependencies", evidence_without_rag["dependencies"], priority=40
            ),
            ContextSection("approved_knowledge", compact_rag, priority=60),
        ]
        if history:
            sections.append(
                ContextSection(
                    "prior_attempt_history", list(history),
                    priority=50, trim="keep_head",
                    max_tokens=int(settings.harness_history_max_tokens),
                )
            )
        built = ContextBuilder(
            int(settings.harness_context_budget_tokens),
            fixed_prompt_text=system_prompt,
        ).build(sections)
        self.context_manifest = built.manifest
        return built.payload

    @staticmethod
    def _token_encoder() -> tiktoken.Encoding:
        """Return the tokenizer shared with the harness context builder."""
        return token_encoder()

    @classmethod
    def _token_count(cls, text: str) -> int:
        """Count prompt text with the GPT-4o tokenizer."""
        return len(cls._token_encoder().encode(text))

    @classmethod
    def _prompt_token_counts(
        cls,
        system_prompt: str,
        human_prompt_without_rag: str,
        human_prompt_with_rag: str,
    ) -> tuple[int, int]:
        """Count baseline and RAG-augmented chat prompts with message overhead."""
        message_overhead = 6
        baseline_tokens = (
            cls._token_count(system_prompt)
            + cls._token_count(human_prompt_without_rag)
            + message_overhead
        )
        actual_tokens = (
            cls._token_count(system_prompt)
            + cls._token_count(human_prompt_with_rag)
            + message_overhead
        )
        return baseline_tokens, actual_tokens

    @staticmethod
    def _bounded_text(value: Any, limit: int = 240) -> str:
        """Normalize and bound untrusted knowledge text for prompt summaries."""
        text = " ".join(str(value or "").split())
        return text[:limit]

    @classmethod
    def _knowledge_summary(cls, item: dict[str, Any]) -> dict[str, Any]:
        """Extract only mapping, rule, transformation, and code summaries."""
        metadata = item.get("metadata_payload")
        metadata = metadata if isinstance(metadata, dict) else {}
        document = metadata.get("embedding_document")
        if not isinstance(document, dict):
            try:
                parsed = json.loads(str(item.get("content") or ""))
            except (TypeError, ValueError):
                parsed = {}
            document = parsed if isinstance(parsed, dict) else {}

        transformations = document.get("transformations")
        transformation_types = (
            document.get("transformation_types")
            or metadata.get("transformation_types")
            or []
        )
        if not transformation_types and isinstance(transformations, list):
            transformation_types = [
                transform.get("transformation_type")
                for transform in transformations
                if isinstance(transform, dict)
                and transform.get("transformation_type")
            ]

        business_rules = document.get("business_rule_summaries")
        if not isinstance(business_rules, list):
            business_rules = document.get("business_rules") or []
        rule_summaries = []
        for rule in business_rules:
            if isinstance(rule, dict):
                text = rule.get("description") or rule.get("rule_type")
            else:
                text = rule
            if text:
                rule_summaries.append(cls._bounded_text(text, 180))

        code_summary = document.get("generated_code_summary")
        if not code_summary:
            generated_code = document.get("generated_code")
            if generated_code:
                code = str(generated_code)
                functions = re.findall(
                    r"^\s*(?:async\s+)?def\s+([A-Za-z_]\w*)",
                    code,
                    re.MULTILINE,
                )
                classes = re.findall(
                    r"^\s*class\s+([A-Za-z_]\w*)",
                    code,
                    re.MULTILINE,
                )
                code_summary = (
                    f"{len(code.splitlines())} lines; "
                    f"functions={functions[:8]}; classes={classes[:8]}"
                )

        return {
            "source_platform": cls._bounded_text(
                document.get("source_platform")
                or metadata.get("source_platform")
                or metadata.get("source_vendor"),
                80,
            ),
            "target_platform": cls._bounded_text(
                document.get("target_platform")
                or metadata.get("target_platform")
                or metadata.get("target_framework"),
                80,
            ),
            "mapping_summary": {
                "mapping_name": cls._bounded_text(
                    document.get("mapping_name") or item.get("title"),
                    120,
                ),
                "complexity": cls._bounded_text(
                    document.get("complexity") or metadata.get("complexity"),
                    40,
                ),
            },
            "transformation_types": [
                cls._bounded_text(value, 80)
                for value in transformation_types[:20]
                if value
            ],
            "transformation_count": int(
                document.get("transformation_count")
                or metadata.get("transformation_count")
                or len(transformations or [])
            ),
            "business_rule_summaries": rule_summaries[:20],
            "confidence_score": document.get("confidence_score"),
            "generated_code_summary": cls._bounded_text(code_summary, 400),
        }

    @classmethod
    def _retrieved_content_tokens(cls, items: list[dict[str, Any]]) -> int:
        """Count injected content strings, excluding JSON and metadata overhead."""
        content_values: list[str] = []

        def collect_strings(value: Any) -> None:
            if isinstance(value, str) and value:
                content_values.append(value)
            elif isinstance(value, list):
                for entry in value:
                    collect_strings(entry)
            elif isinstance(value, dict):
                for entry in value.values():
                    collect_strings(entry)

        for item in items:
            collect_strings(item.get("title"))
            collect_strings(item.get("summary"))
        if not content_values:
            return 0
        return cls._token_count(" ".join(content_values))

    def _compact_rag_for_prompt(
        self,
        rag: RAGRetrievalResult,
    ) -> tuple[dict[str, Any], int, dict[str, int]]:
        """Replace full retrieved documents with summaries under the hard token cap."""
        rag_payload = rag.model_dump(mode="json")
        items = rag_payload.get("retrieved_items") or []
        compact_items = []
        excluded_counts = {
            "retrieved_generated_code_tokens_excluded": 0,
            "retrieved_validation_artifact_tokens_excluded": 0,
            "retrieved_lineage_tokens_excluded": 0,
        }
        for item in items:
            if not isinstance(item, dict):
                continue
            try:
                full_document = json.loads(str(item.get("content") or ""))
            except (TypeError, ValueError):
                full_document = {}
            if not isinstance(full_document, dict):
                full_document = {}
            for key, counter_key in (
                ("generated_code", "retrieved_generated_code_tokens_excluded"),
                ("validation_results", "retrieved_validation_artifact_tokens_excluded"),
                ("lineage", "retrieved_lineage_tokens_excluded"),
            ):
                if key in full_document:
                    excluded_counts[counter_key] += self._token_count(
                        json.dumps(
                            full_document[key],
                            sort_keys=True,
                            default=str,
                        )
                    )

            compact_items.append(
                {
                    "knowledge_id": item.get("knowledge_id"),
                    "knowledge_type": item.get("knowledge_type"),
                    "title": self._bounded_text(item.get("title"), 160),
                    "relevance_score": item.get("relevance_score"),
                    "summary": self._knowledge_summary(item),
                }
            )

        rag_payload["retrieved_items"] = compact_items
        rag_payload["candidate_scores"] = []

        def compact_context_tokens() -> int:
            return self._token_count(
                json.dumps(
                    rag_payload["retrieved_items"],
                    sort_keys=True,
                    separators=(",", ":"),
                    default=str,
                )
            )

        def retrieved_content_tokens() -> int:
            return self._retrieved_content_tokens(
                rag_payload["retrieved_items"]
            )

        while (
            rag_payload["retrieved_items"]
            and compact_context_tokens() > self.max_retrieval_context_tokens
        ):
            rag_payload["retrieved_items"].pop()
        return rag_payload, retrieved_content_tokens(), excluded_counts

    async def run(
        self,
        *,
        mapping: CanonicalMapping,
        discovery: dict[str, Any],
        lineage: dict[str, Any],
        dependencies: dict[str, Any],
        rag: RAGRetrievalResult,
        critique_feedback: list[dict[str, Any]] | None = None,
        prior_attempt_history: list[dict[str, Any]] | None = None,
    ) -> ConversionResult:
        """Generate and validate one conversion result.

        ``prior_attempt_history`` is episodic memory: summarised failures from
        earlier workflows for this mapping (see etl_cc.harness.memory).
        """
        stage_started(logger, "CONVERSION_AGENT", mapping=mapping.mapping_name)
        self._validate_mapping_readiness(mapping)

        target_schema_contracts = {
            target.name: [
                {
                    "name": field.name,
                    "data_type": field.data_type,
                    "precision": field.precision,
                    "scale": field.scale,
                }
                for field in target.fields
            ]
            for target in mapping.targets
        }

        evidence_without_rag = {
            "canonical_mapping": mapping.model_dump(mode="json"),
            "discovery": discovery,
            "lineage": lineage,
            "dependencies": dependencies,
            "critique_feedback": list(critique_feedback or []),
            "requirements": {
                "target_platform": "DATABRICKS",
                "target_framework": "PYSPARK",
                "required_files": [
                    "PYSPARK_CODE",
                    "UNIT_TEST",
                    "CONFIGURATION",
                ],
                "required_transform_function": "transform",
                "generated_code_contract": {
                    "input": "A dict[str, pyspark.sql.DataFrame] keyed by canonical source dataset name",
                    "output": "A dict[str, pyspark.sql.DataFrame] keyed by each exact canonical target dataset name",
                    "signature": (
                        "def transform(inputs: dict[str, DataFrame], *, "
                        "parameters: dict[str, Any] | None = None) "
                        "-> dict[str, DataFrame]"
                    ),
                    "target_names": [item.name for item in mapping.targets],
                    "target_schemas_in_exact_order": target_schema_contracts,
                    "parameters": [
                        item.model_dump(mode="json")
                        for item in mapping.parameters
                    ],
                },
            },
        }
        compact_rag, retrieved_context_tokens, excluded_token_counts = (
            self._compact_rag_for_prompt(rag)
        )
        feedback_items: list[dict[str, Any]] = list(critique_feedback or [])

        vendor_upper = self.source_vendor.upper()
        vendor_guidance = ""
        if vendor_upper.startswith("DATASTAGE"):
            vendor_guidance = """
DATASTAGE DSX RULES:
- Use canonical sources, targets, connectors, transformations, and ports as the only executable mapping evidence.
- Treat source_metadata.stage_inventory as component inventory only. It does not define a dataset schema or prove connector direction.
- Never infer source or target roles from component names such as SRC_* or TGT_* or from an OLEType such as OracleConnector.
- Convert only expressions present in canonical transformation ports. Stage names and OLEType values alone do not define business logic.
- Surface unsupported or ambiguous DataStage properties as manual_actions; do not invent connector behavior, schemas, or field mappings.
""".strip()
        elif vendor_upper.startswith("AB_INITIO") or vendor_upper.startswith("ABINITIO"):
            vendor_guidance = """
AB INITIO GRAPH (.MP / DML / XFR) RULES:
- Translate Ab Initio Filter_by_Expression `select_expr` predicates into PySpark `.filter(...)`:
  - `!is_null(x)` -> `F.col("x").isNotNull()`, `is_null(x)` -> `F.col("x").isNull()`
  - `&&` -> `&`, `||` -> `|`, `==` -> `==`, `!=` -> `!=`
  - Parameter tokens like `"${PARAM}"` or `$PARAM` -> `F.lit(parameters.get("PARAM", "<default_value>"))` after normalizing `parameters = parameters or {}`.
- Translate Ab Initio Reformat XFR `out.<target_col> :: <expr>` assignments from OUTPUT transformation ports and `properties.transform`:
  - Strip `in.` / `out.` record prefixes (e.g. `in.customer_id` -> `F.col("customer_id")`).
  - `string_lrtrim(x)` -> `F.trim(x)`, `string_ltrim(x)` -> `F.ltrim(x)`, `string_rtrim(x)` -> `F.rtrim(x)`.
  - `string_upcase(x)` -> `F.upper(x)`, `string_downcase(x)` -> `F.lower(x)`.
  - `date_year(x)` -> `F.year(x)`, `date_month(x)` -> `F.month(x)`, `date_day(x)` -> `F.dayofmonth(x)`.
  - If a target field's canonical `data_type` is `DECIMAL` (with `precision`/`scale` or default `DecimalType(38, 0)` when unspecified), explicitly cast integer/numeric derivations like `F.year(...)` to `DecimalType` and alias to the exact canonical target field name!
- CRITICAL FINAL PROJECTION RULE: Always end each target DataFrame pipeline with an explicit `.select(...)` listing every canonical target column in exact target-schema order, placing `.alias("<exact_target_field_name>")` as the OUTERMOST call on every derived or cast column expression (for example: `F.upper(F.trim(F.col("customer_name"))).alias("customer_name_upper")`, `F.year(F.col("signup_date")).cast(DecimalType(38, 0)).alias("signup_year")`).
- Environment/path parameters like `AI_DB` or `AI_SERIAL` are infrastructure parameters; do NOT embed physical file paths or `.dbc` paths in PySpark logic.
""".strip()

        system_prompt = f"""
You are the Conversion Agent for an ETL migration system.

{vendor_guidance}

Convert exactly one supplied {self.source_vendor} Canonical Mapping into
validation-friendly Databricks PySpark. Use only supplied evidence. Do not
invent fields, datasets, rules, expressions, parameters, connections, formats,
locations, write modes, merge keys, partition columns, or runtime behavior.

Return exactly three files: one PYSPARK_CODE file, one UNIT_TEST file, and one
CONFIGURATION file.

PYSPARK_CODE requirements:
- Define exactly one public function named transform.
- Use: def transform(inputs: dict[str, DataFrame], *, parameters: dict[str, Any] | None = None) -> dict[str, DataFrame].
- Whenever canonical parameters exist, normalize `parameters = parameters or {{}}` at the very start of `transform` before reading any parameter.
- The dictionary keys must be the exact canonical source dataset names supplied in evidence.
- Resolve each source independently, for example: customers_df = inputs["SRC_CUSTOMERS"].
- Implement joins and lookups between the named DataFrames. Never assume that multiple sources are pre-flattened.
- Alias every join input. When two inputs share a field name, qualify each reference and immediately project the joined DataFrame to unique canonical names with explicit aliases.
- Never carry duplicate unqualified column names beyond a join. Every later filter, expression, aggregation, and final projection must reference an unambiguous column.
- For connector renames or Reformat output columns, project using `.alias("<canonical_target_field>")` as the outermost method on the Column expression.
- For a single-source mapping, still use the same dictionary contract with one entry.
- Return a dictionary containing exactly one entry for every canonical target dataset, keyed by its exact canonical target name. Each value must be that target's DataFrame with its own canonical target fields in target-schema order via an explicit `.select(...)`.
- For a single-target mapping, return a one-entry target dictionary using the same contract.
- Never return only one target DataFrame for a multi-target mapping; do not discard rows routed to another canonical target.
- Contain transformation logic only.
- Preserve filters, expressions, target names, decimal precision, scale, and
  documented null behavior.
- Select target columns explicitly in target-schema order using `df.select(...)` with explicit `.alias("field_name")` or `F.col("field_name")` arguments.
- A nullable field used in a filter follows normal Spark SQL three-valued
  semantics unless supplied evidence defines different null behavior. Do not
  invent an additional null rule merely because the field is nullable.
- Fields used only for FILTER, JOIN, GROUP, SORT, ROUTE, or derivation input
  must not be projected into the final DataFrame unless present in the
  canonical target schema.
- Use pyspark.sql.functions.col for column references.
- Be importable without executing a Spark job.
- Do not create or stop a SparkSession.
- Do not read from or write to JDBC, files, databases, tables, or external
  systems.
- Do not contain credentials, secret fields, connection placeholders, physical
  locations, TODO markers, ellipses, or Markdown fences.

UNIT_TEST requirements:
- Use pytest.
- Import transform from the generated module and call transform(inputs), where inputs is keyed by exact canonical source dataset names. The returned value is a dictionary keyed by exact canonical target dataset name. Each scenario must assert the branch named by its target_name. When the specification provides parameter_values, pass them as transform(inputs, parameters={{...}}).
- Create a local SparkSession only inside a pytest fixture and stop it during
  fixture cleanup.
- Use in-memory DataFrames.
- Cover happy path, applicable null handling, relevant boundary behavior, and
  every grounded business rule.
- {self.UNIT_TEST_SEMANTICS_GUIDANCE}
- {self.UNIT_TEST_DECIMAL_GUIDANCE}
- Use decimal.Decimal values when DecimalType is used.
- Do not connect to databases, use network calls, read or write external files,
  include credentials, or duplicate the transformation logic in the test.

CONFIGURATION requirements:
- Return valid JSON with mapping_name, source, target, runtime, and
  manual_actions.
- Use logical dataset names and non-secret connection references only.
- Do not include username, user, password, token, secret, host, port, service,
  URL, JDBC URL, physical paths, invented formats, or invented write modes.
- If a runtime value is unknown, add a manual action rather than a placeholder.

When critique feedback is supplied, correct every issue without changing valid
mapping behavior.

Derived-field and lineage requirements:
- Implement every canonical transformation expression whose output reaches a target.
- Preserve connector-grounded aggregation, join, lookup/enrichment, filter, and null semantics.
- Informatica TRUNC(<date/time>, 'MM'|'YY'|'DD'|...) returns date/time: use F.date_trunc('month'|'year'|'day', col), which keeps TimestampType. Do not use F.trunc, which returns DateType, unless the target field is a date.
- Each returned target DataFrame must explicitly project that target's canonical fields in target-schema order.
- Do not add logging merely to prove lineage. Lineage is demonstrated by executable column expressions and final projection.

UNIT_TEST data requirements:
- Values supplied to spark.createDataFrame must be native Python values.
- Use datetime.datetime for timestamp fields, datetime.date for date fields, and Decimal from strings for decimal fields.
- Never place pyspark.sql.Column expressions such as F.lit, F.to_timestamp, or F.to_date inside Python row tuples or dictionaries.
- Compute expected rows by applying the complete canonical operation sequence: joins, derivations, filters, routing, aggregation, renames, and final projection.
- Never include an expected output row that fails a canonical FILTER or ROUTE predicate. Assert negative or boundary inputs absent only when canonical behavior explicitly excludes them; do not treat null or boundary inputs as implicitly rejected.
- Prefer assertions keyed by deterministic target fields rather than full-row equality when runtime-generated timestamps are present.
- Every createDataFrame(data, schema) call must use rows whose tuple/list length exactly matches the StructType field count.
- For nondeterministic clock outputs such as SYSDATE, SYSTIMESTAMP, CURRENT_TIMESTAMP, CURRENT_DATE, NOW(), GETDATE(), or LOCALTIMESTAMP, do not add the runtime column to an expected StructType unless every expected row contains a concrete Python datetime value for that field.
- Prefer selecting and comparing only deterministic output columns, then separately assert that each runtime-generated timestamp column exists, has TimestampType, and contains no null values.
- For filtered mappings, include at least one accepted input and one rejected input, then assert the rejected key is absent.
Return only the requested structured output.
""".strip()

        if prior_attempt_history:
            system_prompt += (
                "\n\nprior_attempt_history lists failures from earlier "
                "conversions of this same mapping. Avoid repeating them; it "
                "is advisory and never overrides canonical evidence."
            )

        evidence = self._build_evidence(
            evidence_without_rag,
            compact_rag,
            feedback_items,
            prior_attempt_history,
            system_prompt,
        )

        human_prompt_before_rag = json.dumps(
            evidence_without_rag,
            sort_keys=True,
            default=str,
        )
        human_prompt_initial = json.dumps(evidence, sort_keys=True, default=str)
        prompt_tokens_before_rag, prompt_tokens_after_rag = (
            self._prompt_token_counts(
                system_prompt,
                human_prompt_before_rag,
                human_prompt_initial,
            )
        )
        component_token_counts = {
            "source_mapping_tokens": self._token_count(
                json.dumps(
                    evidence_without_rag["canonical_mapping"],
                    sort_keys=True,
                    default=str,
                )
            ),
            "business_rule_tokens": self._token_count(
                json.dumps(
                    {
                        "mapping_business_rules": getattr(
                            mapping, "business_rules", []
                        ),
                        "discovery_business_rules": discovery.get(
                            "business_rules", []
                        ),
                    },
                    sort_keys=True,
                    default=str,
                )
            ),
            "generated_code_summary_tokens": self._token_count(
                json.dumps(
                    [
                        item["summary"]["generated_code_summary"]
                        for item in compact_rag["retrieved_items"]
                    ],
                    sort_keys=True,
                )
            ),
        }
        metric(
            logger,
            "CONVERSION_PROMPT_SIZE",
            mapping=mapping.mapping_name,
            retrieved_context_tokens=retrieved_context_tokens,
            prompt_tokens_before_rag=prompt_tokens_before_rag,
            prompt_tokens_after_rag=prompt_tokens_after_rag,
            max_retrieval_context_tokens=self.max_retrieval_context_tokens,
            **component_token_counts,
            **excluded_token_counts,
        )

        max_contract_attempts = int(
            getattr(settings, "conversion_contract_max_attempts", 2)
        )
        last_error: Exception | None = None

        for attempt in range(1, max_contract_attempts + 1):
            llm = DynamicChatOpenAI(
                operation_name=(
                    f"conversion:{mapping.source_object_key}:attempt-{attempt}"
                )
            )
            human_prompt = json.dumps(evidence, sort_keys=True, default=str)
            response = await llm.with_structured_output(
                ConversionResult,
                include_raw=True,
            ).ainvoke(
                [
                    ("system", system_prompt),
                    ("human", human_prompt),
                ]
            )

            parsed = (
                response.get("parsed") if isinstance(response, dict) else response
            )
            raw = response.get("raw") if isinstance(response, dict) else None
            self._capture_usage(raw)
            if parsed is None:
                last_error = RuntimeError(
                    "GPT-4o returned no valid structured conversion result."
                )
                feedback_items.append({"contract_error": str(last_error)})
                evidence = self._build_evidence(
                    evidence_without_rag,
                    compact_rag,
                    feedback_items,
                    prior_attempt_history,
                    system_prompt,
                )
                continue

            for generated_file in parsed.generated_files:
                generated_file.content = self._strip_fences(generated_file.content)

            parsed.baseline_prompt_tokens = prompt_tokens_before_rag
            parsed.actual_prompt_tokens = prompt_tokens_after_rag
            parsed.retrieved_context_tokens = (
                retrieved_context_tokens
                if rag.accepted_count > 0 and rag.contributed_to_prompt
                else 0
            )

            try:
                # Validate PySpark contract BEFORE spending tokens rendering unit tests
                pyspark_candidates = [
                    item
                    for item in parsed.generated_files
                    if item.artifact_type == "PYSPARK_CODE"
                ]
                if len(pyspark_candidates) == 1:
                    early_pyspark_errors = self._validate_python_syntax(
                        pyspark_candidates[0]
                    ) + self._validate_pyspark_contract(
                        pyspark_candidates[0].content, mapping
                    )
                    if early_pyspark_errors:
                        raise ConversionOutputValidationError(
                            "Generated Conversion package violated the output contract: "
                            + " ".join(early_pyspark_errors)
                        )

                await self._replace_unit_test_with_rendered_specification(
                    parsed,
                    mapping,
                    evidence,
                )
                self._normalize_configuration(parsed, mapping)
                self._validate_result(parsed, mapping)

                metric(
                    logger,
                    "CONVERSION_AGENT",
                    mapping=mapping.mapping_name,
                    artifacts=len(parsed.generated_files),
                    input_tokens=self.input_tokens,
                    output_tokens=self.output_tokens,
                    confidence=parsed.confidence,
                )
                stage_completed(
                    logger, "CONVERSION_AGENT", mapping=mapping.mapping_name
                )
                return parsed
            except ConversionOutputValidationError as exc:
                last_error = exc
                feedback_items.append(
                    {
                        "attempt": attempt,
                        "contract_validation_error": str(exc),
                        "instruction": (
                            "Fix every contract violation above. Ensure transform() "
                            "explicitly projects all canonical target fields in "
                            "`df.select(...)` using `.alias('<target_field>')` as the "
                            "outermost call on derived expressions."
                        ),
                    }
                )
                evidence = self._build_evidence(
                    evidence_without_rag,
                    compact_rag,
                    feedback_items,
                    prior_attempt_history,
                    system_prompt,
                )

        if last_error is not None:
            raise last_error
        raise ConversionOutputValidationError(
            f"Conversion failed for {mapping.mapping_name}."
        )

    def _validate_mapping_readiness(self, mapping: CanonicalMapping) -> None:
        """Require complete source evidence before converting a DataStage job."""
        if not mapping.source_vendor.upper().startswith("DATASTAGE"):
            return

        missing: list[str] = []
        if not mapping.sources:
            missing.append("source datasets")
        if not mapping.targets:
            missing.append("target datasets")
        if not mapping.connectors:
            missing.append("DSX stage links")
        if any(not dataset.fields for dataset in mapping.sources):
            missing.append("source field schemas")
        if any(not dataset.fields for dataset in mapping.targets):
            missing.append("target field schemas")

        if missing:
            raise ConversionInputValidationError(
                "DataStage mapping is not ready for conversion; missing "
                + ", ".join(missing)
                + ". Re-export or complete the DSX mapping metadata before "
                "requesting conversion."
            )

    async def _replace_unit_test_with_rendered_specification(
        self,
        result: ConversionResult,
        mapping: CanonicalMapping,
        evidence: dict[str, Any],
    ) -> None:
        """Generate test semantics with GPT-4o and render executable Pytest deterministically."""
        pyspark_files = [
            item
            for item in result.generated_files
            if item.artifact_type == "PYSPARK_CODE"
        ]
        unit_test_files = [
            item
            for item in result.generated_files
            if item.artifact_type == "UNIT_TEST"
        ]
        if len(pyspark_files) != 1 or len(unit_test_files) != 1:
            return

        pyspark_file = pyspark_files[0]
        unit_test_file = unit_test_files[0]
        repair_errors: list[str] = []
        previous_specification: dict[str, Any] | None = None
        max_attempts = int(
            getattr(settings, "unit_test_specification_max_attempts", 3)
        )

        system_prompt = """
You generate a structured, mapping-specific unit-test specification for an
ETL-to-PySpark conversion. Do not generate Python or Pytest code.
Generate scenarios and typed JSON-compatible data only.

Rules:
- If previous_validation_errors is non-empty, fix every exact error. Use the
  scenario IDs in those errors to identify and repair the affected scenarios
  in previous_specification; preserve valid unaffected scenarios.
- Do not repeat a prior invalid runtime_columns declaration or omit a required
  fixed parameter value.
- Use exact canonical source dataset and field names.
- Include every canonical source dataset exactly once in every scenario.
- input_datasets is a list. Each item has dataset_name and rows. Each row is a
  closed object containing cells, and each cell has field_name and value.
- expected_rows uses the same cells representation. Do not return arbitrary
  JSON objects keyed directly by field names.
- Use only canonical target fields in expected_rows.
- Set target_name on every scenario to the exact canonical target dataset being checked, and cover every canonical target dataset in at least one scenario.
- Cover grounded happy-path and business-rule behavior. Include null,
  boundary, negative, join, lookup, aggregation, or routing cases only when
  applicable to this mapping.
- When testing ORDER_AMOUNT, GROSS_MARGIN, or other Derived fields, expected
  results must calculate the transformation exactly using standard python
  Decimal math rather than approximation.
- Ensure that boundary scenarios, such as mapping null or missing RISK_SCORE
  inputs, strictly evaluate to the default fallback (`0` via coalesce) instead
  of causing missing row expectations or evaluation mismatches.
- The rendered pytest scaffold must always explicitly import
  `from decimal import Decimal`; use Decimal values for all decimal mock data
  and expected values.
- CRITICAL: Every expected value representing a DecimalType field (e.g.
  ORDER_AMOUNT, GROSS_MARGIN, UNIT_PRICE, DISCOUNT_PCT, UNIT_COST,
  customer_id, signup_year) MUST use a string-initialized decimal.Decimal
  object (like `Decimal('50.00')` or `Decimal('2024')`). NEVER use raw float
  literals (like `50.0` or `12.5`) or integer literals (like `50` or `2024`)
  for decimal fields.
- For mappings with multiple output targets or ROUTER topologies, test every
  canonical target branch.
- comparison_keys must be stable deterministic target fields.
- Treat parameters with clock-expression defaults as deterministic test inputs:
  provide a fixed, valid parameter_values entry in each scenario and assert
  derived target values exactly.
- CRITICAL: Parameters (like $PROC_DATE or TARGET_COUNTRY) are ALWAYS deterministic in tests because you provide fixed `parameter_values`. Any target column derived from or filtered by a parameter MUST go in `deterministic_columns` and MUST have a concrete expected value in `expected_rows`. NEVER place parameter-derived columns in `runtime_columns`.
- Only columns whose transformation expressions themselves directly contain clock
  expressions such as SYSDATE, SYSTIMESTAMP, CURRENT_TIMESTAMP, CURRENT_DATE,
  LOCALTIMESTAMP, NOW(), or GETDATE() are runtime_columns.
- Exclude truly clock-derived outputs from deterministic_columns and expected
  values; declare each in runtime_columns with its type and nullability so the
  rendered test checks its existence, type, and non-null behavior instead.
- expected_rows must contain every deterministic column for every row.
- Apply the complete canonical operation sequence when deriving expected_rows.
- A row with a null input is excluded only when a canonical FILTER, ROUTE, or
  validation predicate explicitly excludes it. Otherwise keep it: null flows
  through derivations and group-by keys (a null date gives a null truncated
  date and its own aggregate group), so expected_rows must contain that row.
- Do not invent datasets, fields, transformations, or business rules.
- Return only the requested structured object.
""".strip()

        for attempt in range(1, max_attempts + 1):
            request_payload = {
                "canonical_mapping": mapping.model_dump(mode="json"),
                "generated_pyspark": {
                    "file_name": pyspark_file.file_name,
                    "content": pyspark_file.content,
                },
                "discovery_and_rag_evidence": evidence,
                "attempt": attempt,
                "previous_validation_errors": repair_errors,
                "previous_specification": previous_specification,
            }
            llm = DynamicChatOpenAI(
                operation_name=(
                    f"unit-test-specification:{mapping.source_object_key}:"
                    f"attempt-{attempt}"
                )
            )
            response = await llm.with_structured_output(
                UnitTestSpecification,
                include_raw=True,
            ).ainvoke(
                [
                    ("system", system_prompt),
                    (
                        "human",
                        json.dumps(
                            request_payload, sort_keys=True, default=str
                        ),
                    ),
                ]
            )
            specification = (
                response.get("parsed")
                if isinstance(response, dict)
                else response
            )
            raw = response.get("raw") if isinstance(response, dict) else None
            self._capture_usage(raw)
            if specification is None:
                repair_errors = [
                    "No valid structured test specification was returned."
                ]
                previous_specification = None
                continue

            UnitTestSpecificationValidator.repair_parameter_derived_runtime_columns(
                specification,
                mapping,
            )

            previous_specification = specification.model_dump(mode="json")
            repair_errors = UnitTestSpecificationValidator.validate(
                specification,
                mapping,
            )
            if repair_errors:
                continue

            try:
                rendered = UnitTestRenderer.render(
                    specification,
                    mapping,
                    pyspark_file.file_name,
                )
            except (TypeError, ValueError, KeyError) as exc:
                repair_errors = [
                    f"Deterministic test rendering failed: {type(exc).__name__}: {exc}"
                ]
                continue
            syntax_errors = self._validate_python_syntax(
                GeneratedFile(
                    artifact_type="UNIT_TEST",
                    file_name=unit_test_file.file_name,
                    content=rendered,
                    media_type="text/x-python",
                )
            )
            contract_errors = self._validate_unit_test_contract(
                rendered,
                pyspark_file.file_name,
            )
            repair_errors = syntax_errors + contract_errors
            if repair_errors:
                continue

            unit_test_file.content = rendered
            unit_test_file.media_type = "text/x-python"
            return

        raise ConversionOutputValidationError(
            "A valid structured unit-test specification could not be generated "
            f"after {max_attempts} attempts: " + " ".join(repair_errors)
        )

    @staticmethod
    def _sanitize_connection_ref(name: str | None) -> str | None:
        """Convert file/dbc paths into safe logical connection identifiers."""
        if not name:
            return None
        cleaned = str(name).strip()
        # Strip file: or jdbc: prefixes and directory paths so _validate_configuration_contract passes
        cleaned = re.sub(r"^[A-Za-z0-9_+.-]+:", "", cleaned)
        if "/" in cleaned or "\\" in cleaned:
            cleaned = re.split(r"[/\\]", cleaned)[-1]
        cleaned = re.sub(r"^\$[A-Za-z_][A-Za-z0-9_]*", "", cleaned).strip("._- ")
        return cleaned or "default_connection"

    def _normalize_configuration(
        self,
        result: ConversionResult,
        mapping: CanonicalMapping,
    ) -> None:
        """Complete safe configuration fields from canonical metadata."""
        files = [
            item
            for item in result.generated_files
            if item.artifact_type == "CONFIGURATION"
        ]
        if len(files) != 1:
            return
        generated_file = files[0]
        try:
            configuration = json.loads(generated_file.content)
        except json.JSONDecodeError:
            configuration = {}
        if not isinstance(configuration, dict):
            configuration = {}

        sources = [
            {
                "name": item.name,
                "dataset_type": item.dataset_type,
                "connection_name": self._sanitize_connection_ref(
                    item.connection_name
                ),
            }
            for item in mapping.sources
        ]
        targets = [
            {
                "name": item.name,
                "dataset_type": item.dataset_type,
                "connection_name": self._sanitize_connection_ref(
                    item.connection_name
                ),
            }
            for item in mapping.targets
        ]

        # Remove any forbidden keys GPT-4o may have placed inside source/target/runtime
        def strip_forbidden_keys(obj: Any) -> Any:
            if isinstance(obj, dict):
                cleaned_dict: dict[str, Any] = {}
                for k, v in obj.items():
                    norm_k = str(k).strip().lower().replace("-", "_").replace(" ", "_")
                    if norm_k in self.FORBIDDEN_CONFIGURATION_KEYS:
                        continue
                    cleaned_dict[k] = strip_forbidden_keys(v)
                return cleaned_dict
            if isinstance(obj, list):
                return [strip_forbidden_keys(entry) for entry in obj]
            return obj

        configuration = strip_forbidden_keys(configuration)

        source = configuration.get("source")
        if not isinstance(source, dict):
            source = {}
        source["name"] = sources[0]["name"] if sources else None
        source["datasets"] = sources
        configuration["source"] = source

        target = configuration.get("target")
        if not isinstance(target, dict):
            target = {}
        target["name"] = targets[0]["name"] if targets else None
        target["datasets"] = targets
        configuration["target"] = target

        configuration["mapping_name"] = mapping.mapping_name
        runtime = configuration.get("runtime")
        if not isinstance(runtime, dict):
            runtime = {}
        runtime["target_platform"] = "DATABRICKS"
        runtime["target_framework"] = "PYSPARK"
        runtime["parameters"] = [
            {
                "name": item.name,
                "data_type": getattr(item, "data_type", None)
                or getattr(item, "parameter_type", "STRING"),
                "default_value": item.default_value,
                "scope": getattr(item, "scope", None),
            }
            for item in mapping.parameters
        ]
        configuration["runtime"] = runtime

        if not isinstance(configuration.get("manual_actions"), list):
            configuration["manual_actions"] = list(result.manual_actions)

        generated_file.content = (
            json.dumps(configuration, indent=2, sort_keys=True) + "\n"
        )

    def _validate_result(
        self,
        result: ConversionResult,
        mapping: CanonicalMapping,
    ) -> None:
        errors: list[str] = []

        if result.mapping_name != mapping.mapping_name:
            errors.append(
                "Generated mapping_name does not match the Canonical Mapping."
            )

        generated_by_type: dict[str, list[GeneratedFile]] = {}
        for generated_file in result.generated_files:
            generated_by_type.setdefault(
                generated_file.artifact_type,
                [],
            ).append(generated_file)

        generated_types = set(generated_by_type)
        missing_types = self.REQUIRED_ARTIFACT_TYPES - generated_types
        unexpected_types = generated_types - self.REQUIRED_ARTIFACT_TYPES

        if missing_types:
            errors.append(
                "Missing generated artifacts: "
                + ", ".join(sorted(missing_types))
            )
        if unexpected_types:
            errors.append(
                "Unexpected generated artifacts: "
                + ", ".join(sorted(unexpected_types))
            )

        for artifact_type in self.REQUIRED_ARTIFACT_TYPES:
            count = len(generated_by_type.get(artifact_type, []))
            if count != 1:
                errors.append(
                    f"Expected exactly one {artifact_type} artifact, received {count}."
                )

        if errors:
            raise ConversionOutputValidationError(" ".join(errors))

        pyspark_file = generated_by_type["PYSPARK_CODE"][0]
        unit_test_file = generated_by_type["UNIT_TEST"][0]
        configuration_file = generated_by_type["CONFIGURATION"][0]

        errors.extend(self._validate_python_syntax(pyspark_file))
        errors.extend(self._validate_python_syntax(unit_test_file))
        errors.extend(
            self._validate_pyspark_contract(pyspark_file.content, mapping)
        )
        errors.extend(
            self._validate_unit_test_contract(
                unit_test_file.content,
                pyspark_file.file_name,
            )
        )
        errors.extend(
            self._validate_configuration_contract(configuration_file.content)
        )

        if errors:
            raise ConversionOutputValidationError(
                "Generated Conversion package violated the output contract: "
                + " ".join(errors)
            )

    @staticmethod
    def _validate_python_syntax(generated_file: GeneratedFile) -> list[str]:
        errors: list[str] = []
        try:
            ast.parse(generated_file.content)
        except SyntaxError as exc:
            errors.append(
                f"{generated_file.artifact_type} contains invalid Python: "
                f"{exc.msg} at line {exc.lineno}."
            )
        return errors

    def _validate_pyspark_contract(
        self,
        content: str,
        mapping: CanonicalMapping | None = None,
    ) -> list[str]:
        errors: list[str] = []
        lowered = content.lower()

        for pattern, description in self.FORBIDDEN_PYSPARK_PATTERNS.items():
            if pattern.lower() in lowered:
                errors.append(description)

        try:
            tree = ast.parse(content)
        except SyntaxError:
            return errors

        functions = [
            node
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ]
        transform_functions = [
            node for node in functions if node.name == "transform"
        ]

        if len(transform_functions) != 1:
            errors.append(
                "PYSPARK_CODE must define exactly one public transform function."
            )
            return errors

        transform_function = transform_functions[0]
        positional_arguments = [
            *transform_function.args.posonlyargs,
            *transform_function.args.args,
        ]
        if len(positional_arguments) != 1:
            errors.append(
                "transform must accept exactly one positional named-input dictionary argument."
            )

        if mapping is not None:
            target_fields = {
                field.name
                for target in mapping.targets
                for field in target.fields
            }
            projected_fields = self._projected_fields(transform_function)
            missing_fields = sorted(target_fields - projected_fields)
            if missing_fields:
                errors.append(
                    "Generated transform does not project canonical target "
                    "field(s): " + ", ".join(missing_fields) + "."
                )

        if mapping and mapping.parameters:
            parameter_arguments = [
                index
                for index, argument in enumerate(
                    transform_function.args.kwonlyargs
                )
                if argument.arg == "parameters"
            ]
            if (
                len(parameter_arguments) != 1
                or not isinstance(
                    transform_function.args.kw_defaults[
                        parameter_arguments[0]
                    ],
                    ast.Constant,
                )
                or transform_function.args.kw_defaults[
                    parameter_arguments[0]
                ].value
                is not None
            ):
                errors.append(
                    "transform must accept declared ETL parameters through an "
                    "optional keyword-only parameters dictionary (e.g. *, parameters: dict[str, Any] | None = None)."
                )
            if not self._normalizes_optional_parameters(transform_function):
                errors.append(
                    "transform must normalize its optional parameters dictionary "
                    "with `parameters = parameters or {}` before using it."
                )

        return errors

    @staticmethod
    def _projected_fields(
        function: ast.FunctionDef | ast.AsyncFunctionDef,
    ) -> set[str]:
        """Return field names emitted by PySpark selects, casts, renames, withColumn, and aggregations."""
        projected: set[str] = set()
        assignments: dict[str, ast.AST] = {}

        for node in ast.walk(function):
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
            ):
                assignments[node.targets[0].id] = node.value
            elif (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.value is not None
            ):
                assignments[node.target.id] = node.value

        def literal_string(node: ast.expr | None) -> str | None:
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                return node.value
            return None

        def clean_col_name(raw: str) -> str:
            cleaned = raw.strip().strip("`")
            if "." in cleaned and " " not in cleaned:
                cleaned = cleaned.rsplit(".", 1)[-1].strip("`")
            return cleaned

        def output_name(node: ast.expr) -> str | None:
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                return clean_col_name(node.value)

            if isinstance(node, ast.Subscript):
                s = literal_string(node.slice)
                if s:
                    return clean_col_name(s)

            if isinstance(node, ast.Call):
                func_name = (
                    node.func.attr
                    if isinstance(node.func, ast.Attribute)
                    else node.func.id
                    if isinstance(node.func, ast.Name)
                    else ""
                )
                # Explicit .alias("col") or .name("col") (positional or keyword)
                if func_name in {"alias", "name"}:
                    if node.args:
                        s = literal_string(node.args[0])
                        if s:
                            return clean_col_name(s)
                    for kw in node.keywords:
                        if kw.arg in {"alias", "name"} or kw.arg is None:
                            s = literal_string(kw.value)
                            if s:
                                return clean_col_name(s)

                # Unwrap column methods that preserve the underlying column/alias name in Spark
                if isinstance(node.func, ast.Attribute) and func_name in {
                    "cast",
                    "astype",
                    "over",
                }:
                    inner = output_name(node.func.value)
                    if inner:
                        return inner

                # F.col("col") / col("col") / column("col")
                if func_name in {"col", "column"} and node.args:
                    s = literal_string(node.args[0])
                    if s:
                        return clean_col_name(s)

            return None

        def expand_projection_args(args: list[ast.expr]) -> list[ast.expr]:
            items: list[ast.expr] = []
            for arg in args:
                target = arg.value if isinstance(arg, ast.Starred) else arg
                if isinstance(target, ast.Name) and target.id in assignments:
                    target = assignments[target.id]
                if isinstance(target, (ast.List, ast.Tuple)):
                    items.extend(target.elts)
                elif (
                    isinstance(target, ast.ListComp)
                    and len(target.generators) == 1
                ):
                    gen = target.generators[0]
                    iter_node = (
                        assignments.get(gen.iter.id, gen.iter)
                        if isinstance(gen.iter, ast.Name)
                        else gen.iter
                    )
                    if isinstance(iter_node, (ast.List, ast.Tuple)):
                        items.extend(iter_node.elts)
                else:
                    items.append(target)
            return items

        for node in ast.walk(function):
            if not isinstance(node, ast.Call) or not isinstance(
                node.func, ast.Attribute
            ):
                continue

            method = node.func.attr

            if method == "select":
                for item in expand_projection_args(node.args):
                    name = output_name(item)
                    if name:
                        projected.add(name)

            elif method == "selectExpr":
                for item in expand_projection_args(node.args):
                    s = literal_string(item)
                    if s:
                        alias_match = re.search(
                            r"\bAS\s+`?([A-Za-z_][A-Za-z0-9_]*)`?\s*$",
                            s,
                            flags=re.IGNORECASE,
                        )
                        if alias_match:
                            projected.add(alias_match.group(1))
                        elif re.match(r"^[A-Za-z_][A-Za-z0-9_.]*$", s.strip()):
                            projected.add(clean_col_name(s))

            elif method == "withColumn" and node.args:
                s = literal_string(node.args[0])
                if s:
                    projected.add(clean_col_name(s))

            elif method == "withColumnRenamed" and len(node.args) >= 2:
                s = literal_string(node.args[1])
                if s:
                    projected.add(clean_col_name(s))

            elif (
                method == "withColumns"
                and node.args
                and isinstance(node.args[0], ast.Dict)
            ):
                for key_node in node.args[0].keys:
                    s = literal_string(key_node)
                    if s:
                        projected.add(clean_col_name(s))

            elif method == "toDF" and node.args:
                for item in expand_projection_args(node.args):
                    s = literal_string(item)
                    if s:
                        projected.add(clean_col_name(s))

            elif method == "agg":
                for item in expand_projection_args(node.args):
                    name = output_name(item)
                    if name:
                        projected.add(name)

                group_by = node.func.value
                if (
                    isinstance(group_by, ast.Call)
                    and isinstance(group_by.func, ast.Attribute)
                    and group_by.func.attr == "groupBy"
                ):
                    for item in expand_projection_args(group_by.args):
                        name = output_name(item)
                        if name:
                            projected.add(name)

        return projected

    @staticmethod
    def _normalizes_optional_parameters(
        function: ast.FunctionDef | ast.AsyncFunctionDef,
    ) -> bool:
        """Require parameters=None to become an empty mapping before use."""
        normalization_line: int | None = None
        for node in ast.walk(function):
            if not isinstance(node, ast.Assign):
                continue
            if not any(
                isinstance(target, ast.Name) and target.id == "parameters"
                for target in node.targets
            ):
                continue
            value = node.value
            if (
                isinstance(value, ast.BoolOp)
                and isinstance(value.op, ast.Or)
                and len(value.values) == 2
                and isinstance(value.values[0], ast.Name)
                and value.values[0].id == "parameters"
                and isinstance(value.values[1], ast.Dict)
                and not value.values[1].keys
            ):
                normalization_line = node.lineno
                break
            if (
                isinstance(value, ast.IfExp)
                and isinstance(value.body, (ast.Dict, ast.Name))
            ):
                normalization_line = node.lineno
                break
        if normalization_line is None:
            return False

        parameter_get_lines = [
            node.lineno
            for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "parameters"
        ]
        return not parameter_get_lines or normalization_line < min(
            parameter_get_lines
        )

    @staticmethod
    def _is_constant_assignment(node: ast.Assign | ast.AnnAssign) -> bool:
        value = node.value
        return isinstance(
            value,
            (
                ast.Constant,
                ast.List,
                ast.Tuple,
                ast.Set,
                ast.Dict,
            ),
        )

    @staticmethod
    def _is_main_guard(node: ast.If) -> bool:
        test = node.test
        return (
            isinstance(test, ast.Compare)
            and isinstance(test.left, ast.Name)
            and test.left.id == "__name__"
            and len(test.ops) == 1
            and isinstance(test.ops[0], ast.Eq)
            and len(test.comparators) == 1
            and isinstance(test.comparators[0], ast.Constant)
            and test.comparators[0].value == "__main__"
        )

    @staticmethod
    def _validate_create_dataframe_shapes(tree: ast.AST) -> list[str]:
        """Detect literal row/schema width mismatches before accepting a test."""
        assignments: dict[str, ast.AST] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                target = node.targets[0]
                if isinstance(target, ast.Name):
                    assignments[target.id] = node.value
            elif isinstance(node, ast.AnnAssign) and isinstance(
                node.target, ast.Name
            ):
                if node.value is not None:
                    assignments[node.target.id] = node.value

        def resolve(node: ast.AST) -> ast.AST:
            if isinstance(node, ast.Name):
                return assignments.get(node.id, node)
            return node

        def schema_width(node: ast.AST) -> int | None:
            node = resolve(node)
            if not isinstance(node, ast.Call):
                return None
            function_name = (
                node.func.id
                if isinstance(node.func, ast.Name)
                else node.func.attr
                if isinstance(node.func, ast.Attribute)
                else ""
            )
            if function_name != "StructType" or not node.args:
                return None
            fields = resolve(node.args[0])
            if isinstance(fields, (ast.List, ast.Tuple)):
                return len(fields.elts)
            return None

        def row_widths(node: ast.AST) -> set[int] | None:
            node = resolve(node)
            if not isinstance(node, (ast.List, ast.Tuple)):
                return None
            widths: set[int] = set()
            for row in node.elts:
                row = resolve(row)
                if not isinstance(row, (ast.List, ast.Tuple)):
                    return None
                widths.add(len(row.elts))
            return widths

        errors: list[str] = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or len(node.args) < 2:
                continue
            function_name = (
                node.func.attr
                if isinstance(node.func, ast.Attribute)
                else node.func.id
                if isinstance(node.func, ast.Name)
                else ""
            )
            if function_name != "createDataFrame":
                continue
            widths = row_widths(node.args[0])
            width = schema_width(node.args[1])
            if widths is None or width is None:
                continue
            invalid = sorted(item for item in widths if item != width)
            if invalid:
                errors.append(
                    "UNIT_TEST createDataFrame row/schema mismatch: "
                    f"StructType has {width} fields but row widths are "
                    f"{sorted(widths)}. Ensure every row matches the schema; "
                    "for runtime-generated timestamps, compare deterministic "
                    "columns separately and assert timestamp type/non-nullness."
                )
        return errors

    @staticmethod
    def _validate_unit_test_contract(
        content: str,
        pyspark_file_name: str,
    ) -> list[str]:
        errors: list[str] = []
        lowered = content.lower()

        forbidden_patterns = {
            "jdbc:": "UNIT_TEST contains a JDBC URL.",
            "password=": "UNIT_TEST contains a password option.",
            '"password"': "UNIT_TEST contains a password field.",
            "<password>": "UNIT_TEST contains a password placeholder.",
            "requests.": "UNIT_TEST contains a network call.",
            "httpx.": "UNIT_TEST contains a network call.",
            "urllib.": "UNIT_TEST contains a network call.",
            "socket.": "UNIT_TEST contains a network call.",
        }
        for pattern, description in forbidden_patterns.items():
            if pattern in lowered:
                errors.append(description)

        if "import pytest" not in lowered:
            errors.append("UNIT_TEST must use pytest.")

        module_name = re.sub(
            r"\.py$",
            "",
            pyspark_file_name,
            flags=re.IGNORECASE,
        ).lower()
        expected_imports = {
            f"from {module_name} import transform",
            f"import {module_name}",
        }
        if not any(item in lowered for item in expected_imports):
            errors.append("UNIT_TEST must import the generated PySpark module.")

        if "transform(" not in lowered:
            errors.append("UNIT_TEST must call transform.")
        if "unittest" in lowered:
            errors.append("UNIT_TEST must use pytest instead of unittest.")

        try:
            tree = ast.parse(content)
        except SyntaxError:
            return errors

        test_functions = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef)
            and node.name.startswith("test_")
        ]
        if not test_functions:
            errors.append(
                "UNIT_TEST must contain at least one pytest test function."
            )

        errors.extend(ConversionAgent._validate_create_dataframe_shapes(tree))
        return errors

    def _validate_configuration_contract(self, content: str) -> list[str]:
        try:
            configuration = json.loads(content)
        except json.JSONDecodeError as exc:
            return [f"CONFIGURATION is not valid JSON: {exc.msg}."]

        if not isinstance(configuration, dict):
            return ["CONFIGURATION must contain a JSON object."]

        errors: list[str] = []
        forbidden_paths: list[str] = []

        def inspect(value: Any, path: str = "$") -> None:
            if isinstance(value, dict):
                for key, child in value.items():
                    normalized_key = (
                        str(key)
                        .strip()
                        .lower()
                        .replace("-", "_")
                        .replace(" ", "_")
                    )
                    child_path = f"{path}.{key}"
                    if normalized_key in self.FORBIDDEN_CONFIGURATION_KEYS:
                        forbidden_paths.append(child_path)
                    inspect(child, child_path)
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    inspect(child, f"{path}[{index}]")
            elif isinstance(value, str):
                lowered = value.lower()
                markers = (
                    "password",
                    "username",
                    "jdbc:",
                    "<host>",
                    "<port>",
                    "<service>",
                    "<username>",
                    "<password>",
                    "/path/to/",
                    "api_key",
                    "access_token",
                    "client_secret",
                )
                if any(marker in lowered for marker in markers):
                    forbidden_paths.append(path)

        inspect(configuration)

        if forbidden_paths:
            errors.append(
                "CONFIGURATION contains forbidden connection or credential "
                "fields at: " + ", ".join(sorted(set(forbidden_paths))) + "."
            )

        if configuration.get("mapping_name") is None:
            errors.append("CONFIGURATION must include mapping_name.")
        if not isinstance(configuration.get("source"), dict):
            errors.append("CONFIGURATION must include a source object.")
        if not isinstance(configuration.get("target"), dict):
            errors.append("CONFIGURATION must include a target object.")

        return errors

    @staticmethod
    def _strip_fences(content: str) -> str:
        value = content.strip()
        value = re.sub(
            r"^```(?:python|json)?\s*",
            "",
            value,
            flags=re.IGNORECASE,
        )
        value = re.sub(r"\s*```$", "", value)
        return value.strip() + "\n"

    def _capture_usage(self, raw: Any) -> None:
        usage = getattr(raw, "usage_metadata", None) or {}
        metadata = getattr(raw, "response_metadata", None) or {}
        token_usage = metadata.get("token_usage", {})
        self.input_tokens += int(
            usage.get("input_tokens")
            or token_usage.get("prompt_tokens")
            or 0
        )
        self.output_tokens += int(
            usage.get("output_tokens")
            or token_usage.get("completion_tokens")
            or 0
        )
        self.model_name = (
            metadata.get("model_name")
            or metadata.get("model")
            or self.MODEL_NAME
        )