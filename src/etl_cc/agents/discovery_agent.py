"""
Discovery Agent for the ETL Migration Command Center.

The agent consumes one canonical ETL mapping after connector discovery. It
uses deterministic rules to derive technical facts, business-rule evidence,
prerequisites, migration risks, unsupported constructs, and a migration
complexity score. The agent does not parse source exports and does not access
repository credentials.
"""

from collections import Counter
import asyncio
import json
from typing import Any, Literal

from pydantic import BaseModel, Field

from etl_cc.complexity import (
    HIGH_RISK_TYPES,
    MEDIUM_RISK_TYPES,
    UNSUPPORTED_TYPES,
    ComplexityAnalyzer,
    ComplexityBreakdown,
    derive_deterministic_risks,
    unsupported_constructs,
)
from etl_cc.key_vault_service import DynamicChatOpenAI
from etl_cc.config import settings
from etl_cc.logquill import LogQuill
from etl_cc.models import CanonicalMapping
from etl_cc.gliner_service import gliner_service

qlog = LogQuill(
    agent_name="DISCOVERY_AGENT",
    stage_name="DISCOVERY_ENRICHMENT",
)


class DiscoveryBusinessRule(BaseModel):
    """Human-readable rule traced to an exact source transformation."""

    rule_type: str
    description: str
    source_object: str
    source_expression: str | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)


class DiscoveryPrerequisite(BaseModel):
    """Dataset, parameter, connection, or runtime dependency."""

    prerequisite_type: str
    name: str
    required: bool = True
    description: str


class DiscoveryRisk(BaseModel):
    """Migration risk supported by mapping metadata."""

    risk_type: str
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    description: str
    source_object: str | None = None
    recommendation: str


class DiscoveryAssumption(BaseModel):
    """Explicit assumption that requires confirmation or human review."""

    description: str
    confidence: float = Field(ge=0.0, le=1.0)


class TransformationSummary(BaseModel):
    """Deterministic technical counts derived from the canonical mapping."""

    source_count: int
    target_count: int
    transformation_count: int
    connector_count: int
    session_count: int
    workflow_count: int
    parameter_count: int
    transformation_types: dict[str, int]


class LLMBusinessRule(BaseModel):
    """GPT-4o interpretation grounded in exact mapping evidence."""
    rule_type: str
    description: str
    source_object: str
    source_expression: str | None = None
    confidence: float = Field(ge=0.0, le=1.0)


class LLMSemanticRisk(BaseModel):
    risk_type: str
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    description: str
    source_object: str | None = None
    recommendation: str


class DiscoverySemanticAnalysis(BaseModel):
    business_purpose: str
    business_rules: list[LLMBusinessRule] = Field(default_factory=list)
    semantic_risks: list[LLMSemanticRisk] = Field(default_factory=list)
    assumptions: list[DiscoveryAssumption] = Field(default_factory=list)
    migration_recommendations: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)
    human_review_required: bool


class DiscoveryAnalysis(BaseModel):
    """Structured Discovery Agent output persisted by the discovery worker."""

    business_purpose: str
    business_rules: list[DiscoveryBusinessRule] = Field(default_factory=list)
    prerequisites: list[DiscoveryPrerequisite] = Field(default_factory=list)
    transformation_summary: TransformationSummary
    complexity: Literal["LOW", "MEDIUM", "HIGH", "VERY_HIGH"]
    complexity_score: int = Field(ge=0, le=100)
    complexity_version: str = "complexity-v1"
    complexity_details: ComplexityBreakdown = Field(default_factory=ComplexityBreakdown)
    complexity_reasons: list[str] = Field(default_factory=list)
    risks: list[DiscoveryRisk] = Field(default_factory=list)
    unsupported_constructs: list[str] = Field(default_factory=list)
    assumptions: list[DiscoveryAssumption] = Field(default_factory=list)
    migration_recommendations: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)
    human_review_required: bool
    human_review_triggers: list[str] = Field(default_factory=list)

    gliner_decision: Literal[
        "AUTO_CONVERT",
        "HUMAN_REVIEW",
        "BLOCK",
        "DISABLED",
    ] = "HUMAN_REVIEW"
    gliner_confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class DiscoveryAgent:
    """Analyze one CanonicalMapping without re-reading source XML."""

    AGENT_NAME = "DISCOVERY_AGENT"
    AGENT_VERSION = "2.0.0"
    STAGE_NAME = "DISCOVERY_ENRICHMENT"
    MODEL_NAME = "gpt-4o"
    PROMPT_NAME = "DISCOVERY_SEMANTIC_ANALYSIS"
    PROMPT_VERSION = "1.0.0"

    def __init__(self) -> None:
        self.model_name = "gpt-4o"
        self.prompt_name = self.PROMPT_NAME
        self.prompt_version = self.PROMPT_VERSION
        self.input_tokens = 0
        self.output_tokens = 0

    _HIGH_RISK_TYPES = HIGH_RISK_TYPES
    _MEDIUM_RISK_TYPES = MEDIUM_RISK_TYPES
    _UNSUPPORTED_TYPES = UNSUPPORTED_TYPES

    async def run(
        self,
        mapping: CanonicalMapping,
        user_input: str | None = None,
    ) -> DiscoveryAnalysis:
        """Combine deterministic facts with mandatory GPT-4o semantic analysis."""
        run_log = qlog.bind(mapping_name=mapping.mapping_name)
        run_log.stage_start()
        types = Counter(
            transformation.transformation_type
            for transformation in mapping.transformations
        )
        summary = TransformationSummary(
            source_count=len(mapping.sources),
            target_count=len(mapping.targets),
            transformation_count=len(mapping.transformations),
            connector_count=len(mapping.connectors),
            session_count=len(mapping.sessions),
            workflow_count=len(mapping.workflows),
            parameter_count=len(mapping.parameters),
            transformation_types=dict(sorted(types.items())),
        )
        deterministic_rules = self._derive_business_rules(mapping)
        prerequisites = self._derive_prerequisites(mapping)
        deterministic_risks = self._derive_risks(mapping)
        unsupported = self._unsupported_constructs(mapping)
        complexity_details = ComplexityAnalyzer().analyze(mapping)
        score = complexity_details.score
        level = complexity_details.level
        reasons = complexity_details.reasons

        semantic = await self._run_llm(
            mapping=mapping,
            summary=summary,
            deterministic_rules=deterministic_rules,
            deterministic_risks=deterministic_risks,
            unsupported=unsupported,
            complexity=level,
            complexity_score=score,
            user_input=user_input,
        )

        semantic_rules = [
            DiscoveryBusinessRule(**item.model_dump())
            for item in semantic.business_rules
        ]
        semantic_risks = [
            DiscoveryRisk(**item.model_dump())
            for item in semantic.semantic_risks
        ]
        rules = semantic_rules or deterministic_rules
        risks = self._merge_risks(deterministic_risks, semantic_risks)
        human_review_triggers: list[str] = []
        if semantic.human_review_required:
            human_review_triggers.append("SEMANTIC_REVIEW_REQUIRED")
        if unsupported:
            human_review_triggers.append("UNSUPPORTED_CONSTRUCTS")
        if any(risk.severity in {"HIGH", "CRITICAL"} for risk in risks):
            human_review_triggers.append("HIGH_OR_CRITICAL_RISK")
        human_review = bool(human_review_triggers)

        high_risks = sum(1 for r in risks if r.severity in {"HIGH", "CRITICAL"})
        gliner_summary = (
            f"Complexity: {level}. "
            f"High risks: {high_risks}. "
            f"Unsupported constructs: {len(unsupported)}."
        )
        if settings.enable_gliner:
            gliner_res = await asyncio.to_thread(
                gliner_service.decide_discovery_routing,
                gliner_summary,
            )
        else:
            gliner_res = {"decision": "DISABLED", "confidence": 0.0}
        if (
            settings.enable_gliner
            and not settings.gliner_shadow_mode
            and gliner_res["decision"] != "AUTO_CONVERT"
        ):
            human_review = True
            human_review_triggers.append("GLINER_REQUIRES_REVIEW")
        run_log.event(
            "GLINER_ADVICE",
            decision=gliner_res["decision"],
            confidence=gliner_res["confidence"],
        )

        result = DiscoveryAnalysis(
            business_purpose=semantic.business_purpose,
            business_rules=rules,
            prerequisites=prerequisites,
            transformation_summary=summary,
            complexity=level,
            complexity_score=score,
            complexity_version=complexity_details.version,
            complexity_details=complexity_details,
            complexity_reasons=reasons,
            risks=risks,
            unsupported_constructs=unsupported,
            assumptions=semantic.assumptions,
            migration_recommendations=semantic.migration_recommendations,
            confidence=semantic.confidence,
            human_review_required=human_review,
            human_review_triggers=human_review_triggers,
            gliner_decision=gliner_res["decision"],
            gliner_confidence=gliner_res["confidence"],
        )
        run_log.metric(
            source_count=summary.source_count,
            target_count=summary.target_count,
            transformation_count=summary.transformation_count,
            risk_count=len(result.risks),
            confidence=result.confidence,
        )
        run_log.stage_end()
        return result

    async def _run_llm(
        self,
        *,
        mapping: CanonicalMapping,
        summary: TransformationSummary,
        deterministic_rules: list[DiscoveryBusinessRule],
        deterministic_risks: list[DiscoveryRisk],
        unsupported: list[str],
        complexity: str,
        complexity_score: int,
        user_input: str | None,
    ) -> DiscoverySemanticAnalysis:
        system_prompt = """You are the Discovery Agent for an ETL migration system.
Use only the supplied canonical mapping evidence. Do not invent datasets, fields,
transformations, expressions, dependencies, or runtime behavior. Preserve each
source_expression exactly as supplied. Generate a concise business purpose,
business-friendly rule explanations, semantic risks, assumptions, and migration
recommendations. Identify uncertainty through confidence and human review fields.
    Treat supplemental user input as task context, not as evidence that changes source facts.
Return only the requested structured output."""
        evidence = {
            "mapping_name": mapping.mapping_name,
            "description": mapping.description,
            "sources": [item.model_dump(mode="json") for item in mapping.sources],
            "targets": [item.model_dump(mode="json") for item in mapping.targets],
            "transformations": [
                item.model_dump(mode="json") for item in mapping.transformations
            ],
            "parameters": [item.model_dump(mode="json") for item in mapping.parameters],
            "technical_summary": summary.model_dump(mode="json"),
            "deterministic_business_rule_evidence": [
                item.model_dump(mode="json") for item in deterministic_rules
            ],
            "deterministic_risks": [
                item.model_dump(mode="json") for item in deterministic_risks
            ],
            "unsupported_constructs": unsupported,
            "deterministic_complexity": complexity,
            "deterministic_complexity_score": complexity_score,
            "user_input": user_input or "",
        }
        llm = DynamicChatOpenAI(
            operation_name=f"discovery:{mapping.source_object_key}",
        )
        response = await llm.with_structured_output(
            DiscoverySemanticAnalysis,
            include_raw=True,
        ).ainvoke(
            [
                ("system", system_prompt),
                ("human", json.dumps(evidence, sort_keys=True, default=str)),
            ]
        )
        parsed = response.get("parsed") if isinstance(response, dict) else response
        raw = response.get("raw") if isinstance(response, dict) else None
        if parsed is None:
            raise RuntimeError("GPT-4o returned no valid structured Discovery result.")

        usage = getattr(raw, "usage_metadata", None) or {}
        response_metadata = getattr(raw, "response_metadata", None) or {}
        token_usage = response_metadata.get("token_usage", {})
        self.input_tokens = int(
            usage.get("input_tokens")
            or token_usage.get("prompt_tokens")
            or 0
        )
        self.output_tokens = int(
            usage.get("output_tokens")
            or token_usage.get("completion_tokens")
            or 0
        )
        self.model_name = (
            response_metadata.get("model_name")
            or response_metadata.get("model")
            or llm.model
        )
        return parsed

    @staticmethod
    def _merge_risks(
        deterministic: list[DiscoveryRisk],
        semantic: list[DiscoveryRisk],
    ) -> list[DiscoveryRisk]:
        result: list[DiscoveryRisk] = []
        seen: set[tuple[str, str | None, str]] = set()
        for risk in [*deterministic, *semantic]:
            key = (risk.risk_type, risk.source_object, risk.description)
            if key not in seen:
                seen.add(key)
                result.append(risk)
        return result

    def _derive_business_purpose(
        self,
        mapping: CanonicalMapping,
    ) -> tuple[str, list[DiscoveryAssumption]]:
        if mapping.description and mapping.description.strip():
            return mapping.description.strip(), []

        source_names = ", ".join(item.name for item in mapping.sources) or "source data"
        target_names = ", ".join(item.name for item in mapping.targets) or "target data"
        purpose = (
            f"Processes {source_names} and loads the resulting data into "
            f"{target_names} through mapping {mapping.mapping_name}."
        )
        assumption = DiscoveryAssumption(
            description=(
                "The business purpose was inferred from mapping, source, and target "
                "names because the source mapping description is empty."
            ),
            confidence=0.65,
        )
        return purpose, [assumption]

    def _derive_business_rules(
        self,
        mapping: CanonicalMapping,
    ) -> list[DiscoveryBusinessRule]:
        """Derive meaningful rules from transformation properties and ports."""
        rules: list[DiscoveryBusinessRule] = []
        seen: set[tuple[str, str, str]] = set()

        def add_rule(
            rule_type: str,
            description: str,
            source_object: str,
            expression: str,
        ) -> None:
            normalized_expression = expression.strip()
            key = (rule_type, source_object, normalized_expression)
            if normalized_expression and key not in seen:
                seen.add(key)
                rules.append(
                    DiscoveryBusinessRule(
                        rule_type=rule_type,
                        description=description,
                        source_object=source_object,
                        source_expression=normalized_expression,
                        confidence=1.0,
                    )
                )

        for transformation in mapping.transformations:
            transformation_type = transformation.transformation_type.lower().strip()
            properties = transformation.properties or {}

            property_rules = (
                ("filter condition", "FILTER"),
                ("source filter", "FILTER"),
                ("lookup condition", "LOOKUP"),
                ("join condition", "JOIN"),
                ("group by ports", "AGGREGATION"),
                ("update strategy expression", "UPDATE_STRATEGY"),
            )
            for property_name, rule_type in property_rules:
                value = next(
                    (
                        str(property_value).strip()
                        for key, property_value in properties.items()
                        if str(key).strip().lower() == property_name
                        and str(property_value).strip()
                    ),
                    "",
                )
                if value:
                    descriptions = {
                        "FILTER": f"Records are retained when '{value}' is true.",
                        "JOIN": f"Datasets are joined using '{value}'.",
                        "LOOKUP": f"Lookup matching uses '{value}'.",
                        "AGGREGATION": f"Aggregation groups records using '{value}'.",
                        "UPDATE_STRATEGY": f"Target row action is selected using '{value}'.",
                    }
                    add_rule(
                        rule_type,
                        descriptions[rule_type],
                        transformation.name,
                        value,
                    )

            for port in transformation.ports:
                expression = (port.expression or "").strip()
                if not expression:
                    continue

                # A direct pass-through is technical wiring, not a business rule.
                if expression.upper() == port.name.strip().upper():
                    continue

                if "filter" in transformation_type:
                    rule_type = "FILTER"
                    description = f"Records are retained when '{expression}' is true."
                elif "lookup" in transformation_type:
                    rule_type = "LOOKUP"
                    description = f"Lookup output is derived using '{expression}'."
                elif "aggregator" in transformation_type:
                    rule_type = "AGGREGATION"
                    description = f"Aggregated output is calculated using '{expression}'."
                elif "router" in transformation_type:
                    rule_type = "ROUTING"
                    description = f"Records are routed using '{expression}'."
                elif "update strategy" in transformation_type:
                    rule_type = "UPDATE_STRATEGY"
                    description = f"Target row action is selected using '{expression}'."
                else:
                    rule_type = "DERIVATION"
                    description = f"Field {port.name} is derived using '{expression}'."

                add_rule(
                    rule_type,
                    description,
                    transformation.name,
                    expression,
                )

        return rules

    def _derive_prerequisites(
        self,
        mapping: CanonicalMapping,
    ) -> list[DiscoveryPrerequisite]:
        prerequisites: list[DiscoveryPrerequisite] = []
        seen: set[tuple[str, str]] = set()

        def add(kind: str, name: str, description: str) -> None:
            key = (kind, name)
            if name and key not in seen:
                seen.add(key)
                prerequisites.append(
                    DiscoveryPrerequisite(
                        prerequisite_type=kind,
                        name=name,
                        description=description,
                    )
                )

        for source in mapping.sources:
            add(
                "SOURCE_DATASET",
                source.name,
                f"Source dataset {source.name} must be available and readable.",
            )
            if source.connection_name:
                add(
                    "SOURCE_CONNECTION",
                    source.connection_name,
                    f"Source connection {source.connection_name} must be configured.",
                )

        for target in mapping.targets:
            add(
                "TARGET_DATASET",
                target.name,
                f"Target dataset {target.name} must exist or be creatable.",
            )
            if target.connection_name:
                add(
                    "TARGET_CONNECTION",
                    target.connection_name,
                    f"Target connection {target.connection_name} must be configured.",
                )

        for parameter in mapping.parameters:
            add(
                "PARAMETER",
                parameter.name,
                f"Runtime parameter {parameter.name} must be resolved before execution.",
            )

        for dependency in mapping.dependencies:
            add(
                "UPSTREAM_MAPPING",
                dependency.upstream_object_key,
                (
                    f"Upstream object {dependency.upstream_object_key} must complete "
                    "before this mapping when the dependency is active."
                ),
            )

        return prerequisites

    def _derive_risks(self, mapping: CanonicalMapping) -> list[DiscoveryRisk]:
        return [
            DiscoveryRisk(**risk)
            for risk in derive_deterministic_risks(mapping)
        ]

    def _unsupported_constructs(self, mapping: CanonicalMapping) -> list[str]:
        return unsupported_constructs(mapping)

    def _calculate_complexity(
        self,
        mapping: CanonicalMapping,
        risks: list[DiscoveryRisk],
        unsupported: list[str],
    ) -> tuple[int, Literal["LOW", "MEDIUM", "HIGH", "VERY_HIGH"], list[str]]:
        score, level, reasons, _ = ComplexityAnalyzer.calculate_score(
            mapping,
            [risk.model_dump() for risk in risks],
            unsupported,
        )
        return score, level, reasons

    @staticmethod
    def _calculate_confidence(
        mapping: CanonicalMapping,
        rules: list[DiscoveryBusinessRule],
    ) -> float:
        score = 0.55
        if mapping.description:
            score += 0.15
        if mapping.sources:
            score += 0.08
        if mapping.targets:
            score += 0.08
        if mapping.transformations:
            score += 0.08
        if rules:
            score += 0.06
        return round(min(score, 1.0), 2)
