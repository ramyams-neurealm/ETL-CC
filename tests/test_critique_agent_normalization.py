from pathlib import Path

from etl_cc.ab_initio_parser import AbInitioGraphParser
from etl_cc.agents.conversion_agent import ConversionResult, GeneratedFile
from etl_cc.agents.critique_agent import (
    CritiqueAgent,
    CritiqueIssue,
    CritiqueResult,
)
from etl_cc.models import (
    CanonicalConnector,
    CanonicalDataset,
    CanonicalField,
    CanonicalMapping,
    CanonicalTransformation,
)


def _conversion(
    unit_test: str,
    pyspark_code: str = "def transform(inputs, *, parameters=None):\n    return {}\n",
) -> ConversionResult:
    return ConversionResult(
        mapping_name="sales",
        target_platform="DATABRICKS",
        target_framework="PYSPARK",
        generated_files=[
            GeneratedFile(
                artifact_type="PYSPARK_CODE",
                file_name="sales.py",
                content=pyspark_code,
                media_type="text/x-python",
            ),
            GeneratedFile(
                artifact_type="UNIT_TEST",
                file_name="test_sales.py",
                content=unit_test,
                media_type="text/x-python",
            ),
            GeneratedFile(
                artifact_type="CONFIGURATION",
                file_name="config.json",
                content="{}",
                media_type="application/json",
            ),
        ],
        confidence=0.9,
    )


def _critique(category: str, description: str) -> CritiqueResult:
    return CritiqueResult(
        decision="REVISE",
        issues=[
            CritiqueIssue(
                severity="HIGH",
                category=category,
                description=description,
                recommendation="Review the generated test.",
            )
        ],
        business_rule_coverage=1.0,
        lineage_coverage=1.0,
        revision_required=True,
        confidence=0.95,
    )


def _mapping(
    *,
    decimal_output: bool = True,
    with_status_filter: bool = False,
) -> CanonicalMapping:
    source = CanonicalDataset(
        name="SRC_ORDERS",
        dataset_type="SOURCE",
        fields=[
            CanonicalField(
                name="ORDER_STATUS",
                data_type="STRING",
                nullable=True,
            ),
            CanonicalField(
                name="CUSTOMER_ID",
                data_type="INTEGER",
                nullable=True,
            ),
        ],
    )
    target_fields = [
        CanonicalField(name="CUSTOMER_ID", data_type="INTEGER"),
    ]
    if decimal_output:
        target_fields.append(
            CanonicalField(
                name="TOTAL_SALES",
                data_type="DECIMAL",
                precision=12,
                scale=2,
            )
        )

    transformations = []
    connectors = []
    if with_status_filter:
        transformations = [
            CanonicalTransformation(
                name="FILTER_COMPLETED",
                transformation_type="FILTER",
                properties={"condition": "ORDER_STATUS == 'COMPLETE'"},
            ),
            CanonicalTransformation(
                name="AGG_SALES",
                transformation_type="AGGREGATOR",
                properties={"group_by": ["CUSTOMER_ID"]},
            ),
        ]
        connectors = [
            CanonicalConnector(
                from_instance="FILTER_COMPLETED",
                to_instance="AGG_SALES",
            )
        ]
    return CanonicalMapping(
        source_vendor="AB_INITIO",
        source_object_key="customer/sales",
        mapping_name="sales",
        sources=[source],
        targets=[
            CanonicalDataset(
                name="TGT_SALES",
                dataset_type="TARGET",
                fields=target_fields,
            )
        ],
        transformations=transformations,
        connectors=connectors,
    )


def test_generic_decimal_critique_is_removed_when_expected_values_are_valid():
    unit_test = """
from decimal import Decimal

def test_sales(spark):
    deterministic_columns = ["CUSTOMER_ID", "TOTAL_SALES"]
    expected_rows = [(42, Decimal("125.50"))]
"""
    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_NUMERIC_TYPE",
            "DecimalType values use Decimal strings correctly. Ensure all expected values consistently use Decimal.",
        ),
        _mapping(),
        _conversion(unit_test),
        [],
    )

    assert result.decision == "PASS"
    assert result.revision_required is False
    assert result.issues == []


def test_decimal_critique_is_retained_when_expected_value_is_float():
    unit_test = """
from decimal import Decimal

def test_sales(spark):
    deterministic_columns = ["CUSTOMER_ID", "TOTAL_SALES"]
    expected_rows = [(42, 125.50)]
"""
    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_NUMERIC_TYPE",
            "TOTAL_SALES expected value uses a float.",
        ),
        _mapping(),
        _conversion(unit_test),
        [],
    )

    assert result.decision == "REVISE"
    assert result.revision_required is True
    assert len(result.issues) == 1


def test_filtered_null_or_noncompleted_group_finding_is_removed():
    sample_path = (
        Path(__file__).parents[1]
        / "runtime_sources"
        / "ab_initio_graph"
        / "sample_medium_customer_sales.mp"
    )
    mapping = AbInitioGraphParser().parse_file(sample_path)[0]

    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_SEMANTICS",
            "Tests omit all orders with null or non-completed status, which could create a null-key group in aggregation.",
        ),
        mapping,
        _conversion("def test_sales():\n    pass\n"),
        [],
    )

    assert result.decision == "PASS"
    assert result.revision_required is False
    assert result.issues == []


def test_genuine_null_group_key_finding_is_not_suppressed():
    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_SEMANTICS",
            "Expected rows omit a null CUSTOMER_ID group that passes the filter and reaches aggregation.",
        ),
        _mapping(with_status_filter=True),
        _conversion("def test_sales():\n    pass\n"),
        [],
    )

    assert result.decision == "REVISE"
    assert result.revision_required is True
    assert len(result.issues) == 1


def test_status_group_finding_is_not_removed_without_filter_to_aggregate_path():
    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_SEMANTICS",
            "Tests omit all orders with null or non-completed status, which could create a null-key group in aggregation.",
        ),
        _mapping(with_status_filter=False),
        _conversion("def test_sales():\n    pass\n"),
        [],
    )

    assert result.decision == "REVISE"
    assert len(result.issues) == 1


def test_aggregate_lineage_finding_is_removed_when_group_and_measure_are_grounded():
    sample_path = (
        Path(__file__).parents[1]
        / "runtime_sources"
        / "ab_initio_graph"
        / "sample_medium_customer_sales.mp"
    )
    mapping = AbInitioGraphParser().parse_file(sample_path)[0]
    code = """
from pyspark.sql import functions as F

def transform(inputs):
    detail = inputs["SRC_CUSTOMER_CATEGORY_SALES"]
    aggregated = detail.groupBy("CUSTOMER_ID", "CATEGORY").agg(
        F.sum("LINE_AMOUNT").alias("TOTAL_SALES"),
        F.count("LINE_AMOUNT").alias("LINE_COUNT"),
    )
    return {
        "TGT_CUSTOMER_CATEGORY_SALES": aggregated.select(
            "CUSTOMER_ID", "CATEGORY", "TOTAL_SALES", "LINE_COUNT"
        )
    }
"""

    result = CritiqueAgent._normalize_critique(
        _critique(
            "LINEAGE_COVERAGE",
            "Lineage could not be resolved for LINE_COUNT and TOTAL_SALES in target TGT_CUSTOMER_CATEGORY_SALES.",
        ),
        mapping,
        _conversion("def test_sales():\n    pass\n", code),
        [],
    )

    assert result.decision == "PASS"
    assert result.revision_required is False
    assert result.issues == []


def test_decimal_finding_about_lineage_is_removed_only_when_decimal_test_is_compliant():
    sample_path = (
        Path(__file__).parents[1]
        / "runtime_sources"
        / "ab_initio_graph"
        / "sample_medium_customer_sales.mp"
    )
    mapping = AbInitioGraphParser().parse_file(sample_path)[0]
    code = """
from pyspark.sql import functions as F

def transform(inputs):
    detail = inputs["SRC_CUSTOMER_CATEGORY_SALES"]
    return {"TGT_CUSTOMER_CATEGORY_SALES": detail.groupBy(
        "CUSTOMER_ID", "CATEGORY"
    ).agg(
        F.sum("LINE_AMOUNT").alias("TOTAL_SALES"),
        F.count("LINE_AMOUNT").alias("LINE_COUNT"),
    )}
"""
    unit_test = """
from decimal import Decimal

def test_sales(spark):
    deterministic_columns = [
        "CUSTOMER_ID", "CATEGORY", "TOTAL_SALES", "LINE_COUNT"
    ]
    expected_rows = [(42, "BOOKS", Decimal("50.00"), 2)]
"""
    result = CritiqueAgent._normalize_critique(
        _critique(
            "UNIT_TEST_NUMERIC_TYPE",
            "The tests correctly use decimal.Decimal values. Lineage coverage indicates unresolved lineage for TOTAL_SALES in the aggregate target.",
        ),
        mapping,
        _conversion(unit_test, code),
        [],
    )

    assert result.decision == "PASS"
    assert result.revision_required is False
    assert result.issues == []
