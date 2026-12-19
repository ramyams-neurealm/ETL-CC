"""Validation of mappings with several sources and several targets."""

import asyncio
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from etl_cc.ab_initio_parser import AbInitioGraphParser
from etl_cc.agents import validation_agent as va
from etl_cc.agents.matchflow_comparator import MatchFlowComparator, MatchFlowResult

GRAPH = (
    Path(__file__).parents[1]
    / "runtime_sources/ab_initio_graph/retail_sales_enterprise_high (3).mp"
)
SALES_ROW = {
    "txn_id": 1001, "store_id": 1, "customer_id": 1, "product_id": 1,
    "txn_date": "2023-01-15", "quantity": 10, "unit_price": 15.5,
    "discount_pct": 5.0, "channel": "online",
}
COMPLETIONS = {
    "customer_name": "Ann", "segment": "Retail", "country": "US",
    "product_name": "Pen", "category": "Office", "cost_price": 2.5,
    "store_name": "Main", "region": "East",
}


@pytest.fixture
def mapping():
    return AbInitioGraphParser().parse_file(GRAPH)[0]


def _sales_only_result(mapping):
    """What GPT-4o returned for this graph: only the driving source is filled."""
    cells = [{"field_name": k, "value": v} for k, v in SALES_ROW.items()]
    scenario = {
        "test_id": "x", "category": "HAPPY_PATH", "title": "t", "description": "d",
        "input_rows": [{"cells": cells}], "expected_behavior": "loaded",
    }
    return va.SyntheticTestDataResult.model_validate({
        "mapping_name": mapping.mapping_name,
        "comparison_keys": ["txn_id"],
        "scenarios": [scenario, {**scenario, "category": "NEGATIVE"}],
    })


def _fake_llm(responses, calls):
    class FakeLLM:
        model = "fake"

        def __init__(self, **kwargs):
            pass

        def with_structured_output(self, schema, **kwargs):
            async def ainvoke(messages):
                calls.append(schema)
                raw = SimpleNamespace(
                    usage_metadata={"input_tokens": 10, "output_tokens": 1},
                    response_metadata={},
                )
                return {"parsed": responses[schema], "raw": raw}

            return SimpleNamespace(ainvoke=ainvoke)

    return FakeLLM


def _completion(mapping, names):
    return va.SyntheticFieldCompletion(fields=[
        {"dataset_name": d.name, "field_name": f.name, "values": [COMPLETIONS[f.name]]}
        for d in mapping.sources for f in d.fields if f.name in names
    ])


def test_fields_omitted_for_joined_sources_are_completed(mapping, monkeypatch):
    calls = []
    monkeypatch.setattr(va, "DynamicChatOpenAI", _fake_llm({
        va.SyntheticTestDataResult: _sales_only_result(mapping),
        va.SyntheticFieldCompletion: _completion(mapping, set(COMPLETIONS)),
    }, calls))
    generator = va.SyntheticTestDataGenerator()
    result = asyncio.run(generator.run(mapping, {}, {}))

    rows = [row.as_dict() for s in result.scenarios for row in s.input_rows]
    for dataset in mapping.sources:
        assert va.ValidationAgent._prepare_one_dataset_rows(rows, dataset), dataset.name
    assert calls == [va.SyntheticTestDataResult, va.SyntheticFieldCompletion]
    assert generator.input_tokens == 20


def test_completion_is_bounded_and_reports_what_is_still_missing(mapping, monkeypatch):
    calls = []
    monkeypatch.setattr(va, "DynamicChatOpenAI", _fake_llm({
        va.SyntheticTestDataResult: _sales_only_result(mapping),
        va.SyntheticFieldCompletion: _completion(mapping, set(COMPLETIONS) - {"country"}),
    }, calls))
    generator = va.SyntheticTestDataGenerator()
    result = asyncio.run(generator.run(mapping, {}, {}))

    assert len(calls) == 1 + generator.MAX_COMPLETION_ATTEMPTS
    assert [f.name for _, f in generator._missing_required_fields(mapping, result)] == ["country"]


def test_target_view_contains_only_the_upstream_branch(mapping):
    views = {t.name: va.ValidationAgent._target_view(mapping, t) for t in mapping.targets}

    rejected = views["Output_Rejected_Sales"]
    assert [s.name for s in rejected.sources] == ["Input_Sales"]
    assert {t.name for t in rejected.transformations} == {
        "Replicate_Raw_Sales", "Filter_Invalid_Sales",
    }
    assert {s.name for s in views["Output_Store_Monthly_Sales"].sources} == {
        "Input_Sales", "Input_Stores",
    }
    assert len(mapping.targets) == 3


def test_dedup_keys_apply_only_to_the_source_that_owns_them(mapping):
    keys = {
        s.name: va.ValidationAgent._deduplication_keys(mapping, s) for s in mapping.sources
    }
    assert keys == {
        "Input_Sales": ["txn_id"], "Input_Customers": [],
        "Input_Products": [], "Input_Stores": [],
    }


def test_combined_match_is_gated_by_the_worst_target():
    def result(matched, different):
        return MatchFlowResult(
            rows_compared=matched + different, matched_rows=matched,
            different_rows=different, missing_rows=0, additional_rows=0,
            match_percentage=100 * matched / (matched + different),
        )

    combined = va.ValidationAgent._combine_matches({"big": result(999, 0), "small": result(0, 1)})
    assert combined.match_percentage == 0
    assert combined.rows_compared == 1000


def test_decimal_keys_match_across_scales_but_string_keys_stay_exact(mapping):
    target = next(t for t in mapping.targets if t.name == "Output_Rejected_Sales")
    keys = ["txn_id", "unit_price", "channel"]
    typed = lambda rows: va.ValidationAgent._type_decimal_keys(rows, keys, target)
    reference = [{"txn_id": Decimal("1"), "unit_price": Decimal("20.0"), "channel": "007"}]

    same = [{"txn_id": "1", "unit_price": "20.00", "channel": "007"}]
    other = [{"txn_id": "1", "unit_price": "20.00", "channel": "7"}]
    compare = lambda rows: MatchFlowComparator().compare_rows(typed(reference), typed(rows), keys)
    assert compare(same).match_percentage == 100
    assert compare(other).match_percentage == 0


def _invariants(invariant, final_rows, datasets, operations):
    plan = va.ReferencePlan(
        mapping_name="m", primary_input="S", output_name="T", comparison_keys=["store"],
        operations=operations,
        invariants=[{"invariant_id": "INV-001", "description": "d", **invariant}],
    )
    return va.RelationalIRExecutor._invariants(plan, final_rows, datasets)[0]["passed"]


@pytest.mark.parametrize("ids, expected", [((1, 2), True), ((1, 1), False)])
def test_unique_invariant_is_checked_where_the_field_still_exists(ids, expected):
    detail = [{"txn": value, "store": 1} for value in ids]
    final = [{"store": 1, "n": 2}]
    operations = [
        {"operation_id": "1", "operation": "PASSTHROUGH", "input_name": "S", "output_name": "D"},
        {"operation_id": "2", "operation": "AGGREGATE", "input_name": "D", "output_name": "T"},
    ]
    assert _invariants(
        {"invariant_type": "UNIQUE_KEYS", "fields": ["txn"]},
        final, {"S": detail, "D": detail, "T": final}, operations,
    ) is expected


@pytest.mark.parametrize("operation, expected", [("FILTER", True), ("PASSTHROUGH", False)])
def test_row_count_preserved_applies_only_to_row_preserving_plans(operation, expected):
    source, final = [{"store": 1}, {"store": 2}], [{"store": 1}]
    assert _invariants(
        {"invariant_type": "ROW_COUNT_PRESERVED"}, final, {"S": source, "T": final},
        [{"operation_id": "1", "operation": operation, "input_name": "S", "output_name": "T"}],
    ) is expected


@pytest.mark.parametrize("last, connected", [
    ("Filter_Invalid_Sales", True), ("Replicate_Raw_Sales", False),
])
def test_plan_is_connected_to_its_target_only_along_a_real_flow(mapping, last, connected):
    target = next(t for t in mapping.targets if t.name == "Output_Rejected_Sales")
    view = va.ValidationAgent._target_view(mapping, target)
    plan = va.ReferencePlan(
        mapping_name="m", primary_input="Input_Sales", output_name=target.name,
        comparison_keys=["txn_id"],
        operations=[{
            "operation_id": "REF-001", "operation": "PASSTHROUGH",
            "input_name": "Input_Sales", "output_name": last,
        }],
    )
    plan = va.ValidationAgent._connect_plan_output(view, plan)
    assert va.ReferencePlanValidator().run(view, plan).safe_to_execute is connected
