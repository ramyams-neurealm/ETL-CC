"""Deterministic harness around the LLM agents.

Modules:
- ``tokens``: one shared tokenizer for every prompt budget.
- ``context_builder``: token-budgeted, prioritised prompt assembly with a
  persisted manifest of what each prompt contained.
- ``memory``: short-term workflow memory and episodic per-mapping history.
- ``housekeeping``: periodic purge of expired temporary data.
"""
