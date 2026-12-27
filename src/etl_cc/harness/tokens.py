"""Shared token counting for prompt budgets."""
from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from typing import Any

import tiktoken


@lru_cache(maxsize=1)
def token_encoder() -> tiktoken.Encoding:
    """Return the tokenizer for GPT-4o, falling back to its base encoding."""
    try:
        return tiktoken.encoding_for_model("gpt-4o")
    except KeyError:
        return tiktoken.get_encoding("o200k_base")


def count_tokens(text: str) -> int:
    """Count tokens in text; empty text costs nothing."""
    if not text:
        return 0
    return len(token_encoder().encode(text))


def canonical_json(value: Any) -> str:
    """Serialise exactly as prompts do (sorted keys, str fallback)."""
    return json.dumps(value, sort_keys=True, default=str)


def count_json_tokens(value: Any) -> int:
    return count_tokens(canonical_json(value))


def content_hash(value: Any) -> str:
    """Stable SHA-256 of a JSON-serialisable value."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()
