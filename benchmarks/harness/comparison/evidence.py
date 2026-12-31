"""Compare independently projected facts without exposing record contents in reports."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable
from typing import Any

Rows = dict[str, list[dict[str, Any]]]


def _bag(facts: Iterable[tuple[Any, ...]]) -> Counter[str]:
    # Tuple equality alone conflates True with 1. Arrays inside a fact retain their order.
    return Counter(
        json.dumps(row, ensure_ascii=False, sort_keys=True, allow_nan=False)
        for row in facts
    )


class Evidence:
    def __init__(self) -> None:
        self.fields: dict[str, dict[str, Any]] = {}

    def check(
        self,
        field: str,
        expected: Iterable[tuple[Any, ...]],
        actual: Iterable[tuple[Any, ...]],
        *,
        core: bool = False,
        difference: str | None = None,
        reason: str = "",
    ) -> None:
        """Known representation differences never excuse a core mismatch."""
        wanted, found = _bag(expected), _bag(actual)
        missing = (wanted - found).total()
        extra = (found - wanted).total()
        if missing or extra:
            status = "incorrect" if core or not difference else difference
        elif not wanted:
            status = "unverified"
            reason = "No values in this sample"
        else:
            status = "preserved"
            reason = ""
        self.note(field, status, reason)
        self.fields[field].update(
            core=core, expected=wanted.total(), extra=extra, missing=missing
        )

    def note(self, field: str, status: str, reason: str) -> None:
        if field in self.fields:
            raise ValueError(f"Duplicate comparison field: {field}")
        self.fields[field] = {"reason": reason, "status": status}
