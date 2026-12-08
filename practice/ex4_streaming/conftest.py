"""Exercise 4's fixture: a fresh lake per test, since a stream and its table are not shared."""

from __future__ import annotations

from pathlib import Path

import pytest

from practice.ex4_streaming._lake import Lake, make_lake


@pytest.fixture
def lake(tmp_path: Path) -> Lake:
    return make_lake(tmp_path / "d")
