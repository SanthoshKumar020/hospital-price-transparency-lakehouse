"""Shared pytest fixtures: one local Spark session (Delta enabled) for the
whole test session, and a fresh temp project root per test so tests never
touch the real ``data/lakehouse``.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from hpt_lakehouse.config import Settings
from hpt_lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark(Settings(mode="local", base_path=PROJECT_ROOT))
    yield session
    session.stop()


@pytest.fixture()
def settings(tmp_path):
    return Settings(mode="local", base_path=tmp_path)
