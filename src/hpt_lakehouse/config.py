"""Configuration: one place that knows where data lives.

Local mode (default): Delta tables live under ``<base>/lakehouse/<layer>/<table>``
on the local filesystem, and raw files under ``<base>/data/raw``.

Databricks mode (set ``HPT_MODE=databricks``): tables are Unity Catalog
three-part names ``<catalog>.<schema>.<table>`` and raw files are read from a
Unity Catalog Volume path (``HPT_VOLUME_PATH``). No code besides this module
needs to know which mode it is in.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def project_root() -> Path:
    """Repo root (the folder that contains ``src/`` and ``data/``)."""
    return Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    mode: str  # "local" or "databricks"
    base_path: Path
    catalog: str = "workspace"
    schema: str = "default"
    volume_path: str = "/Volumes/workspace/default/hpt_raw"
    app_name: str = "hospital-price-transparency-lakehouse"

    @property
    def raw_path(self) -> Path:
        return self.base_path / "data" / "raw"

    @property
    def lakehouse_path(self) -> Path:
        return self.base_path / "data" / "lakehouse"

    @property
    def outputs_path(self) -> Path:
        return self.base_path / "data" / "outputs"

    def table_location(self, layer: str, table: str) -> str:
        """Where a Delta table lives: a local path or a Unity Catalog name."""
        if self.mode == "databricks":
            return f"{self.catalog}.{self.schema}.{layer}_{table}"
        return str(self.lakehouse_path / layer / table)

    def raw_location(self, subpath: str = "") -> str:
        if self.mode == "databricks":
            return f"{self.volume_path}/{subpath}".rstrip("/")
        return str(self.raw_path / subpath)


def load_settings(base_path: str | Path | None = None) -> Settings:
    mode = os.environ.get("HPT_MODE", "local").lower()
    if mode not in ("local", "databricks"):
        raise ValueError(f"HPT_MODE must be 'local' or 'databricks', got {mode!r}")
    return Settings(
        mode=mode,
        base_path=Path(base_path) if base_path else project_root(),
        catalog=os.environ.get("HPT_CATALOG", "workspace"),
        schema=os.environ.get("HPT_SCHEMA", "default"),
        volume_path=os.environ.get(
            "HPT_VOLUME_PATH", "/Volumes/workspace/default/hpt_raw"
        ),
    )
