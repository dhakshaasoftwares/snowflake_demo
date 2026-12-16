from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Paths:
    """Medallion storage layout. Locally a folder; in AWS the same layout maps to s3://<bucket>/<zone>/."""

    root: Path

    @property
    def landing(self) -> Path:      # immutable raw drops exactly as the source sent them
        return self.root / "landing"

    @property
    def bronze(self) -> Path:       # contract-validated, typed, append-only Parquet (open format)
        return self.root / "bronze"

    @property
    def quarantine(self) -> Path:   # rows that broke a data contract, with the reason
        return self.root / "quarantine"

    @property
    def state(self) -> Path:        # ingestion bookmarks: file manifests, cursors, stream checkpoints
        return self.root / "_state"

    @property
    def warehouse(self) -> Path:    # local DuckDB stand-in for Snowflake
        return self.root / "warehouse" / "c360.duckdb"

    @property
    def artifacts(self) -> Path:    # ML models, run reports, observability output
        return self.root / "artifacts"


def default_paths() -> Paths:
    return Paths(Path(os.environ.get("C360_DATA_DIR", REPO_ROOT / "data")).resolve())
