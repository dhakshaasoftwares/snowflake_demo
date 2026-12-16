from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from c360.config import Paths  # noqa: E402


@pytest.fixture()
def paths(tmp_path) -> Paths:
    return Paths(tmp_path / "data")


@pytest.fixture(scope="session")
def e2e(tmp_path_factory):
    """Run the whole pipeline once (generate -> ingest -> dbt build -> ML -> report) for the e2e tests."""
    import os

    from c360 import pipeline

    root = tmp_path_factory.mktemp("e2e") / "data"
    os.environ["C360_DATA_DIR"] = str(root)
    p = Paths(root)
    pipeline.step_generate(p, customers=800)
    ingest = pipeline.step_ingest(p)
    pipeline.step_transform(p)
    ml = pipeline.step_ml(p)
    report = pipeline.step_report(p)
    return {"paths": p, "ingest": ingest, "ml": ml, "report": report}
