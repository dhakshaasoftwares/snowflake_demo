"""Data-contract enforcement shared by every ingestion pattern.

A contract (contracts/*.yaml) is the single definition of a dataset's schema, keys, quality rules,
classification and SLA. The same file drives:
  * row-level validation + quarantine at ingestion (this module, pandas and Spark flavours),
  * Snowflake object tags / masking policies (macros/governance.sql reads dbt `meta`),
  * consumer documentation (dbt docs / catalog).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import pandas as pd
import yaml

from c360.config import REPO_ROOT

CONTRACT_DIR = REPO_ROOT / "contracts"


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    required: bool = False
    pattern: str | None = None
    allowed_values: tuple | None = None
    min: float | None = None
    max: float | None = None
    classification: str = "internal"
    pii: str | None = None


@dataclass(frozen=True)
class Contract:
    id: str
    version: str
    primary_key: tuple[str, ...]
    columns: tuple[Column, ...]
    sla: dict = field(default_factory=dict)
    ingestion: dict = field(default_factory=dict)

    @property
    def names(self) -> list[str]:
        return [c.name for c in self.columns]

    @property
    def pii_columns(self) -> list[str]:
        return [c.name for c in self.columns if c.pii]

    @property
    def max_reject_pct(self) -> float:
        return float(self.sla.get("max_reject_pct", 0.0))


@cache
def load_contract(contract_id: str, directory: Path = CONTRACT_DIR) -> Contract:
    for path in directory.glob("*.yaml"):
        doc = yaml.safe_load(path.read_text())
        if doc.get("id") == contract_id:
            cols = tuple(
                Column(
                    name=c["name"], type=c["type"], required=c.get("required", False),
                    pattern=c.get("pattern"),
                    allowed_values=tuple(c["allowed_values"]) if c.get("allowed_values") else None,
                    min=c.get("min"), max=c.get("max"),
                    classification=c.get("classification", "internal"), pii=c.get("pii"),
                )
                for c in doc["schema"]
            )
            return Contract(id=doc["id"], version=doc["version"], primary_key=tuple(doc["primaryKey"]),
                            columns=cols, sla=doc.get("sla", {}), ingestion=doc.get("ingestion", {}))
    raise KeyError(f"No contract with id={contract_id!r} in {directory}")


class ContractBreach(RuntimeError):
    """Raised when a batch's reject rate exceeds the contract SLA: stop the line, don't load garbage."""


# ------------------------------------------------------------------ pandas
def _coerce(series: pd.Series, typ: str) -> pd.Series:
    s = series.replace({"": None})
    if typ == "string":
        return s.astype("string")
    if typ == "integer":
        return pd.to_numeric(s, errors="coerce").astype("Int64")
    if typ == "number":
        return pd.to_numeric(s, errors="coerce").astype("Float64")
    if typ == "boolean":
        return s.map(lambda v: None if v is None else str(v).lower() in ("true", "1", "t", "yes")).astype("boolean")
    if typ == "date":
        return pd.to_datetime(s, errors="coerce").dt.date
    if typ == "timestamp":
        return pd.to_datetime(s, errors="coerce", utc=True)
    raise ValueError(f"unsupported contract type {typ}")


def validate(df: pd.DataFrame, contract: Contract, passthrough: list[str] | None = None,
             check_primary_key: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (valid, rejected). `rejected` carries `_reject_reason` for the quarantine zone.

    passthrough: non-contract technical columns (e.g. CDC _op/_lsn) carried through untouched.
    check_primary_key: False for change logs, where many events per key are legitimate.
    """
    passthrough = passthrough or []
    missing = [c for c in contract.names if c not in df.columns]
    if missing:
        # A schema break is a contract breach for the whole batch, not a row problem.
        raise ContractBreach(f"{contract.id}: missing columns {missing}")

    raw = df[contract.names].copy()
    typed = pd.DataFrame({c.name: _coerce(raw[c.name], c.type) for c in contract.columns})
    reasons = pd.Series([[] for _ in range(len(typed))], index=typed.index)

    def flag(mask: pd.Series, msg: str) -> None:
        for i in mask[mask.fillna(False).astype(bool)].index:
            reasons[i].append(msg)

    for c in contract.columns:
        col, src = typed[c.name], raw[c.name]
        present_raw = src.notna() & (src.astype("string") != "")
        flag(present_raw & col.isna(), f"{c.name}:type({c.type})")
        if c.required:
            flag(~present_raw, f"{c.name}:required")
        if c.pattern:
            flag(col.notna() & ~col.astype("string").str.match(c.pattern, na=False), f"{c.name}:pattern")
        if c.allowed_values:
            flag(col.notna() & ~col.isin(list(c.allowed_values)), f"{c.name}:allowed_values")
        if c.min is not None:
            flag(col.notna() & (col < c.min), f"{c.name}:min({c.min})")
        if c.max is not None:
            flag(col.notna() & (col > c.max), f"{c.name}:max({c.max})")

    if check_primary_key:
        pk = list(contract.primary_key)
        flag(typed.duplicated(subset=pk, keep="first") & typed[pk].notna().all(axis=1),
             "primary_key:duplicate")

    for extra in passthrough:
        typed[extra] = df[extra]
        raw[extra] = df[extra]
    bad = reasons.map(bool)
    rejected = raw[bad].copy()
    rejected["_reject_reason"] = reasons[bad].map(lambda r: ";".join(r))
    return typed[~bad].reset_index(drop=True), rejected.reset_index(drop=True)


def enforce_sla(contract: Contract, total: int, rejected: int) -> float:
    pct = 100.0 * rejected / total if total else 0.0
    if pct > contract.max_reject_pct:
        raise ContractBreach(
            f"{contract.id}: reject rate {pct:.2f}% > SLA {contract.max_reject_pct}% ({rejected}/{total})")
    return pct


# ------------------------------------------------------------------ Spark
_SPARK_TYPES = {"string": "string", "integer": "bigint", "number": "double", "boolean": "boolean",
                "date": "date", "timestamp": "timestamp"}


def spark_ddl(contract: Contract) -> str:
    """Explicit schema for Spark readers: never infer schema on a production stream."""
    return ", ".join(f"{c.name} {_SPARK_TYPES[c.type]}" for c in contract.columns)


def spark_reject_reason_expr(contract: Contract) -> str:
    """A Spark SQL expression that yields NULL for valid rows or a ';'-joined reason string."""
    checks: list[str] = []
    for c in contract.columns:
        n = c.name
        if c.required:
            checks.append(f"CASE WHEN {n} IS NULL THEN '{n}:required' END")
        if c.pattern:
            pat = c.pattern.replace("\\", "\\\\").replace("'", "\\'")
            checks.append(f"CASE WHEN {n} IS NOT NULL AND NOT {n} RLIKE '{pat}' THEN '{n}:pattern' END")
        if c.allowed_values:
            vals = ", ".join(f"'{v}'" for v in c.allowed_values)
            checks.append(f"CASE WHEN {n} IS NOT NULL AND {n} NOT IN ({vals}) THEN '{n}:allowed_values' END")
        if c.min is not None:
            checks.append(f"CASE WHEN {n} < {c.min} THEN '{n}:min' END")
        if c.max is not None:
            checks.append(f"CASE WHEN {n} > {c.max} THEN '{n}:max' END")
    joined = ", ".join(checks)
    return f"nullif(concat_ws(';', {joined}), '')"


def classification_of(contract: Contract) -> dict[str, dict]:
    return {c.name: {"classification": c.classification, "pii": c.pii} for c in contract.columns}


_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


def assert_identifiers(contract: Contract) -> None:
    for n in contract.names:
        if not _IDENT.match(n):
            raise ValueError(f"{contract.id}: column {n!r} is not a portable identifier")
