"""Load bronze Parquet (and the ingestion run log) into Snowflake BRONZE / OPS_RAW.

Trial-friendly stand-in for the production path (S3 landing -> Snowpipe auto-ingest):
  PUT file://bronze/<dataset>/*.parquet  @BRONZE.LANDING/<dataset>/
  CREATE TABLE IF NOT EXISTS ... USING TEMPLATE (INFER_SCHEMA(...))   -- schema from the files
  COPY INTO ... MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE               -- load metadata = idempotent

Credentials come only from env vars (SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD or
SNOWFLAKE_PRIVATE_KEY_PATH, SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE).
SNOWFLAKE_PASSWORD may hold a programmatic access token (PAT): Snowflake accepts it in place of a password.
Requires: pip install snowflake-connector-python
"""
from __future__ import annotations

import os

from c360.config import Paths, default_paths

BRONZE_DATASETS = ["crm_customers_cdc", "billing_invoices", "usage_events", "product_plans", "care_tickets"]


def _env(name: str, default: str | None = None) -> str | None:
    """Read an env var, stripping whitespace and Windows CR (a .env edited in Notepad)."""
    v = os.environ.get(name, default)
    return v.strip().strip('"').strip("'").strip() if v is not None else None


def normalise_account(raw: str) -> str:
    """Accept what people paste: full URLs, *.snowflakecomputing.com hosts, app.snowflake.com links."""
    a = raw.strip().lower()
    for prefix in ("https://", "http://"):
        a = a.removeprefix(prefix)
    a = a.split("/")[0]
    a = a.removesuffix(".snowflakecomputing.com")
    if a.startswith("app.snowflake.com") or not a:
        raise SystemExit("SNOWFLAKE_ACCOUNT looks like a Snowsight URL. Use ORGNAME-ACCOUNTNAME; run in a worksheet:\n"
                         "  SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();")
    if "." in a and "-" not in a.split(".")[0] and len(a.split(".")) == 2 and not a.split(".")[1].startswith(("ap-", "us-", "eu-", "ca-", "sa-", "me-", "af-")):
        a = a.replace(".", "-")  # ORGNAME.ACCOUNTNAME -> ORGNAME-ACCOUNTNAME
    return a


def connect():
    import snowflake.connector

    for var in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER"):
        if not _env(var):
            raise SystemExit(f"{var} is not set (did you run: set -a; source .env; set +a ?)")
    kwargs = dict(
        account=normalise_account(_env("SNOWFLAKE_ACCOUNT")), user=_env("SNOWFLAKE_USER"),
        role=_env("SNOWFLAKE_ROLE", "C360_LOADER"),
        warehouse=_env("SNOWFLAKE_WAREHOUSE", "C360_LOAD_WH"),
        database=_env("SNOWFLAKE_DATABASE", "DXP_DEV"),
        session_parameters={"QUERY_TAG": "c360_loader", "TIMEZONE": "UTC"},
    )
    if _env("SNOWFLAKE_PRIVATE_KEY_PATH"):
        kwargs["private_key_file"] = os.path.expanduser(_env("SNOWFLAKE_PRIVATE_KEY_PATH"))
    elif _env("SNOWFLAKE_PASSWORD"):
        kwargs["password"] = _env("SNOWFLAKE_PASSWORD")  # password or access token (PAT)
    else:
        raise SystemExit("Set SNOWFLAKE_PRIVATE_KEY_PATH (key-pair) or SNOWFLAKE_PASSWORD (password / access token)")
    return snowflake.connector.connect(**kwargs)


def load_bronze(p: Paths | None = None) -> dict:
    p = p or default_paths()
    out = {}
    with connect() as con, con.cursor() as cur:
        cur.execute("CREATE STAGE IF NOT EXISTS BRONZE.LANDING FILE_FORMAT = (TYPE = PARQUET)")
        cur.execute("CREATE FILE FORMAT IF NOT EXISTS BRONZE.FF_PARQUET TYPE = PARQUET USE_LOGICAL_TYPE = TRUE")
        for ds in BRONZE_DATASETS:
            files = sorted((p.bronze / ds).rglob("*.parquet"))
            if not files:
                continue
            for f in files:
                rel = f.parent.relative_to(p.bronze / ds).as_posix()
                target = f"@BRONZE.LANDING/{ds}/" + ("" if rel == "." else rel + "/")
                cur.execute(f"PUT 'file://{f.as_posix()}' '{target}' AUTO_COMPRESS = FALSE OVERWRITE = FALSE")
            table = f"BRONZE.{ds.upper()}"
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {table} USING TEMPLATE (
                  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) WITHIN GROUP (ORDER BY ORDER_ID)
                  FROM TABLE(INFER_SCHEMA(LOCATION => '@BRONZE.LANDING/{ds}/',
                                          FILE_FORMAT => 'BRONZE.FF_PARQUET', IGNORE_CASE => TRUE)))
                ENABLE_SCHEMA_EVOLUTION = TRUE""")
            cur.execute(f"""
                COPY INTO {table} FROM @BRONZE.LANDING/{ds}/
                FILE_FORMAT = (FORMAT_NAME = 'BRONZE.FF_PARQUET')
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                PATTERN = '.*[.]parquet'
                ON_ERROR = ABORT_STATEMENT""")
            out[ds] = sum(int(r[3] or 0) for r in cur.fetchall() if len(r) > 3 and str(r[1]).startswith("LOADED"))

        runs = p.artifacts / "ingestion_runs.jsonl"
        if runs.exists():
            cur.execute("CREATE STAGE IF NOT EXISTS OPS_RAW.LANDING FILE_FORMAT = (TYPE = JSON)")
            cur.execute(f"PUT 'file://{runs.as_posix()}' @OPS_RAW.LANDING/ AUTO_COMPRESS = TRUE OVERWRITE = TRUE")
            cur.execute("""
                CREATE OR REPLACE TABLE OPS_RAW.INGESTION_RUNS AS
                SELECT $1:run_id::string run_id, $1:dataset::string dataset, $1:pattern::string pattern,
                       $1:contract_version::string contract_version, $1:started_at::string started_at,
                       $1:finished_at::string finished_at, $1:status::string status,
                       $1:units_processed::int units_processed, $1:rows_read::int rows_read,
                       $1:rows_loaded::int rows_loaded, $1:rows_rejected::int rows_rejected,
                       $1:reject_pct::float reject_pct, $1:error::string error
                FROM @OPS_RAW.LANDING/ingestion_runs.jsonl.gz (FILE_FORMAT => (TYPE = JSON))""")
    return out


def check() -> None:
    """Print who/what the session is, to confirm credentials before loading anything."""
    print(f"connecting to https://{normalise_account(_env('SNOWFLAKE_ACCOUNT') or '')}.snowflakecomputing.com "
          f"as {_env('SNOWFLAKE_USER')} ...")
    with connect() as con, con.cursor() as cur:
        cur.execute("select current_account(), current_user(), current_role(), current_warehouse(), current_database()")
        acct, user, role, wh, db = cur.fetchone()
        print(f"OK  account={acct} user={user} role={role} warehouse={wh} database={db}")


if __name__ == "__main__":
    import sys

    check() if "--check" in sys.argv else print(load_bronze())
