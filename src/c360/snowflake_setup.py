"""Run the Snowflake platform scripts (00 bootstrap, 01 governance) from Python, statement by statement.

    python -m c360.snowflake_setup              # runs 00 + 01 as ACCOUNTADMIN
    python -m c360.snowflake_setup --dry-run    # just list the statements
    python -m c360.snowflake_setup --verify-governance   # check + fix the transformer's governance access

Same scripts you would paste into a worksheet; useful when worksheets are awkward or for automation.
Scripts are idempotent, so re-running after a fix is safe. Stops at the first failing statement and
prints it.
"""
from __future__ import annotations

import io
import sys

from c360.config import REPO_ROOT

SCRIPTS = ["00_platform_bootstrap.sql", "01_governance.sql"]


def statements(script: str) -> list[str]:
    from snowflake.connector.util_text import split_statements

    sql = (REPO_ROOT / "snowflake" / script).read_text()
    return [s.strip() for s, _ in split_statements(io.StringIO(sql), remove_comments=True) if s.strip()]


def run(dry_run: bool = False) -> None:
    from c360.snowflake_loader import connect

    if dry_run:
        for script in SCRIPTS:
            for i, stmt in enumerate(statements(script), 1):
                print(f"{script} #{i}: {' '.join(stmt.split())[:110]}")
        return
    with connect(role="ACCOUNTADMIN") as con, con.cursor() as cur:
        for script in SCRIPTS:
            stmts = statements(script)
            print(f"== {script}: {len(stmts)} statements")
            for i, stmt in enumerate(stmts, 1):
                try:
                    cur.execute(stmt)
                except Exception as exc:  # show exactly which statement failed, then stop
                    print(f"\nFAILED at {script} statement #{i}:\n{stmt}\n\n{exc}")
                    raise SystemExit(1)
                print(f"  ok #{i:>3} {' '.join(stmt.split())[:90]}")
        cur.execute("show roles like 'C360%'")
        print(f"\nDone. C360 roles: {', '.join(sorted(r[1] for r in cur.fetchall()))}")


GOVERNANCE_GRANTS = [
    "GRANT USAGE ON DATABASE GOVERNANCE TO ROLE C360_TRANSFORMER",
    "GRANT USAGE ON SCHEMA GOVERNANCE.TAGS TO ROLE C360_TRANSFORMER",
    "GRANT USAGE ON SCHEMA GOVERNANCE.POLICIES TO ROLE C360_TRANSFORMER",
    "GRANT APPLY ON TAG GOVERNANCE.TAGS.DATA_CLASSIFICATION TO ROLE C360_TRANSFORMER",
    "GRANT APPLY ON TAG GOVERNANCE.TAGS.PII_TYPE TO ROLE C360_TRANSFORMER",
    "GRANT APPLY ON ROW ACCESS POLICY GOVERNANCE.POLICIES.RAP_CUSTOMER_SEGMENT TO ROLE C360_TRANSFORMER",
    "GRANT SELECT ON TABLE GOVERNANCE.POLICIES.SEGMENT_ENTITLEMENTS TO ROLE C360_TRANSFORMER",
]


def verify_governance() -> None:
    """Check governance objects exist, (re)apply the transformer's grants, then prove access AS the transformer."""
    from c360.snowflake_loader import connect

    print("1) As ACCOUNTADMIN: do the governance objects exist?")
    with connect(role="ACCOUNTADMIN") as con, con.cursor() as cur:
        cur.execute("SELECT CURRENT_ACCOUNT(), CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME()")
        print("   account:", cur.fetchone())
        cur.execute("SHOW DATABASES LIKE 'GOVERNANCE'")
        dbs = cur.fetchall()
        print("   database GOVERNANCE:", "exists" if dbs else "MISSING")
        if not dbs:
            raise SystemExit("   -> run: python -m c360.snowflake_setup   (creates it), then this check again")
        cur.execute("SHOW TAGS IN SCHEMA GOVERNANCE.TAGS")
        print("   tags:", [r[1] for r in cur.fetchall()] or "MISSING (01_governance.sql has not run)")
        cur.execute("SHOW ROW ACCESS POLICIES IN SCHEMA GOVERNANCE.POLICIES")
        print("   row access policies:", [r[1] for r in cur.fetchall()] or "MISSING")
        print("\n2) As ACCOUNTADMIN: apply the transformer's governance grants")
        for g in GOVERNANCE_GRANTS:
            try:
                cur.execute(g)
                print("   ok  ", g)
            except Exception as exc:
                print("   FAIL", g, "->", " ".join(str(exc).split())[:160])
    print("\n3) As C360_TRANSFORMER: can it actually see them?")
    with connect(role="C360_TRANSFORMER") as con, con.cursor() as cur:
        for q in ("SHOW SCHEMAS IN DATABASE GOVERNANCE", "SHOW TAGS IN SCHEMA GOVERNANCE.TAGS"):
            try:
                cur.execute(q)
                print(f"   ok   {q}: {[r[1] for r in cur.fetchall()]}")
            except Exception as exc:
                print(f"   FAIL {q} -> {' '.join(str(exc).split())[:200]}")


if __name__ == "__main__":
    if "--verify-governance" in sys.argv:
        verify_governance()
    else:
        run(dry_run="--dry-run" in sys.argv)
