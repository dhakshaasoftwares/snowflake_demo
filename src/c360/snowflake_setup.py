"""Run the Snowflake platform scripts (00 bootstrap, 01 governance) from Python, statement by statement.

    python -m c360.snowflake_setup              # runs 00 + 01 as ACCOUNTADMIN
    python -m c360.snowflake_setup --dry-run    # just list the statements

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


if __name__ == "__main__":
    run(dry_run="--dry-run" in sys.argv)
