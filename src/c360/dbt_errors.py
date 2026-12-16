"""Summarise the last dbt run: what failed, why, and how much was skipped because of it.

    python -m c360.dbt_errors
"""
from __future__ import annotations

import json
from collections import Counter

from c360.config import REPO_ROOT


def main() -> None:
    path = REPO_ROOT / "dbt" / "target" / "run_results.json"
    if not path.exists():
        raise SystemExit(f"{path} not found - run dbt first")
    doc = json.loads(path.read_text())
    results = doc["results"]
    print(f"dbt {doc['metadata'].get('dbt_version')} | target args: {doc.get('args', {}).get('target')}")
    print("status counts:", dict(Counter(r["status"] for r in results)))
    seen = set()
    for r in results:
        if r["status"] not in ("error", "fail", "runtime error"):
            continue
        msg = " ".join((r.get("message") or "").split())
        key = msg[:160]
        dup = key in seen
        seen.add(key)
        print(f"\n[{r['status'].upper()}] {r['unique_id']}")
        print("   (same error as above)" if dup else f"   {msg[:1200]}")


if __name__ == "__main__":
    main()
