"""Print and optionally assert the execution plans of the main KPI queries.

Usage:
    python scripts/explain_kpis.py                 # print plans
    python scripts/explain_kpis.py --assert-index  # fail on a fact-table seq scan

The "current" and "top congestion" views are expected to reach the fact table
through ``idx_fact_trafic_time``. Scanning ``dim_troncon`` (20 rows) is normal:
the planner correctly prefers a sequential scan for such a small dimension.
"""

from __future__ import annotations

import argparse
import sys

import db

# (label, query). ANALYZE is used so the printed plan reflects real row counts.
QUERIES: tuple[tuple[str, str], ...] = (
    ("current KPIs per segment", "SELECT * FROM dwh.v_kpi_trafic_courant;"),
    (
        "network KPIs, latest window",
        "SELECT * FROM dwh.v_kpi_reseau_5min ORDER BY time_id DESC LIMIT 1;",
    ),
    ("congestion hotspots", "SELECT * FROM dwh.v_top_congestion;"),
    ("rain impact", "SELECT * FROM dwh.v_impact_pluie ORDER BY highway_class;"),
)

# Queries whose plan must not fall back to a full scan of the traffic fact table.
INDEX_QUERIES = {"current KPIs per segment", "congestion hotspots"}


def explain(query: str) -> str:
    return db.run_sql(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)\n{query}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assert-index", action="store_true")
    args = parser.parse_args(argv)

    db.load_env()
    db.wait_ready()

    failures: list[str] = []
    for label, query in QUERIES:
        plan = explain(query)
        print(f"=== {label} ===")
        print(plan.strip())
        print()
        if args.assert_index and label in INDEX_QUERIES:
            if "Seq Scan on fact_trafic_5min" in plan:
                failures.append(f"{label}: sequential scan on dwh.fact_trafic_5min")
            if "idx_fact_trafic_time" not in plan:
                failures.append(f"{label}: idx_fact_trafic_time not used")

    if failures:
        for failure in failures:
            print(f"EXPLAIN CHECK FAILED: {failure}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
