"""Build the one-page overview (docs/overview.pdf, docs/overview.png) from the Databricks run
reports in outputs/databricks/reports/. Every Databricks number is read from those reports; the
original pipeline's reconciliation counts are quoted from marketdata-lakehouse's 2026-09-08 report.
"""

from __future__ import annotations

import json
from pathlib import Path

from _page import AQUA, BLUE, M, ORANGE, Page

ROOT = Path(__file__).resolve().parents[1]
REP = ROOT / "outputs" / "databricks" / "reports"
REPO_URL = "github.com/narasimhamungi/databricks-lakehouse"
# marketdata-lakehouse outputs/reconciliation_report_2026-09-08.txt (pandas pipeline)
ORIGINAL = {"compared": 63575, "flagged": 1262, "yfinance_only": 635830, "tiingo_only": 15361}
FINDINGS = [
    "max_retries: 0 is not at-most-once on serverless: auto-optimization retried a failed check anyway (2 attempts per "
    "failed run) until disable_auto_optimization was set on the gate tasks.",
    "Destroying a declarative pipeline does not free its tables: its materialized views stayed 'managed by' the deleted "
    "pipeline and blocked every new one.",
    "'Changed no rows' is not 'wrote nothing': a re-run still commits Delta versions (a no-op MERGE, re-applied comments) "
    "and logs itself in the ops tables.",
]


def task(rep: dict, name: str) -> dict:
    return next((t for t in rep["tasks"] if t["table_name"].endswith(name)),
                {"inserted": 0, "updated": 0, "note": None, "table_name": name})


def main() -> None:
    reps = [json.loads(f.read_text()) for f in REP.glob("dq_report_*.json")]
    reps.sort(key=lambda r: (r["run_date"] is None, r["run_date"] or ""))
    last = reps[-1]
    fact = json.loads(task(last, "fact_price_daily")["note"])
    gold_rows = sum(v["rows"] for v in fact.values())
    cons = next(json.loads(t["note"]) for r in reversed(reps) for t in r["tasks"]
                if t["table_name"].endswith("fact_price_daily_consensus") and t["note"])
    scd = next(json.loads(task(r, "dim_security")["note"]) for r in reps
               if r["run_date"] and json.loads(task(r, "dim_security")["note"] or "{}").get("closed"))
    reruns = [r for r in reps if r["run_date"] is None]
    rerun_changes = sum(t["inserted"] + t["updated"] for r in reruns for t in r["tasks"])
    gates_failed = sum(len(r["gates_failed"]) if isinstance(r["gates_failed"], list) else r["gates_failed"] for r in reps)

    p = Page("Equities lakehouse on Databricks",
             "The bronze/silver/gold pipeline from marketdata-lakehouse rebuilt on PySpark, Delta Lake, Databricks Workflows "
             "and Unity Catalog. It loads a verified market-data snapshot in daily drops, keeps every load idempotent with "
             "Delta MERGE, builds an SCD-2 security dimension, and checks its reconciliation against the original pipeline.")
    y = p.flow(["Daily drops of a\nverified snapshot", "Auto Loader into\nbronze Delta tables", "MERGE into silver:\nidempotent loads",
                "SCD-2 security\ndimension", "Quality rules in a\njob and a declarative\npipeline",
                "Gold facts and a\nreconciliation\nparity check"], p.y0)
    match = all(cons[k] == v for k, v in ORIGINAL.items())
    y = p.tiles([(f"{gold_rows:,}", "price rows in the gold fact\ntable after the last run"),
                 ("4 of 4" if match else "mismatch", "reconciliation counts equal to\nthe original pandas pipeline"),
                 (f"{rerun_changes}", f"rows changed across {len(reruns)} re-runs\nwith no new data"),
                 (f"{scd['new']} / {scd['closed']}", "securities opened / closed by\na real index change (SCD-2)")],
                y + 5)

    a1 = p.chart(M + 8, y + 13, 92, 42, "Rows inserted per run, by layer")
    labels = [r["run_date"] or "re-run" for r in reps]
    series = [("bronze yfinance", "yfinance_prices", BLUE), ("silver yfinance", "prices_yfinance", ORANGE),
              ("gold facts", "fact_price_daily", AQUA)]
    w = 0.26
    for k, (lab, tbl, colr) in enumerate(series):
        vals = [task(r, tbl)["inserted"] for r in reps]
        xs = [i + (k - 1) * w for i in range(len(reps))]
        a1.bar(xs, [max(v, 0) for v in vals], width=w, color=colr, label=lab)
        for x, v in zip(xs, vals):
            a1.text(x, max(v, 1) * 1.15, f"{v:,}" if v < 10000 else f"{v / 1000:,.0f}k", ha="center", fontsize=4.9,
                    rotation=90, va="bottom")
    a1.set_yscale("symlog", linthresh=100)
    a1.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}")
    a1.set_ylim(0, 2e7)
    a1.set_xticks(range(len(reps)), labels, fontsize=5.8)
    a1.set_ylabel("rows (log scale)", fontsize=6.2)
    a1.legend(fontsize=5.9, frameon=False, loc="upper right")

    p.heading("Reconciliation: Databricks port vs original pipeline", 118, y + 7, size=8)
    rows = [[k.replace("_", " "), f"{cons[k]:,}", f"{v:,}", "match" if cons[k] == v else "differs"] for k, v in ORIGINAL.items()]
    ty = p.table(118, y + 12, [("Count", 0, "l"), ("Databricks", 44, "r"), ("Original", 62, "r"), ("", 66, "l")], rows,
                 row_h=5, size=6.3)
    p.bullets([f"Quality gates failed across {len(reps)} runs: {gates_failed}."], ty + 3, width=60, size=6.6, bullet=False,
              x=118)
    y2 = y + 13 + 42 + 14

    p.heading("What running it on Databricks showed", M, y2, size=9.5)
    end = p.bullets(FINDINGS, y2 + 6.5, width=130, size=7.1)
    p.footer("Run on Databricks Free Edition (serverless) and locally on Spark 4 with Delta Lake; screenshots in "
             "docs/screenshots/. Job times are mostly serverless start-up and are not a performance claim. Built by "
             f"scripts/build_overview.py from outputs/databricks/reports/. {REPO_URL}", end)
    p.save(ROOT / "docs")


if __name__ == "__main__":
    main()
