# Claims ledger

Generated 2026-11-04. Tags: Demonstrated / Inferred / Assumed / Unsupported.

| Claim in README / CV bullets | Tag | Evidence |
|---|---|---|
| Rebuilt a pandas/Postgres equities pipeline on Databricks (PySpark, Delta Lake, Auto Loader, Unity Catalog, Workflows via Asset Bundles); reproduced the cross-vendor reconciliation exactly, matched local Spark table for table | Demonstrated | `outputs/databricks/` (parity figures 63,575/1,262/635,830/15,361; fact_price_daily 778,341; consensus 714,766), `docs/screenshots/` |
| SCD-2 security dimension with point-in-time fact keys; 6 opened / 6 closed / 497 unchanged, 0 orphaned facts | Demonstrated | `outputs/databricks/` SCD-2 run output |
| One DQ rule set applied in two engines (Workflows quarantine gate + Lakeflow pipeline expectations) flags the same bad vendor print | Demonstrated | `outputs/databricks/` (yfinance 699,775 rows/1 failure; Tiingo 78,978/0), `outputs/pipeline_expectations` |
| SHA-256 manifest gate stops bad drops with e-mail alerting | Demonstrated | `outputs/databricks/delta_evidence` (e-mail redacted), `docs/screenshots/failure_email.png` |
| Traced platform behaviour: serverless auto-optimization retrying a no-retry task (2→1 after fix), pipeline tables outliving a destroyed pipeline, predictive optimization compacting on its own | Demonstrated | `outputs/run_attempts`, `outputs/results.md` |
| 102 tests in GitHub Actions CI | Demonstrated | CI workflow, 5 green pushes |
| Azure (ADF, ADLS, Azure Databricks) | Unsupported — not built. README/CV must not imply Azure; the advert targets Azure but this repo runs on Databricks Free Edition (AWS us-east-2 metastore) | `docs/screenshots/catalog_docs_tags.png` (shows AWS metastore) |
| Scheduled/event-driven runs | Unsupported — jobs are run manually, no schedule or file-arrival trigger | — |

## Action
Check README doesn't imply Azure-native deployment (advert alignment is stated as a gap, not a claim) — if any line reads as "built on Azure Databricks," correct it to "Databricks (serverless); Azure integration is a planned Phase B, not built."
