# Day 3 labs: BI analytics, orchestration and production

Run in this order. Import each `.ipynb` from `notebooks/` into your Databricks home folder.

| # | Notebook | Syllabus | Needs first | Status |
|---|---|---|---|---|
| 1 | `d3_01_sql_analytics` | Module 1: SQL warehouses, views, materialized view, parameters, 8-tile dashboard, alert, sharing | Day 2 Gold tables, a SQL warehouse | New. SQL tested locally; dashboard, alert and `REFRESH` are click steps not yet run |
| 2 | `d3_02_power_bi` | Module 2: connect, Import vs DirectQuery, model, DAX, drill-down, validate totals, refresh, security | Notebook 1's warehouse, Power BI Desktop (Windows) | New. Validation SQL tested locally; Power BI steps not yet run |
| 3 | `d3_jobs_and_monitoring` | Modules 3-4: 10-task workflow, If/else, schedule, notifications, failure, repair, consistency, run history | Day 1-2 notebooks in your home folder | **Proven on the workspace on 26 Nov 2026** (see Day3-Evidence) |
| 3b | `d3_03b_production_settings` | Modules 3-4 gaps: job parameters, retry policies, timeouts, duration health rule, cost tags, dashboard refresh task, parameter-driven else branch, cost by tag | Notebook 3 (its job), notebook 1's dashboard | New. Not yet run |
| 4 | `d3_04_capstone` | Final capstone: the 12 steps and the success-criteria scorecard | Everything above, Day 2 pipeline | New. Batch data and Gold/reconcile/insight SQL tested locally; workspace steps not yet run |

## What "tested locally" means
`build_and_test_day3.py test` rebuilds a copy of the Day 2 Gold model as plain Spark views (same columns,
same failure rate per bank) and runs every SQL cell that does not need Databricks: 20 cells, 0 failures.
Results checked: the dashboard, the materialized view and Gold agree (20,000 transactions, ₹6,00,70,024);
the alert query returns SBI at 24.19%, so a 15% threshold triggers; exact and approximate P95 match;
the capstone Gold KPIs reconcile with Silver (11 rows, ₹16,195).

Not tested locally: anything using the Databricks SDK, `dbutils`, `REFRESH MATERIALIZED VIEW`, Lakeflow, the dashboard and
alert UI, and Power BI. These follow the Databricks documentation checked on 29 Nov 2026 but need the workspace to prove.

## Rebuild
```
/Library/Frameworks/Python.framework/Versions/3.10/bin/python3 build_and_test_day3.py test
```
Source of each notebook: `cells_day3_sql.py`, `cells_day3_bi.py`, `cells_day3_ops.py`, `cells_day3_capstone.py`
(`cells_day3.py` is the source of the proven notebook 3 and is not rebuilt by this script).

## Cost notes
- The SQL warehouse bills while running: keep auto stop at 10 minutes.
- The job schedule stays **paused**; notebook 3b and the capstone trigger runs by hand.
- Materialized view `bi.mv_daily_kpis` refreshes once a day; drop it after the course: `DROP MATERIALIZED VIEW bi.mv_daily_kpis`.
