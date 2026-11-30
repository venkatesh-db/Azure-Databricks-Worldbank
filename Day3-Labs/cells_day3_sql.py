"""Day 3 Module 1: Databricks SQL analytics (views, materialized view, parameters, dashboard, alert, sharing).

Cell kinds: md, py, sql (also tested locally on open-source Spark), pydbx / sqldbx (need a Databricks workspace).
"""

CONFIG = '''CATALOG = "dbw_payflow_lab"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS bi COMMENT 'Day 3: views and materialized views behind dashboards'")
DASHBOARD_NAME = "PayFlow payment operations"
print("Using", CATALOG, "· schema bi")'''

VIEW_SQL = """CREATE OR REPLACE VIEW bi.v_transactions
COMMENT 'One row per payment attempt with readable names. Every dashboard dataset reads this view.'
AS SELECT f.txn_id,
       d.calendar_date                    AS txn_date,
       hour(f.txn_ts)                     AS txn_hour,
       f.txn_ts,
       b.bank_name,
       m.merchant_name,
       m.category,
       c.city,
       c.region,
       c.segment,
       f.payment_method,
       f.status,
       f.bank_code,
       f.amount,
       f.processing_seconds,
       r.refund_id IS NOT NULL            AS is_refunded,
       COALESCE(r.refund_amount, 0)       AS refund_amount
FROM gold.fact_transactions f
JOIN gold.dim_date     d ON f.date_sk     = d.date_sk
JOIN gold.dim_bank     b ON f.bank_sk     = b.bank_sk
JOIN gold.dim_merchant m ON f.merchant_sk = m.merchant_sk
JOIN gold.dim_customer c ON f.customer_sk = c.customer_sk
LEFT JOIN gold.fact_refunds r ON f.txn_id = r.txn_id;

SELECT COUNT(*) AS rows_in_view,
       (SELECT COUNT(*) FROM gold.fact_transactions) AS rows_in_fact
FROM bi.v_transactions;"""

MV_SQL = """CREATE OR REPLACE MATERIALIZED VIEW bi.mv_daily_kpis
COMMENT 'Daily payment KPIs, stored and refreshed every day'
SCHEDULE EVERY 1 DAY
AS SELECT d.calendar_date                                                      AS txn_date,
          COUNT(*)                                                             AS txns,
          ROUND(SUM(CASE WHEN f.status = 'SUCCESS' THEN f.amount END), 2)      AS success_value,
          ROUND(100.0 * COUNT_IF(f.status = 'SUCCESS') / COUNT(*), 2)          AS success_rate_pct,
          ROUND(100.0 * COUNT_IF(f.status = 'FAILED') / COUNT(*), 2)           AS failure_rate_pct,
          COUNT(r.refund_id)                                                   AS refunds,
          ROUND(100.0 * COUNT(r.refund_id) / COUNT_IF(f.status = 'SUCCESS'), 2) AS refund_pct,
          approx_percentile(f.processing_seconds, 0.95)                        AS p95_seconds
FROM gold.fact_transactions f
JOIN gold.dim_date d ON f.date_sk = d.date_sk
LEFT JOIN gold.fact_refunds r ON f.txn_id = r.txn_id
GROUP BY d.calendar_date;

SELECT * FROM bi.mv_daily_kpis ORDER BY txn_date;"""

MV_OPS_SQL = """-- Refresh on demand (for example after a backfill), then look at how it is stored and scheduled
REFRESH MATERIALIZED VIEW bi.mv_daily_kpis;
DESCRIBE EXTENDED bi.mv_daily_kpis;"""

# The eight dashboard datasets from the syllabus. Each is tested locally.
DATASETS = [
    ("Total transaction value", "Counter", """SELECT ROUND(SUM(amount), 2) AS total_success_value_inr
FROM bi.v_transactions
WHERE status = 'SUCCESS';"""),
    ("Transaction volume", "Counter", """SELECT COUNT(*) AS transactions
FROM bi.v_transactions;"""),
    ("Success and failure rates", "Pie or two counters", """SELECT status,
       COUNT(*)                                            AS transactions,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)  AS pct_of_all
FROM bi.v_transactions
GROUP BY status
ORDER BY transactions DESC;"""),
    ("Bank-wise performance", "Bar: bank_name × failure_rate_pct", """SELECT bank_name,
       COUNT(*)                                                    AS transactions,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2)    AS failure_rate_pct,
       approx_percentile(processing_seconds, 0.95)                 AS p95_seconds
FROM bi.v_transactions
GROUP BY bank_name
ORDER BY failure_rate_pct DESC;"""),
    ("Merchant performance", "Table, top 10", """SELECT merchant_name,
       category,
       COUNT(*)                                                       AS transactions,
       ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount END), 2)    AS success_value_inr,
       ROUND(100.0 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2)      AS success_rate_pct
FROM bi.v_transactions
GROUP BY merchant_name, category
ORDER BY success_value_inr DESC
LIMIT 10;"""),
    ("Refund trend", "Line: txn_date × refund_pct", """SELECT txn_date, refunds, refund_pct
FROM bi.mv_daily_kpis
ORDER BY txn_date;"""),
    ("P95 processing time", "Line: txn_date × p95_seconds", """SELECT txn_date, p95_seconds
FROM bi.mv_daily_kpis
ORDER BY txn_date;"""),
    ("Hourly transaction pattern", "Bar: txn_hour × transactions", """SELECT txn_hour,
       COUNT(*)                                                  AS transactions,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2)  AS failure_rate_pct
FROM bi.v_transactions
GROUP BY txn_hour
ORDER BY txn_hour;"""),
]

PARAM_SQL = """SELECT txn_date,
       COUNT(*)                                                   AS transactions,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2)   AS failure_rate_pct
FROM bi.v_transactions
WHERE (:bank_name = 'All' OR bank_name = :bank_name)
  AND txn_date BETWEEN :from_date AND :to_date
GROUP BY txn_date
ORDER BY txn_date"""

PARAM_PY = '''# The same query a dashboard filter runs. :bank_name, :from_date and :to_date are named parameter markers.
PARAM_SQL = """__PARAM__"""
for bank in ["All", "SBI"]:
    print("bank_name =", bank)
    display(spark.sql(PARAM_SQL, args={"bank_name": bank, "from_date": "2026-11-01", "to_date": "2026-11-07"}))'''

ALERT_SQL = """-- Alert query: the worst bank on the latest day. Alerts cannot use parameters, so the values are fixed.
SELECT bank_name,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2) AS failure_rate_pct,
       COUNT(*)                                                 AS transactions
FROM bi.v_transactions
WHERE txn_date = (SELECT MAX(txn_date) FROM bi.v_transactions)
GROUP BY bank_name
ORDER BY failure_rate_pct DESC
LIMIT 1;"""

RECONCILE_SQL = """-- The dashboard must agree with the Gold tables built on Day 2
SELECT
  (SELECT ROUND(SUM(amount), 2) FROM bi.v_transactions WHERE status = 'SUCCESS')   AS dashboard_success_value,
  (SELECT ROUND(SUM(success_value), 2) FROM gold.gold_daily_payment_metrics)       AS gold_success_value,
  (SELECT COUNT(*) FROM bi.v_transactions)                                         AS dashboard_txns,
  (SELECT SUM(txns) FROM gold.gold_daily_payment_metrics)                          AS gold_txns,
  (SELECT ROUND(SUM(success_value), 2) FROM bi.mv_daily_kpis)                      AS mv_success_value;"""

WAREHOUSE_PY = '''# Find the SQL warehouse used by the dashboard, the alert and Power BI (Module 2).
# Day 3 used wh-payflow-lab: serverless, 2X-Small, auto stop after 10 minutes.
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
warehouses = list(w.warehouses.list())
for x in warehouses:
    print(f"{x.name:24s} id={x.id}  type={x.warehouse_type}  serverless={x.enable_serverless_compute}  state={x.state}")
wh = next((x for x in warehouses if x.name == "wh-payflow-lab"), warehouses[0] if warehouses else None)
if wh is None:
    print("No SQL warehouse yet. Create one: SQL Warehouses → Create SQL warehouse → Serverless, 2X-Small, auto stop 10 min.")
else:
    WH_ID = wh.id
    odbc = getattr(wh, "odbc_params", None)
    host = getattr(odbc, "hostname", None) or w.config.host.replace("https://", "")
    path = getattr(odbc, "path", None) or f"/sql/1.0/warehouses/{wh.id}"
    print("\\nUsing:", wh.name, "| Server hostname:", host, "| HTTP path:", path)'''

FIND_DASH_PY = '''# After you publish the dashboard, confirm it exists. Module 3 refreshes it from the job.
dash = next((d for d in w.lakeview.list() if d.display_name == DASHBOARD_NAME), None)
if dash:
    DASHBOARD_ID = dash.dashboard_id
    print("Found:", dash.display_name, "| id:", dash.dashboard_id, "| path:", dash.path)
else:
    print(f"No dashboard called '{DASHBOARD_NAME}' yet. Build it with the steps above, then run this cell again.")'''


def _dataset_cells():
    cells = []
    for i, (title, viz, sql) in enumerate(DATASETS, 1):
        cells.append(("md", f"**Dataset {i} · {title}** · widget: {viz}"))
        cells.append(("sql", sql))
    return cells


NB01 = [
("md", """# Day 3 · 01 · Databricks SQL analytics: views, a materialized view, parameters, a dashboard and an alert
**Syllabus Module 1.** Topics: SQL warehouses, query editor, views and materialized views, parameters, alerts, dashboards, sharing.
**Hands-on:** a payment-operations dashboard showing total value, volume, success and failure rates, bank-wise performance,
merchant performance, refund trend, P95 processing time and the hourly pattern.
**Outcome:** an interactive Databricks SQL dashboard, an alert on bank failures, and numbers that reconcile with Gold.

**Before you start:** the Day 2 Gold tables exist (`gold.fact_transactions`, the dimensions, `gold.gold_daily_payment_metrics`),
and a SQL warehouse is running. Materialized views need Unity Catalog and serverless compute or a pro/serverless SQL warehouse:
run this notebook on **serverless**, or paste the SQL cells into the **SQL editor**."""),
("py", CONFIG),
("pydbx", WAREHOUSE_PY),
("md", """## 1. A view: one place for the joins
Dashboards should not repeat the same five joins in every tile. A **view** stores the query, not the data:
every dataset below reads `bi.v_transactions`, so a fix in one place fixes every tile."""),
("sql", VIEW_SQL),
("md", """## 2. A materialized view: store the expensive aggregate
A **materialized view** stores its result and refreshes it, here once a day (`SCHEDULE EVERY 1 DAY`).
Dashboards read the stored rows instead of re-aggregating 20,000 facts on every click.
| | View | Materialized view |
|---|---|---|
| Stores data | No | Yes |
| Always current | Yes | As of the last refresh |
| Good for | Joins and renames | Heavy aggregates read often |"""),
("sql", MV_SQL),
("sqldbx", MV_OPS_SQL),
("md", "## 3. The eight dashboard datasets\nRun each one here first. Then paste it into the dashboard's **Data** tab, so you know every tile's number before it is a chart."),
*_dataset_cells(),
("md", """## 4. Parameters
A named parameter marker starts with a colon: `:bank_name`. In the **SQL editor** each marker becomes an input box;
in a **dashboard** dataset it becomes a parameter you connect to a filter widget. Here we pass values from Python."""),
("py", PARAM_PY.replace("__PARAM__", PARAM_SQL)),
("md", """## 5. Build the dashboard (click by click)
1. **New → Dashboard**. Rename it to **PayFlow payment operations**.
2. **Data** tab → **Create from SQL**. Paste dataset 1 and rename the dataset to *Total value*. Repeat for datasets 2 to 8,
   and add the parameter query from section 4 as *Daily failures by bank* (declare `bank_name` with default `All`,
   `from_date` 2026-11-01, `to_date` 2026-11-14).
3. **Canvas** → **Add a visualization** for each dataset. Use the widget named under each dataset above:
   counters for value and volume; a bar chart of `bank_name` by `failure_rate_pct`; a table of merchants;
   lines of `refund_pct` and `p95_seconds` by `txn_date`; a bar chart of `transactions` by `txn_hour`.
4. **Add a filter** → *Single value*, field `bank_name`, connect it to the `bank_name` parameter. Add a *Date range* filter for the two dates.
5. Pick the warehouse (top right) → **Publish**. Choose **Don't embed credentials** for this lab, so Unity Catalog checks
   each viewer's own permissions on the Gold tables. *Embed credentials* (the default) would let every viewer see the data
   with your permissions instead, which is convenient for a wide audience but bypasses their own access rules.
6. **Share** → add the group `payflow_analysts` with *Can run*. **Schedule** → daily 07:00 Asia/Kolkata → add yourself as a subscriber.

Check: change the bank filter to **SBI**. The failure-rate line should jump (SBI fails most often in this data)."""),
("pydbx", FIND_DASH_PY),
("md", """## 6. An alert: be told when a bank starts failing
1. Open **SQL editor**, paste the query below, **Save** it as *Worst bank failure rate*.
2. **Alerts → Create alert**. Query: *Worst bank failure rate*. Condition: `failure_rate_pct` **>** `15`.
3. Schedule: every 1 hour. Notify: yourself (and a team destination if your admin has set one up).
4. **Save**, then **Run now**. The status should be **TRIGGERED**: on the latest day the worst bank is far above 15%.
5. Change the threshold to 40, run again: **OK**. Put it back to 15.

Alerts cannot use parameters, which is why this query has fixed values. In Module 3 the same alert can run as a job task."""),
("sql", ALERT_SQL),
("md", "## 7. Reconcile before anyone sees the dashboard\nThe dashboard, the materialized view and the Day 2 Gold table must give the same totals."),
("sql", RECONCILE_SQL),
("md", """## 8. Sharing analytics results: which way, when
| Need | Use |
|---|---|
| Colleagues explore it | Share the published dashboard with a group |
| Managers get it daily | Dashboard schedule with subscribers (email snapshot) |
| Someone wants raw numbers | Download the dataset as CSV from the widget menu |
| Business users in Power BI | Module 2: Power BI on the same SQL warehouse |

**Evidence to capture:** the published dashboard, the SBI filter, the alert in TRIGGERED state, and the reconcile row."""),
]

NOTEBOOKS = {"d3_01_sql_analytics": NB01}
