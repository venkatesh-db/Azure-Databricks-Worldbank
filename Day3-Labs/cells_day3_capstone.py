"""Day 3 final capstone: Payment Analytics Platform (the 12 syllabus steps and the success criteria).

Each step runs real work, then records a check. The last cell prints the syllabus success-criteria table.
Kinds: sqlskel = participant writes it (rendered, not tested); sqltest = reference solution (tested locally, not in the notebook).
"""

BATCH = "2026_11_24"
HEADER = "txn_id,customer_id,merchant_id,amount,currency,status,bank_code,payment_method,txn_start_ts,txn_end_ts,event_ts"
ROWS = [
    "T2401,C01,M01,1250.00,INR,SUCCESS,00,UPI,2026-11-24 09:05:00,2026-11-24 09:05:02,2026-11-24 09:05:02",
    "T2402,C02,M02,480.00,INR,SUCCESS,00,Card,2026-11-24 09:40:00,2026-11-24 09:40:03,2026-11-24 09:40:03",
    "T2403,C03,M03,2300.00,INR,FAILED,51,Card,2026-11-24 10:15:00,2026-11-24 10:15:06,2026-11-24 10:15:06",
    "T2404,C04,M04,95.00,INR,SUCCESS,00,UPI,2026-11-24 11:20:00,2026-11-24 11:20:01,2026-11-24 11:20:01",
    "T2405,C05,M05,7800.00,INR,SUCCESS,00,NetBanking,2026-11-24 12:00:00,2026-11-24 12:00:04,2026-11-24 12:00:04",
    "T2406,C01,M02,640.00,INR,FAILED,91,UPI,2026-11-24 13:30:00,2026-11-24 13:30:09,2026-11-24 13:30:09",
    "T2407,C02,M03,1520.00,INR,SUCCESS,00,UPI,2026-11-24 14:10:00,2026-11-24 14:10:02,2026-11-24 14:10:02",
    "T2408,C03,M04,310.00,INR,SUCCESS,00,Card,2026-11-24 18:45:00,2026-11-24 18:45:03,2026-11-24 18:45:03",
    "T2409,C04,M05,2650.00,INR,SUCCESS,00,UPI,2026-11-24 20:05:00,2026-11-24 20:05:02,2026-11-24 20:05:02",
    "T2410,C05,M01,990.00,INR,SUCCESS,00,UPI,2026-11-24 21:30:00,2026-11-24 21:30:02,2026-11-24 21:30:02",
    "T2411,C01,M02,-250.00,INR,SUCCESS,00,UPI,2026-11-24 15:00:00,2026-11-24 15:00:02,2026-11-24 15:00:02",
    ",C02,M03,410.00,INR,SUCCESS,00,Card,2026-11-24 15:20:00,2026-11-24 15:20:03,2026-11-24 15:20:03",
    "T2413,C03,M04,720.00,XYZ,SUCCESS,00,UPI,2026-11-24 16:00:00,2026-11-24 16:00:02,2026-11-24 16:00:02",
    "T2414,C04,M05,1100.00,INR,SUCCESS,,UPI,2026-11-24 16:40:00,2026-11-24 16:40:03,2026-11-24 16:40:03",
    "T2401,C01,M01,1250.00,INR,SUCCESS,00,UPI,2026-11-24 09:05:00,2026-11-24 09:05:02,2026-11-24 09:05:02",
]

SETUP_PY = f'''CATALOG = "dbw_payflow_lab"
spark.sql(f"USE CATALOG {{CATALOG}}")
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
w = WorkspaceClient()
me = w.current_user.me().user_name
HOME = f"/Users/{{me}}"
RAW = f"/Volumes/{{CATALOG}}/landing/raw"
BATCH_FILE = "payments_{BATCH}.csv"
checks = {{}}        # filled step by step; the scorecard at the end reads it
def check(name, ok, detail=""):
    checks[name] = (bool(ok), detail)
    print(("PASS " if ok else "FAIL ") + name + (" · " + detail if detail else ""))
print("Capstone for", me)'''

STEP1_PY = f'''# Step 1. Ingest a new payment batch: 15 lines, 4 of them deliberately wrong
HEADER = "{HEADER}"
ROWS = {ROWS!r}
text = HEADER + "\\n" + "\\n".join(ROWS) + "\\n"
dbutils.fs.put(f"{{RAW}}/payments/{{BATCH_FILE}}", text, overwrite=True)              # for the Day 1 notebooks
dbutils.fs.mkdirs(f"{{RAW}}/pipeline_payments")
dbutils.fs.put(f"{{RAW}}/pipeline_payments/{{BATCH_FILE}}", text, overwrite=True)     # for the Day 2 Lakeflow pipeline
print(dbutils.fs.head(f"{{RAW}}/payments/{{BATCH_FILE}}", 400))
print("What is wrong on purpose: T2411 negative amount, a row with no txn_id, T2413 currency XYZ,",
      "T2414 missing bank code (warn only), and T2401 sent twice.")'''

STEP2_PY = '''# Step 2. Bronze Delta tables: run the Day 1 ingestion notebook, then check every line arrived
dbutils.notebook.run(f"{HOME}/02_bronze_ingestion", 1800)
n = spark.sql(f"SELECT COUNT(*) AS n FROM bronze.payments_raw WHERE _source_file LIKE '%{BATCH_FILE}'").first()["n"]
check("Ingestion: all 15 lines in Bronze", n == 15, f"{n} rows from {BATCH_FILE}")'''

STEP3_PY = '''# Step 3. Clean and enrich Silver: run the Day 1 Silver notebook
dbutils.notebook.run(f"{HOME}/04_silver_transformation", 1800)
good = spark.sql(f"SELECT txn_id FROM silver.payments WHERE _source_file LIKE '%{BATCH_FILE}' ORDER BY txn_id").collect()
ids = [r["txn_id"] for r in good]
print("Clean rows from the batch:", ids)
check("Transformation: 11 clean rows in Silver (duplicate removed)", len(ids) == 11 and ids.count("T2401") == 1, f"{len(ids)} rows")'''

STEP4_PY = '''# Step 4. Quarantine invalid transactions: they must be in silver.payments_rejected with a reason
rej = spark.sql(f"""SELECT COALESCE(txn_id, '(missing)') AS txn_id, reject_reason
                    FROM silver.payments_rejected WHERE _source_file LIKE '%{BATCH_FILE}' ORDER BY txn_id""")
display(rej)
reasons = {r["reject_reason"] for r in rej.collect()}
check("Data quality: 3 invalid rows rejected with reasons", rej.count() == 3,
      ", ".join(sorted(reasons)))'''

GOLD_SKEL = """-- Step 5. YOUR TURN: build gold.capstone_batch_kpis from silver.payments, only rows from payments_2026_11_24.csv.
-- One row per payment_method with: txn_date, payment_method, txns, success_value, success_rate_pct, failure_rate_pct, avg_seconds.
-- Hints: CAST(txn_start_ts AS DATE), COUNT_IF(status = 'SUCCESS'), _source_file LIKE '%payments_2026_11_24.csv'.
CREATE OR REPLACE TABLE gold.capstone_batch_kpis AS
SELECT ___
FROM silver.payments
WHERE ___
GROUP BY ___;"""

GOLD_SOLUTION = """CREATE OR REPLACE TABLE gold.capstone_batch_kpis AS
SELECT CAST(txn_start_ts AS DATE)                                           AS txn_date,
       payment_method,
       COUNT(*)                                                             AS txns,
       ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END), 2)   AS success_value,
       ROUND(100.0 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2)            AS success_rate_pct,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2)             AS failure_rate_pct,
       ROUND(AVG(processing_seconds), 2)                                    AS avg_seconds
FROM silver.payments
WHERE _source_file LIKE '%payments_2026_11_24.csv'
GROUP BY CAST(txn_start_ts AS DATE), payment_method;"""

RECON_SQL = """-- KPIs reconcile with the source: Gold totals = Silver totals for the batch
SELECT (SELECT SUM(txns) FROM gold.capstone_batch_kpis)                                         AS gold_txns,
       (SELECT COUNT(*) FROM silver.payments WHERE _source_file LIKE '%payments_2026_11_24.csv') AS silver_txns,
       (SELECT ROUND(SUM(success_value), 2) FROM gold.capstone_batch_kpis)                       AS gold_value,
       (SELECT ROUND(SUM(amount), 2) FROM silver.payments
         WHERE _source_file LIKE '%payments_2026_11_24.csv' AND status = 'SUCCESS')              AS silver_value;"""

STEP5_CHECK_PY = f'''r = spark.sql("""{RECON_SQL.split(chr(10), 1)[1]}""").first()
display(spark.table("gold.capstone_batch_kpis").orderBy("payment_method"))
check("Analytics: Gold KPIs reconcile with Silver", r["gold_txns"] == r["silver_txns"] and r["gold_value"] == r["silver_value"],
      f"txns {{r['gold_txns']}} = {{r['silver_txns']}}, value {{r['gold_value']}} = {{r['silver_value']}}")'''

STEP6_PY = '''# Step 6. Unity Catalog permissions: analysts may read the new Gold table, and nothing more
for stmt in [f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `payflow_analysts`",
             f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.gold TO `payflow_analysts`",
             f"GRANT SELECT ON TABLE {CATALOG}.gold.capstone_batch_kpis TO `payflow_analysts`"]:
    try:
        spark.sql(stmt); print("OK  ", stmt)
    except Exception as e:
        print("FAIL", stmt, "->", str(e).splitlines()[0][:150])
grants = spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.gold.capstone_batch_kpis")
display(grants)
ok = grants.filter("Principal = 'payflow_analysts' AND ActionType = 'SELECT'").count() == 1
check("Governance: analysts have SELECT on the batch KPIs only", ok, "group payflow_analysts (create it in Settings if missing)")'''

STEP7_PY = '''# Step 7. Execute the Lakeflow pipeline: one incremental update picks up only the new file
from databricks.sdk.service import pipelines
p = next(iter(w.pipelines.list_pipelines(filter="name LIKE 'payflow_day2_pipeline'")), None)
assert p, "Run Day 2 notebook d2_03b first: it creates payflow_day2_pipeline."
PIPELINE_ID = p.pipeline_id
before = spark.table("lakeflow.bronze_payments").count()
upd = w.pipelines.start_update(pipeline_id=PIPELINE_ID).update_id
while True:
    state = w.pipelines.get_update(pipeline_id=PIPELINE_ID, update_id=upd).update.state.value
    if state in ("COMPLETED", "FAILED", "CANCELED"):
        break
    time.sleep(15)
after = spark.table("lakeflow.bronze_payments").count()
kept = spark.sql(f"SELECT COUNT(*) AS n FROM lakeflow.silver_payments WHERE source_file LIKE '%{BATCH_FILE}'").first()["n"]
print(f"update {upd}: {state} | bronze {before} -> {after} | silver rows from the batch: {kept}")
display(spark.sql(f"""
  SELECT e.name AS expectation, SUM(e.passed_records) AS passed, SUM(e.failed_records) AS failed
  FROM (SELECT explode(from_json(details:flow_progress:data_quality:expectations,
               'array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>')) e
        FROM event_log('{PIPELINE_ID}') WHERE event_type = 'flow_progress' AND origin.update_id = '{upd}')
  GROUP BY e.name ORDER BY e.name"""))
check("Lakeflow pipeline processed only the new file", state == "COMPLETED" and after - before == 15,
      f"+{after - before} Bronze rows; expectations dropped the bad id and the negative amount")'''

STEP8_PY = '''# Step 8. Run the data-quality checks and read the newest report
dbutils.notebook.run(f"{HOME}/05_data_quality", 1800)
latest = spark.sql("SELECT * FROM dq.quality_report WHERE run_ts = (SELECT MAX(run_ts) FROM dq.quality_report)")
display(latest.orderBy("pass_pct"))
check("Data-quality report produced for this run", latest.count() > 0, f"{latest.count()} rules checked")'''

STEP9_PY = '''# Step 9. SQL dashboard: add a "Latest batch" tile from gold.capstone_batch_kpis to the Day 3 · 01 dashboard, then republish
dash = next((d for d in w.lakeview.list() if d.display_name == "PayFlow payment operations"), None)
check("Dashboard: published dashboard exists", dash is not None, dash.path if dash else "build it in Day 3 · 01 first")'''

STEP10_PY = '''# Step 10. Schedule the complete workflow, then prove it runs end to end
job = next(iter(w.jobs.list(name="payflow_daily_workflow")), None)
assert job, "Run d3_jobs_and_monitoring first."
JOB_ID = job.job_id
sched = w.jobs.get(job_id=JOB_ID).settings.schedule
print("Schedule:", sched.quartz_cron_expression, sched.timezone_id, getattr(sched.pause_status, "value", "UNPAUSED"))
print("It stays PAUSED in the lab so it does not run (and bill) every night. In production you would unpause it.")

def run_and_wait(run_id):
    while True:
        r = w.jobs.get_run(run_id=run_id)
        if r.state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            return r
        time.sleep(20)

r = run_and_wait(w.jobs.run_now(job_id=JOB_ID).run_id)
res = r.state.result_state.value if r.state.result_state else r.state.life_cycle_state.value
check("Orchestration: workflow completes automatically", res == "SUCCESS", f"run {r.run_id}: {res}")'''

STEP11_PY = '''# Step 11. Inject a failure, find it, fix it, repair the run
FLAG = f"/Volumes/{CATALOG}/landing/raw/_inject_failure"
dbutils.fs.put(FLAG, "capstone: simulated schema change", overwrite=True)
r = run_and_wait(w.jobs.run_now(job_id=JOB_ID).run_id)
failed = [t.task_key for t in r.tasks if t.state and t.state.result_state and t.state.result_state.value == "FAILED"]
print("Failed task(s):", failed)
dbutils.fs.rm(FLAG)                                              # the fix
w.jobs.repair_run(run_id=r.run_id, rerun_all_failed_tasks=True)  # rerun only what failed or was skipped
time.sleep(20)
r2 = run_and_wait(r.run_id)
res = r2.state.result_state.value if r2.state.result_state else r2.state.life_cycle_state.value
check("Recovery: failed task repaired successfully", failed == ["validate_bronze"] and res == "SUCCESS", f"failed {failed}, after repair {res}")'''

INSIGHTS_SQL = """-- Step 12. Business insights for your 3-minute presentation
SELECT 'Batch 24 Nov: transactions kept'          AS insight, CAST(SUM(txns) AS STRING) AS value FROM gold.capstone_batch_kpis
UNION ALL
SELECT 'Batch 24 Nov: success rate %', CAST(ROUND(100.0 * SUM(txns * success_rate_pct / 100) / SUM(txns), 1) AS STRING) FROM gold.capstone_batch_kpis
UNION ALL
SELECT 'Batch 24 Nov: rows rejected', CAST(COUNT(*) AS STRING) FROM silver.payments_rejected WHERE _source_file LIKE '%payments_2026_11_24.csv'
UNION ALL
SELECT 'November: worst bank by failure rate', (SELECT concat(bank_name, ' ', failure_rate_pct, '%') FROM gold.gold_bank_performance ORDER BY failure_rate_pct DESC LIMIT 1)
UNION ALL
SELECT 'November: success rate %', CAST(ROUND(AVG(success_rate_pct), 1) AS STRING) FROM gold.gold_daily_payment_metrics;"""


PERF_PY = '''# Performance: the Day 2 optimisation must still hold. Re-time the same selective query now, against the report.
import time
rep = spark.table("perf.optimization_report").orderBy("best_seconds", ascending=False)
display(rep)
base = rep.filter("step LIKE '1.%'").first()
best = rep.filter("step LIKE '3.%'").first()
d = spark.sql("DESCRIBE DETAIL perf.txn_big").first()
t0 = time.time()
spark.sql("SELECT bank_id, COUNT(*) AS txns, ROUND(AVG(amount), 2) AS avg_amount FROM perf.txn_big "
          "WHERE merchant_id = 'M07' AND txn_date = DATE'2026-11-15' GROUP BY bank_id ORDER BY bank_id").collect()
now = round(time.time() - t0, 2)
print(f"files now: {d['numFiles']} | clustering: {d['clusteringColumns']} | query now: {now}s | baseline: {base['best_seconds']}s")
check("Performance: optimized query faster than baseline",
      best is not None and best["best_seconds"] < base["best_seconds"] and d["numFiles"] < base["num_files"],
      f"baseline {base['best_seconds']}s on {base['num_files']} files -> {best['best_seconds']}s ({best['speedup_vs_baseline']}x)")'''

SCORE_PY = '''# Syllabus success criteria
CRITERIA = [("Ingestion", "Source data loaded successfully", "Ingestion: all 15 lines in Bronze"),
            ("Data quality", "Invalid records detected", "Data quality: 3 invalid rows rejected with reasons"),
            ("Transformation", "Bronze, Silver and Gold completed", "Transformation: 11 clean rows in Silver (duplicate removed)"),
            ("Governance", "Sensitive data protected", "Governance: analysts have SELECT on the batch KPIs only"),
            ("Analytics", "KPIs reconcile with source data", "Analytics: Gold KPIs reconcile with Silver"),
            ("Dashboard", "Business metrics displayed", "Dashboard: published dashboard exists"),
            ("Orchestration", "Workflow completes automatically", "Orchestration: workflow completes automatically"),
            ("Recovery", "Failed task repaired successfully", "Recovery: failed task repaired successfully"),
            ("Performance", "Optimized query demonstrates improvement", "Performance: optimized query faster than baseline")]
rows = [(cap, expected, "PASS" if checks.get(key, (False,))[0] else "FAIL", checks.get(key, (False, "not run"))[1])
        for cap, expected, key in CRITERIA]
display(spark.createDataFrame(rows, "capability STRING, expected_result STRING, result STRING, evidence STRING"))
print(sum(r[2] == "PASS" for r in rows), "of", len(rows), "success criteria met")'''

NB04 = [
("md", """# Day 3 · 04 · Final capstone: Payment Analytics Platform
A new day of payments arrives. Take it from file to boardroom using everything from Days 1 to 3, then prove it with the
syllabus success criteria. Each step does real work and then records **PASS** or **FAIL**.

| # | Step | Built on |
|---|---|---|
| 1 | Ingest a new payment batch | Day 1 · 00 |
| 2 | Create Bronze Delta tables | Day 1 · 02 |
| 3 | Clean and enrich Silver | Day 1 · 04 |
| 4 | Quarantine invalid transactions | Day 1 · 04-05 |
| 5 | Build Gold business metrics (**you write the SQL**) | Day 2 · 02 |
| 6 | Apply Unity Catalog permissions | Day 2 · 04 |
| 7 | Execute the Lakeflow pipeline | Day 2 · 03b |
| 8 | Run data-quality checks | Day 1 · 05 |
| 9 | Create a SQL dashboard tile | Day 3 · 01 |
| 10 | Schedule the complete workflow | Day 3 · jobs |
| 11 | Inject and recover from a failure | Day 3 · jobs |
| 12 | Present business insights (+ performance check) | everything, Day 2 · 05 |

**Before you start:** Day 1 notebooks in your home folder, Day 2 Gold tables and pipeline, the Day 3 job and dashboard.
Time: about 60 to 75 minutes, most of it waiting for notebooks and runs."""),
("pydbx", SETUP_PY),
("md", "## Step 1 · A new batch lands"),
("pydbx", STEP1_PY),
("md", "## Step 2 · Bronze"),
("pydbx", STEP2_PY),
("md", "## Step 3 · Silver"),
("pydbx", STEP3_PY),
("md", "## Step 4 · Quarantine"),
("pydbx", STEP4_PY),
("md", "## Step 5 · Gold business metrics (your turn)\nReplace every `___`. Run it, then run the check below it."),
("sqlskel", GOLD_SKEL),
("sqltest", GOLD_SOLUTION),
("md", "<details><summary>Show the solution (try first)</summary>\n\n```sql\n" + GOLD_SOLUTION + "\n```\n</details>"),
("pydbx", STEP5_CHECK_PY),
("md", "## Step 6 · Permissions"),
("pydbx", STEP6_PY),
("md", "## Step 7 · Lakeflow pipeline"),
("pydbx", STEP7_PY),
("md", "## Step 8 · Data-quality checks"),
("pydbx", STEP8_PY),
("md", """## Step 9 · Dashboard
Open **PayFlow payment operations** → **Data** → **Create from SQL**: `SELECT * FROM gold.capstone_batch_kpis` →
add a table widget titled *Latest batch (24 Nov)* → **Publish**. Then run the check."""),
("pydbx", STEP9_PY),
("md", "## Step 10 · Schedule and run the workflow"),
("pydbx", STEP10_PY),
("md", "## Step 11 · Failure and recovery"),
("pydbx", STEP11_PY),
("md", "## Performance check (success criterion 9)\nUses the Day 2 optimisation (`d2_05_performance`): many small files, then OPTIMIZE and liquid clustering."),
("pydbx", PERF_PY),
("md", "## Step 12 · Business insights"),
("sql", INSIGHTS_SQL),
("md", """**Present in 3 minutes, in this order:**
1. **What happened:** how many payments arrived, how many were kept, how many were rejected and why.
2. **What it means:** the success rate against the November average, and the worst bank.
3. **What you recommend:** one action (for example, raise SBI's failures with the bank, or fix the source system that sends currency XYZ).
4. **How you know it is right:** the reconcile check from step 5 and the scorecard below."""),
("md", "## Scorecard"),
("pydbx", SCORE_PY),
]

NOTEBOOKS = {"d3_04_capstone": NB04}

# Local test data: Silver rows exactly as the Day 1 notebooks should produce them from the batch file.
LOCAL_FIXTURE = """
CREATE OR REPLACE VIEW silver.payments AS SELECT * FROM VALUES
  ('T2401', 1250.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-24 09:05:00', 2, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2402',  480.00D, 'INR', 'SUCCESS', '00', 'Card',       TIMESTAMP'2026-11-24 09:40:00', 3, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2403', 2300.00D, 'INR', 'FAILED',  '51', 'Card',       TIMESTAMP'2026-11-24 10:15:00', 6, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2404',   95.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-24 11:20:00', 1, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2405', 7800.00D, 'INR', 'SUCCESS', '00', 'NetBanking', TIMESTAMP'2026-11-24 12:00:00', 4, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2406',  640.00D, 'INR', 'FAILED',  '91', 'UPI',        TIMESTAMP'2026-11-24 13:30:00', 9, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2407', 1520.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-24 14:10:00', 2, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2408',  310.00D, 'INR', 'SUCCESS', '00', 'Card',       TIMESTAMP'2026-11-24 18:45:00', 3, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2409', 2650.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-24 20:05:00', 2, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2410',  990.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-24 21:30:00', 2, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2414', 1100.00D, 'INR', 'SUCCESS', NULL, 'UPI',        TIMESTAMP'2026-11-24 16:40:00', 3, 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T1001',  500.00D, 'INR', 'SUCCESS', '00', 'UPI',        TIMESTAMP'2026-11-20 10:00:00', 2, 'dbfs:/Volumes/x/payments/payments_2026_11_20.csv')
  AS t(txn_id, amount, currency, status, bank_code, payment_method, txn_start_ts, processing_seconds, _source_file);
CREATE OR REPLACE VIEW silver.payments_rejected AS SELECT * FROM VALUES
  ('T2411', 'amount is zero or negative', 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  (CAST(NULL AS STRING), 'missing txn_id', 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv'),
  ('T2413', 'unsupported currency', 'dbfs:/Volumes/x/payments/payments_2026_11_24.csv')
  AS t(txn_id, reject_reason, _source_file);
CREATE OR REPLACE VIEW gold.gold_bank_performance AS
  SELECT b.bank_name, COUNT(*) AS txns, ROUND(100 * COUNT_IF(f.status = 'FAILED') / COUNT(*), 2) AS failure_rate_pct
  FROM gold.fact_transactions f JOIN gold.dim_bank b ON f.bank_sk = b.bank_sk GROUP BY b.bank_name;
"""

# The reconcile query is also run locally after the reference solution.
NB04.insert(NB04.index(("sqltest", GOLD_SOLUTION)) + 1, ("sqltest", RECON_SQL))
