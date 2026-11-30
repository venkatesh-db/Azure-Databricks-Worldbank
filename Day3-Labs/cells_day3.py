"""Day 3 controller notebook: Lakeflow Jobs (Module 3) + monitoring, recovery, cost (Module 4)."""

TASK_VALIDATE = '''# Databricks notebook source
# Day 3 task: validate Bronze. Fails on purpose when the flag file exists (failure-injection lab).
spark.sql("USE CATALOG dbw_payflow_lab")
FLAG = "/Volumes/dbw_payflow_lab/landing/raw/_inject_failure"
try:
    dbutils.fs.ls(FLAG)
    flagged = True
except Exception:
    flagged = False
if flagged:
    raise Exception("VALIDATION FAILED: source schema changed (simulated). Fix the source, then Repair run.")
n = spark.table("bronze.payments_raw").count()
bad = spark.table("bronze.payments_raw").filter("_corrupt_record IS NOT NULL").count()
print(f"bronze.payments_raw: {n} rows, {bad} malformed")
assert n > 0, "Bronze is empty"
dbutils.jobs.taskValues.set(key="bronze_rows", value=n)
'''

TASK_GATE = '''# Databricks notebook source
# Day 3 task: quality gate. Publishes pass_pct for the If/else condition.
spark.sql("USE CATALOG dbw_payflow_lab")
checked = spark.sql("""SELECT checked_rows FROM dq.quality_report ORDER BY run_ts DESC LIMIT 1""").first()[0]
failed = spark.table("dq.payments_quarantine").count()
pass_pct = round(100.0 * (checked - failed) / checked, 1)
print(f"checked={checked} quarantined={failed} pass_pct={pass_pct}")
dbutils.jobs.taskValues.set(key="pass_pct", value=pass_pct)
'''

TASK_REFRESH = '''# Databricks notebook source
# Day 3 task: refresh the dashboard dataset (snapshot of Gold KPIs).
spark.sql("USE CATALOG dbw_payflow_lab")
spark.sql("CREATE SCHEMA IF NOT EXISTS ops")
spark.sql("""CREATE OR REPLACE TABLE ops.dashboard_snapshot AS
             SELECT current_timestamp() AS refreshed_at, * FROM gold.gold_daily_payment_metrics""")
print("ops.dashboard_snapshot refreshed:", spark.table("ops.dashboard_snapshot").count(), "rows")
'''

TASK_ALERT = '''# Databricks notebook source
# Day 3 task: quality below threshold -> do NOT refresh the dashboard, raise an alert record instead.
spark.sql("USE CATALOG dbw_payflow_lab")
spark.sql("CREATE SCHEMA IF NOT EXISTS ops")
spark.sql("CREATE TABLE IF NOT EXISTS ops.job_notifications (sent_at TIMESTAMP, kind STRING, message STRING)")
spark.sql("INSERT INTO ops.job_notifications VALUES (current_timestamp(), 'QUALITY_ALERT', 'Pass rate below threshold: dashboard not refreshed')")
print("Quality alert recorded")
'''

TASK_NOTIFY = '''# Databricks notebook source
# Day 3 task: final notification (runs whatever happened upstream: run_if = ALL_DONE).
spark.sql("USE CATALOG dbw_payflow_lab")
spark.sql("CREATE SCHEMA IF NOT EXISTS ops")
spark.sql("CREATE TABLE IF NOT EXISTS ops.job_notifications (sent_at TIMESTAMP, kind STRING, message STRING)")
spark.sql("INSERT INTO ops.job_notifications VALUES (current_timestamp(), 'RUN_SUMMARY', 'payflow_daily_workflow finished')")
print("Notification recorded in ops.job_notifications")
'''

NB = [
("md", """# Day 3 · Lakeflow Jobs, monitoring, recovery and cost
**Module 3 hands-on:** workflow Ingest → Validate Bronze → Build Silver → Build Gold → Quality checks → (If/else) Refresh dashboard → Send notification.
**Module 4 hands-on:** inject a failure, identify the failed task, repair and rerun, validate data consistency, review compute consumption, configure notifications.
Everything uses the Databricks SDK so it can be repeated. By hand: **Jobs & Pipelines → Create → Job**."""),
("py", '''CATALOG = "dbw_payflow_lab"
spark.sql(f"USE CATALOG {CATALOG}")
import base64, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs, workspace
w = WorkspaceClient()
me = w.current_user.me().user_name
HOME = f"/Users/{me}"
TASK_DIR = f"{HOME}/day3_tasks"
FLAG = f"/Volumes/{CATALOG}/landing/raw/_inject_failure"
print("user:", me)'''),
("md", "## 1. Small task notebooks used by the job"),
("py", '''TASKS_SRC = {"d3_validate_bronze": __VALIDATE__, "d3_quality_gate": __GATE__,
             "d3_refresh_dashboard": __REFRESH__, "d3_quarantine_alert": __ALERT__, "d3_send_notification": __NOTIFY__}
w.workspace.mkdirs(TASK_DIR)
for name, src in TASKS_SRC.items():
    w.workspace.import_(path=f"{TASK_DIR}/{name}", format=workspace.ImportFormat.SOURCE,
                        language=workspace.Language.PYTHON, overwrite=True,
                        content=base64.b64encode(src.encode()).decode())
    print("wrote", f"{TASK_DIR}/{name}")'''),
("md", "## 2. Create the job: tasks, dependencies, If/else condition, schedule, notifications"),
("py", '''NAME = "payflow_daily_workflow"
for j in w.jobs.list(name=NAME):
    w.jobs.delete(job_id=j.job_id)

def nb(key, path, deps=(), **kw):
    return jobs.Task(task_key=key, notebook_task=jobs.NotebookTask(notebook_path=path),
                     depends_on=[d if isinstance(d, jobs.TaskDependency) else jobs.TaskDependency(task_key=d) for d in deps], **kw)

tasks = [
    nb("ingest_bronze",    f"{HOME}/02_bronze_ingestion"),
    nb("validate_bronze",  f"{TASK_DIR}/d3_validate_bronze", ["ingest_bronze"]),
    nb("build_silver",     f"{HOME}/04_silver_transformation", ["validate_bronze"]),
    nb("build_gold",       f"{HOME}/d2_02_gold_model", ["build_silver"]),
    nb("quality_checks",   f"{HOME}/05_data_quality", ["build_gold"]),
    nb("quality_gate",     f"{TASK_DIR}/d3_quality_gate", ["quality_checks"]),
    jobs.Task(task_key="quality_ok", depends_on=[jobs.TaskDependency(task_key="quality_gate")],
              condition_task=jobs.ConditionTask(op=jobs.ConditionTaskOp.GREATER_THAN_OR_EQUAL,
                                                left="{{tasks.quality_gate.values.pass_pct}}", right="80")),
    nb("refresh_dashboard", f"{TASK_DIR}/d3_refresh_dashboard", [jobs.TaskDependency(task_key="quality_ok", outcome="true")]),
    nb("quarantine_alert",  f"{TASK_DIR}/d3_quarantine_alert",  [jobs.TaskDependency(task_key="quality_ok", outcome="false")]),
    nb("send_notification", f"{TASK_DIR}/d3_send_notification", ["refresh_dashboard", "quarantine_alert"],
       run_if=jobs.RunIf.ALL_DONE),
]
job = w.jobs.create(
    name=NAME, tasks=tasks, max_concurrent_runs=1,
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 2 * * ?", timezone_id="Asia/Kolkata",
                               pause_status=jobs.PauseStatus.PAUSED),
    email_notifications=jobs.JobEmailNotifications(on_failure=[me], on_success=[me]))
JOB_ID = job.job_id
print("Created job", JOB_ID, "- schedule 02:00 Asia/Kolkata (PAUSED for the lab), email on failure/success to", me)'''),
("py", '''def run_and_wait(label, run_id=None):
    if run_id is None:
        run_id = w.jobs.run_now(job_id=JOB_ID).run_id
    while True:
        r = w.jobs.get_run(run_id=run_id)
        if r.state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        time.sleep(20)
    res = r.state.result_state.value if r.state.result_state else r.state.life_cycle_state.value
    print(f"{label}: run {run_id} -> {res}")
    for t in sorted(r.tasks, key=lambda t: t.start_time or 0):
        st = t.state.result_state.value if t.state and t.state.result_state else (t.state.life_cycle_state.value if t.state else "?")
        print(f"   {t.task_key:20s} {st}")
    return run_id, res, r'''),
("md", "## 3. Run 1: the happy path"),
("py", '''try:
    dbutils.fs.rm(FLAG)
except Exception:
    pass
run1, res1, r1 = run_and_wait("Run 1 (normal)")'''),
("md", "## 4. Inject a failure, identify the failed task"),
("py", '''dbutils.fs.put(FLAG, "simulated schema change", overwrite=True)
run2, res2, r2 = run_and_wait("Run 2 (failure injected)")
failed = [t for t in r2.tasks if t.state and t.state.result_state and t.state.result_state.value == "FAILED"]
for t in failed:
    out = w.jobs.get_run_output(run_id=t.run_id)
    print(f"FAILED TASK: {t.task_key} -> {(out.error or '')[:200]}")'''),
("md", "## 5. Fix the cause, then Repair run (reruns only failed and skipped tasks)"),
("py", '''dbutils.fs.rm(FLAG)
w.jobs.repair_run(run_id=run2, rerun_all_failed_tasks=True)
time.sleep(20)
run2, res2b, r2b = run_and_wait("Run 2 after repair", run_id=run2)'''),
("md", "## 6. Validate data consistency after recovery"),
("py", '''checks = spark.sql("""
SELECT (SELECT COUNT(*) FROM bronze.payments_raw)                         AS bronze_rows,
       (SELECT COUNT(*) FROM silver.payments)                             AS silver_clean,
       (SELECT COUNT(*) FROM silver.payments_rejected)                    AS silver_rejected,
       (SELECT COUNT(*) FROM gold.fact_transactions)                      AS gold_facts,
       (SELECT COUNT(*) FROM silver.txn_history)                          AS history_rows,
       (SELECT COUNT(*) FROM ops.dashboard_snapshot)                      AS dashboard_rows""")
display(checks)
c = checks.first()
print("Gold facts = history rows:", c["gold_facts"] == c["history_rows"])'''),
("md", "## 7. Monitoring: run history, durations and notifications"),
("py", '''rows = []
for r in w.jobs.list_runs(job_id=JOB_ID, expand_tasks=False):
    rows.append((r.run_id, r.state.result_state.value if r.state.result_state else r.state.life_cycle_state.value,
                 round((r.end_time - r.start_time) / 1000) if r.end_time else None, r.attempt_number))
display(spark.createDataFrame(rows, "run_id LONG, result STRING, duration_seconds LONG, attempt INT"))
display(spark.table("ops.job_notifications").orderBy("sent_at"))'''),
("md", "## 8. Compute consumption (system tables)\nNeeds an admin grant on `system.billing`. If it is missing you will see the permission error, which is the expected result today."),
("py", '''try:
    display(spark.sql("""SELECT usage_date, sku_name, ROUND(SUM(usage_quantity), 3) AS dbus
                         FROM system.billing.usage
                         WHERE usage_date >= current_date() - INTERVAL 7 DAYS
                         GROUP BY usage_date, sku_name ORDER BY usage_date"""))
except Exception as e:
    print("No access to system.billing yet:", str(e).splitlines()[0][:200])
    print("Ask the account/metastore admin for USE CATALOG system + USE SCHEMA + SELECT on system.billing.")'''),
]

def notebook():
    out = []
    for kind, src in NB:
        if kind == "py":
            src = (src.replace("__VALIDATE__", repr(TASK_VALIDATE)).replace("__GATE__", repr(TASK_GATE))
                      .replace("__REFRESH__", repr(TASK_REFRESH)).replace("__ALERT__", repr(TASK_ALERT))
                      .replace("__NOTIFY__", repr(TASK_NOTIFY)))
        out.append((kind, src))
    return out
