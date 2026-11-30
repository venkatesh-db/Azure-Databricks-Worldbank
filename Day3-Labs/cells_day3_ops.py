"""Day 3 Modules 3-4, part 2: harden the job built by d3_jobs_and_monitoring.

Adds what that notebook did not cover: job parameters, retry policies and timeouts, a run-duration health rule,
cost tags, a real dashboard refresh task, a parameter-driven run of the else branch, and cost by tag.
"""

SETUP_PY = '''CATALOG = "dbw_payflow_lab"
spark.sql(f"USE CATALOG {CATALOG}")
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
w = WorkspaceClient()
me = w.current_user.me().user_name
NAME = "payflow_daily_workflow"
DASHBOARD_NAME = "PayFlow payment operations"
found = list(w.jobs.list(name=NAME))
assert found, "Run d3_jobs_and_monitoring first: it creates the job this notebook improves."
JOB_ID = found[0].job_id
settings = w.jobs.get(job_id=JOB_ID).settings
print("Job", JOB_ID, "has tasks:", [t.task_key for t in settings.tasks])'''

PARAMS_PY = '''# 1. Job parameters: values a run can override without editing the job
settings.parameters = [
    jobs.JobParameterDefinition(name="min_pass_pct", default="80"),
    jobs.JobParameterDefinition(name="run_label", default="nightly"),
]
# The If/else task now compares with the parameter instead of a hard-coded 80
for t in settings.tasks:
    if t.task_key == "quality_ok":
        t.condition_task.right = "{{job.parameters.min_pass_pct}}"
print("Parameters:", [(p.name, p.default) for p in settings.parameters])'''

RETRY_PY = '''# 2. Retries and timeouts, chosen task by task
TRANSIENT = {"ingest_bronze", "build_silver", "build_gold", "quality_checks"}   # can fail for temporary reasons
for t in settings.tasks:
    if t.task_key in TRANSIENT:
        t.max_retries = 2                    # two more attempts
        t.min_retry_interval_millis = 60_000 # wait a minute between attempts
        t.retry_on_timeout = True
        t.timeout_seconds = 1800             # a task stuck for 30 minutes is treated as failed
    elif t.task_key == "validate_bronze":
        t.max_retries = 0                    # a changed source schema will not fix itself: fail fast and page someone
        t.timeout_seconds = 600
for t in settings.tasks:
    print(f"{t.task_key:20s} retries={t.max_retries}  timeout={t.timeout_seconds}")'''

HEALTH_PY = '''# 3. Health rule: warn when a run takes longer than 15 minutes (normal runs take about 5)
settings.health = jobs.JobsHealthRules(rules=[
    jobs.JobsHealthRule(metric=jobs.JobsHealthMetric.RUN_DURATION_SECONDS,
                        op=jobs.JobsHealthOperator.GREATER_THAN, value=900)])
if settings.email_notifications is None:
    settings.email_notifications = jobs.JobEmailNotifications()
settings.email_notifications.on_failure = [me]
settings.email_notifications.on_duration_warning_threshold_exceeded = [me]
print("Health rule: duration > 900 s -> email", me)'''

TAGS_PY = '''# 4. Tags: every DBU this job uses is labelled in system.billing.usage (custom_tags)
settings.tags = {"team": "payments", "env": "training", "cost_center": "CC-4410"}
print("Tags:", settings.tags)'''

DASH_PY = '''# 5. Refresh the real dashboard (Day 3 · 01) instead of the snapshot table, if it has been published
dash = next((d for d in w.lakeview.list() if d.display_name == DASHBOARD_NAME), None)
wh = next((x for x in w.warehouses.list() if x.name == "wh-payflow-lab"), None) or next(iter(w.warehouses.list()), None)
if dash and wh:
    for t in settings.tasks:
        if t.task_key == "refresh_dashboard":
            t.notebook_task = None
            t.dashboard_task = jobs.DashboardTask(dashboard_id=dash.dashboard_id, warehouse_id=wh.id)
    print("refresh_dashboard now refreshes", DASHBOARD_NAME, "on", wh.name)
else:
    print("Dashboard or warehouse not found: refresh_dashboard keeps the snapshot notebook. Publish the dashboard and rerun.")'''

APPLY_PY = '''# 6. Save: reset replaces the job's settings with the edited copy
w.jobs.reset(job_id=JOB_ID, new_settings=settings)
s = w.jobs.get(job_id=JOB_ID).settings
print("Saved. Parameters:", [p.name for p in s.parameters], "| tags:", s.tags,
      "| health:", [(r.metric.value, r.value) for r in s.health.rules])'''

RUN_PY = '''def run_and_wait(label, **kw):
    run_id = w.jobs.run_now(job_id=JOB_ID, **kw).run_id
    while True:
        r = w.jobs.get_run(run_id=run_id)
        if r.state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        time.sleep(20)
    res = r.state.result_state.value if r.state.result_state else r.state.life_cycle_state.value
    print(f"{label}: run {run_id} -> {res}")
    for t in sorted(r.tasks, key=lambda t: t.start_time or 0):
        st = t.state.result_state.value if t.state and t.state.result_state else (t.state.life_cycle_state.value if t.state else "?")
        print(f"   {t.task_key:20s} {st}  attempt {t.attempt_number}")
    return r

# 7. Same job, stricter threshold for this run only: quality_ok becomes false, so the else branch runs
r = run_and_wait("Run with min_pass_pct = 99.9", job_parameters={"min_pass_pct": "99.9", "run_label": "strict-test"})
print("Expected: refresh_dashboard EXCLUDED, quarantine_alert SUCCESS, send_notification SUCCESS")
display(spark.table("ops.job_notifications").orderBy("sent_at", ascending=False).limit(3))'''

COST_PY = '''# 8. What did this job cost? Group DBUs by tag (needs SELECT on system.billing, an admin grant)
try:
    display(spark.sql(f"""
        SELECT usage_date, sku_name, custom_tags['team'] AS team, custom_tags['cost_center'] AS cost_center,
               ROUND(SUM(usage_quantity), 3) AS dbus
        FROM system.billing.usage
        WHERE usage_metadata.job_id = '{JOB_ID}'
          AND usage_date >= current_date() - INTERVAL 7 DAYS
        GROUP BY ALL ORDER BY usage_date"""))
except Exception as e:
    print("No access to system.billing yet:", str(e).splitlines()[0][:160])
    print("Ask the admin for USE CATALOG system, USE SCHEMA system.billing and SELECT on system.billing.usage.")'''

NB03B = [
("md", """# Day 3 · 03b · Make the workflow production-ready
**Syllabus Modules 3 and 4, the parts `d3_jobs_and_monitoring` did not cover:** parameters, retry policies,
conditional execution driven by a parameter, monitoring with a duration rule, cost tags, and a real dashboard refresh.
Run `d3_jobs_and_monitoring` first: this notebook edits the job it created (`payflow_daily_workflow`)."""),
("pydbx", SETUP_PY),
("md", "## 1. Parameters\nA run can change a value without anyone editing the job. Here the quality threshold becomes a parameter."),
("pydbx", PARAMS_PY),
("md", """## 2. Retry policies, decided per task
Retries help with temporary problems (a busy cluster, a network blip). They hurt when the problem is permanent:
retrying a schema change three times only delays the page by three attempts."""),
("pydbx", RETRY_PY),
("md", "## 3. Monitoring: a run that is slow, not failed\nA job that hangs never fails. A duration rule sends a warning while it is still running."),
("pydbx", HEALTH_PY),
("md", "## 4. Cost tags"),
("pydbx", TAGS_PY),
("md", "## 5. Refresh the real dashboard"),
("pydbx", DASH_PY),
("md", "## 6. Save the changes"),
("pydbx", APPLY_PY),
("md", "## 7. Conditional execution, driven by a parameter\nOne run with a stricter threshold. Watch the job graph: the *false* branch runs and the dashboard is not refreshed."),
("pydbx", RUN_PY),
("md", "## 8. Compute consumption by tag"),
("pydbx", COST_PY),
("md", """## 9. Serverless or classic compute, and budgets
| | Serverless jobs | Classic job cluster |
|---|---|---|
| Start-up | Seconds | Minutes |
| Idle cost | None | Until the cluster terminates |
| Tuning | None (managed) | You choose node type and size |
| Good for | Short, spiky jobs like this one | Long, steady jobs you can size well |

**Budget:** in the **account console → Usage → Budgets**, create a budget filtered by the tag `team = payments`,
with an email alert at 80%. For serverless compute, an admin can attach the same tags through a **serverless budget policy**.

**Operational checklist (Module 4 outcome):**
1. Failure email received? Open the run, find the red task, read its error.
2. Fix the cause (data, code or permissions), then **Repair run**: only failed and skipped tasks rerun.
3. Run the consistency query from `d3_jobs_and_monitoring` section 6.
4. Duration warning received? Compare with the run history before anyone restarts anything.
5. Weekly: DBUs by tag (section 8) against the budget.

**Evidence to capture:** the job settings page (parameters, retries, tags, health rule), the strict-threshold run graph,
and the cost-by-tag result or its permission error."""),
]

NOTEBOOKS = {"d3_03b_production_settings": NB03B}
