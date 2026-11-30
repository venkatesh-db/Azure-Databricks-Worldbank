"""Build the new Day 3 notebooks and test their SQL locally.

Usage:
  python3 build_and_test_day3.py            # build .ipynb files only
  python3 build_and_test_day3.py test [-v]  # build, then run every 'py'/'sql' cell on local Spark

The local test rebuilds a small copy of the Day 2 Gold model as plain Spark views (no Delta needed),
using the same columns and the same failure rates per bank. Cells marked pydbx/sqldbx need a real
Databricks workspace (SDK, dbutils, REFRESH, Lakeflow) and are skipped locally.
The existing d3_jobs_and_monitoring notebook is not rebuilt here: it ran on the workspace on 26 Nov.
"""
import ast, contextlib, io, json, os, re, shutil, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from cells_day3_sql import NOTEBOOKS as NB_SQL
from cells_day3_bi import NOTEBOOKS as NB_BI
from cells_day3_ops import NOTEBOOKS as NB_OPS
from cells_day3_capstone import NOTEBOOKS as NB_CAP, LOCAL_FIXTURE as CAP_FIXTURE

NOTEBOOKS = {**NB_SQL, **NB_BI, **NB_OPS, **NB_CAP}
OUT = os.path.join(HERE, "notebooks")


def to_ipynb(cells):
    out = []
    for kind, src in cells:
        if kind == "sqltest":
            continue
        if kind == "md":
            out.append({"cell_type": "markdown", "metadata": {}, "source": src.splitlines(True)})
        else:
            text = ("%sql\n" + src) if kind in ("sql", "sqldbx", "sqlskel") else src
            out.append({"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": text.splitlines(True)})
    return {"cells": out, "nbformat": 4, "nbformat_minor": 0,
            "metadata": {"application/vnd.databricks.v1+notebook": {"language": "python"}, "language_info": {"name": "python"}}}


def build():
    os.makedirs(OUT, exist_ok=True)
    for name, cells in NOTEBOOKS.items():
        for kind, src in cells:
            if kind in ("py", "pydbx"):
                ast.parse(src)
        with open(os.path.join(OUT, name + ".ipynb"), "w") as f:
            json.dump(to_ipynb(cells), f, indent=1)
    print("built", len(NOTEBOOKS), "notebooks ->", OUT, ":", ", ".join(NOTEBOOKS))


# A small copy of the Day 2 Gold model, as views (same columns, same failure rates per bank).
FIXTURE = """
CREATE DATABASE IF NOT EXISTS gold;
CREATE DATABASE IF NOT EXISTS bi;
CREATE DATABASE IF NOT EXISTS silver;
CREATE OR REPLACE VIEW gold.dim_bank AS SELECT * FROM VALUES
  (1, 'B1', 'HDFC'), (2, 'B2', 'ICICI'), (3, 'B3', 'SBI'), (4, 'B4', 'Axis'), (5, 'B5', 'Kotak'), (6, 'B6', 'Yes Bank')
  AS t(bank_sk, bank_id, bank_name);
CREATE OR REPLACE VIEW gold.dim_merchant AS
  SELECT id AS merchant_sk, format_string('M%02d', id) AS merchant_id,
         concat(element_at(array('Quick','Smart','City','Prime','Metro'), CAST(id % 5 + 1 AS INT)), ' ',
                element_at(array('Retail','Food','Travel','Health','Electronics'), CAST(id % 5 + 1 AS INT))) AS merchant_name,
         element_at(array('Retail','Food','Travel','Health','Electronics'), CAST(id % 5 + 1 AS INT)) AS category
  FROM range(1, 26);
CREATE OR REPLACE VIEW gold.dim_customer AS
  SELECT id AS customer_sk, format_string('C%03d', id) AS customer_id, format_string('Customer %03d', id) AS customer_name,
         element_at(array('Delhi','Mumbai','Pune','Bengaluru','Chennai','Kolkata'), CAST(id % 6 + 1 AS INT)) AS city,
         element_at(array('North','West','West','South','South','East'), CAST(id % 6 + 1 AS INT)) AS region,
         element_at(array('Retail','Retail','Premium','SME'), CAST(id % 4 + 1 AS INT)) AS segment,
         DATE'2026-11-01' AS valid_from, CAST(NULL AS DATE) AS valid_to, true AS is_current
  FROM range(1, 201);
CREATE OR REPLACE VIEW gold.dim_date AS
  SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_sk, d AS calendar_date, date_format(d, 'EEEE') AS day_name
  FROM (SELECT explode(sequence(DATE'2026-11-01', DATE'2026-11-30', INTERVAL 1 DAY)) AS d);
CREATE OR REPLACE VIEW gold.fact_transactions AS
  SELECT format_string('H%06d', id) AS txn_id, CAST(date_format(ts, 'yyyyMMdd') AS INT) AS date_sk,
         CAST(abs(hash(id, 19)) % 200 + 1 AS BIGINT) AS customer_sk, CAST(abs(hash(id, 20)) % 25 + 1 AS BIGINT) AS merchant_sk,
         bank_sk, element_at(array('UPI','UPI','UPI','UPI','Card','Card','Card','NetBanking','Wallet'), CAST(abs(hash(id, 21)) % 9 + 1 AS INT)) AS payment_method,
         IF(failed, 'FAILED', 'SUCCESS') AS status, IF(failed, '51', '00') AS bank_code,
         ROUND(100 + pow((abs(hash(id, 22)) % 1000) / 1000.0, 2) * 9900, 2) AS amount,
         ROUND(1 + (abs(hash(id, 18)) % 300) / 100.0 + IF(bank_sk = 3, 0.8, 0), 1) AS processing_seconds, ts AS txn_ts
  FROM (SELECT id, bank_sk, (abs(hash(id, 11)) % 1000) < element_at(array(50, 80, 210, 110, 70, 160), CAST(bank_sk AS INT)) AS failed,
               make_timestamp(2026, 11, CAST(abs(hash(id, 12)) % 14 + 1 AS INT),
                              element_at(array(8,9,10,11,12,12,13,13,14,15,16,17,18,19,19,20,20,21,21,22), CAST(abs(hash(id, 13)) % 20 + 1 AS INT)),
                              CAST(abs(hash(id, 14)) % 60 AS INT), CAST(abs(hash(id, 15)) % 60 AS INT)) AS ts
        FROM (SELECT id, CAST(abs(hash(id, 10)) % 6 + 1 AS BIGINT) AS bank_sk FROM range(1, 20001)));
CREATE OR REPLACE VIEW gold.fact_refunds AS
  SELECT concat('R', substring(txn_id, 2, 6)) AS refund_id, txn_id, date_sk, customer_sk, merchant_sk,
         ROUND(amount * IF(abs(hash(txn_id, 31)) % 3 = 0, 0.5, 1.0), 2) AS refund_amount, 'Cancelled' AS reason
  FROM gold.fact_transactions WHERE status = 'SUCCESS' AND abs(hash(txn_id, 30)) % 100 < 4;
CREATE OR REPLACE VIEW gold.gold_daily_payment_metrics AS
  SELECT d.calendar_date, COUNT(*) AS txns,
         ROUND(SUM(CASE WHEN f.status = 'SUCCESS' THEN f.amount END), 2) AS success_value,
         ROUND(100 * COUNT_IF(f.status = 'SUCCESS') / COUNT(*), 2) AS success_rate_pct,
         ROUND(100 * COUNT(r.refund_id) / COUNT_IF(f.status = 'SUCCESS'), 2) AS refund_pct,
         approx_percentile(f.processing_seconds, 0.95) AS p95_seconds
  FROM gold.fact_transactions f JOIN gold.dim_date d ON f.date_sk = d.date_sk
  LEFT JOIN gold.fact_refunds r ON f.txn_id = r.txn_id GROUP BY d.calendar_date;
"""


def local_sql(stmt):
    """Translate Databricks-only DDL to plain Spark so the query body can be tested."""
    s = re.sub(r"CREATE\s+OR\s+REPLACE\s+MATERIALIZED\s+VIEW", "CREATE OR REPLACE VIEW", stmt, flags=re.I)
    s = re.sub(r"\n\s*SCHEDULE\s+EVERY\s+\d+\s+\w+", "", s, flags=re.I)
    s = re.sub(r"CREATE\s+OR\s+REPLACE\s+TABLE", "CREATE OR REPLACE VIEW", s, flags=re.I)
    return s


def split_sql(src):
    body = "\n".join(l for l in src.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def test(verbose=False):
    from pyspark.sql import SparkSession
    base = "/private/tmp/claude-501/-Users-venkatesh-GenAI-Boeing/fc31b2a5-fb01-4445-95a6-1142786720a5/scratchpad/day3local"
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    spark = (SparkSession.builder.master("local[2]").config("spark.sql.warehouse.dir", f"{base}/wh")
             .config("spark.ui.enabled", "false").config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for st in split_sql(FIXTURE + CAP_FIXTURE):
        spark.sql(st)
    shown = []

    def display(x):
        rows = x.limit(30).collect() if hasattr(x, "collect") else x
        shown.append(rows)
        if verbose:
            x.show(30, truncate=60) if hasattr(x, "show") else print(x)

    g = {"spark": spark, "display": display, "__name__": "local"}
    results = []
    for name, cells in NOTEBOOKS.items():
        for i, (kind, src) in enumerate(cells):
            if kind not in ("py", "sql", "sqltest"):
                continue
            buf = io.StringIO()
            try:
                with contextlib.redirect_stdout(buf):
                    if kind == "py":
                        exec(src.replace('spark.sql(f"USE CATALOG {CATALOG}")', "None"), g)
                    else:
                        last = None
                        for st in split_sql(src):
                            last = spark.sql(local_sql(st))
                        if last is not None:
                            rows = last.limit(12).collect()
                            print("\n".join(str(r.asDict()) for r in rows))
                status = "OK"
            except Exception as e:
                status = "ERR " + str(e).splitlines()[0][:240]
            results.append((name, i, kind, status, buf.getvalue()))
    spark.stop()
    return results


if __name__ == "__main__":
    build()
    if len(sys.argv) > 1 and sys.argv[1] == "test":
        v = "-v" in sys.argv
        bad = 0
        for name, i, kind, status, out in test(v):
            bad += status != "OK"
            print(f"--- {name} cell {i} [{kind}] {status}")
            if v or status != "OK":
                print(out[-2500:])
        print("FAILED CELLS:", bad)
