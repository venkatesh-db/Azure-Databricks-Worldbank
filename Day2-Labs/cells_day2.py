"""Day 2 notebook cell definitions. Each notebook = list of (kind, source); kind in md|py|sql|sqlnb.
sqlnb = cell of a SQL-language notebook (no %sql prefix)."""

CONFIG = '''# Lab settings
CATALOG = "dbw_payflow_lab"
RAW = f"/Volumes/{CATALOG}/landing/raw"
spark.sql(f"USE CATALOG {CATALOG}")
from pyspark.sql import functions as F
from pyspark.sql.window import Window
print("Using catalog:", CATALOG)'''

NB00 = [
("md", """# Day 2 · 00 · Two weeks of PayFlow history (run first)
Day 1 built clean Silver data from a few dozen rows. Analytics needs more, so this notebook generates **2 weeks of history**:
20,000 transactions, 200 customers, 25 merchants, 6 banks, refunds (including 12 refunds whose transaction does not exist).
Values come from a hash of the row number, so every run produces exactly the same numbers."""),
("py", CONFIG),
("sql", """CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS analytics COMMENT 'Reusable KPI views (Day 2 Module 1)';
CREATE SCHEMA IF NOT EXISTS gold      COMMENT 'Star schema and business tables (Day 2 Module 2)';
CREATE SCHEMA IF NOT EXISTS perf      COMMENT 'Performance lab tables (Day 2 Module 5)';"""),
("py", '''def pick(values, h):
    """Deterministic choice: element of values chosen by hash h."""
    return F.element_at(F.array(*[F.lit(v) for v in values]), (h % len(values)).cast("int") + 1)

def h(col, salt):
    return F.abs(F.hash(col, F.lit(salt)))

CITIES = [("Delhi", "North"), ("Lucknow", "North"), ("Jaipur", "North"), ("Mumbai", "West"), ("Pune", "West"),
          ("Ahmedabad", "West"), ("Bengaluru", "South"), ("Chennai", "South"), ("Hyderabad", "South"), ("Kolkata", "East")]
customers = (spark.range(1, 201).select(
        F.format_string("C%03d", "id").alias("customer_id"),
        F.format_string("Customer %03d", "id").alias("customer_name"),
        pick([c for c, _ in CITIES], h("id", 1)).alias("city"),
        pick(["Retail", "Retail", "Retail", "Premium", "SME"], h("id", 2)).alias("segment"),
        F.format_string("+91-9%09d", (h("id", 3) % 1000000000)).alias("phone"),
        F.format_string("customer%03d@example.com", "id").alias("email"))
    .join(spark.createDataFrame(CITIES, "city STRING, region STRING"), "city")
    .select("customer_id", "customer_name", "city", "region", "segment", "phone", "email"))
customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.customers_master")

CATS = ["Retail", "Food", "Travel", "Health", "Electronics"]
merchants = spark.range(1, 26).select(
    F.format_string("M%02d", "id").alias("merchant_id"),
    F.concat(pick(["Quick", "Smart", "City", "Prime", "Metro"], h("id", 4)), F.lit(" "),
             pick(CATS, F.col("id"))).alias("merchant_name"),
    pick(CATS, F.col("id")).alias("category"))
merchants.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.merchants_master")

BANKS = [("B1", "HDFC", 50), ("B2", "ICICI", 80), ("B3", "SBI", 210), ("B4", "Axis", 110), ("B5", "Kotak", 70), ("B6", "Yes Bank", 160)]
banks = spark.createDataFrame(BANKS, "bank_id STRING, bank_name STRING, fail_per_1000 INT")
banks.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.banks_master")
print("customers:", customers.count(), " merchants:", merchants.count(), " banks:", banks.count())'''),
("py", '''N = 20000
HOURS = [8, 9, 10, 10, 11, 11, 12, 12, 12, 13, 13, 13, 14, 15, 16, 17, 18, 18, 19, 19, 20, 20, 20, 21, 21, 22]
base = (spark.range(1, N + 1)
    .withColumn("bank_id", pick([b for b, _, _ in BANKS], h("id", 10)))
    .join(F.broadcast(banks), "bank_id")
    .withColumn("failed", (h("id", 11) % 1000) < F.col("fail_per_1000"))
    .withColumn("start", F.make_timestamp(F.lit(2026), F.lit(11), (h("id", 12) % 14 + 1).cast("int"),
                pick(HOURS, h("id", 13)), (h("id", 14) % 60).cast("int"), (h("id", 15) % 60).cast("int")))
    .withColumn("secs", F.when(h("id", 16) % 100 < 5, 8 + (h("id", 17) % 120) / 10.0)
                         .otherwise(1 + (h("id", 18) % 300) / 100.0)
                + F.when(F.col("bank_id") == "B3", 0.8).otherwise(0.0)))
txn = base.select(
    F.format_string("H%06d", "id").alias("txn_id"),
    F.format_string("C%03d", (h("id", 19) % 200 + 1).cast("int")).alias("customer_id"),
    F.format_string("M%02d", (h("id", 20) % 25 + 1).cast("int")).alias("merchant_id"),
    "bank_id",
    pick(["UPI", "UPI", "UPI", "UPI", "Card", "Card", "Card", "NetBanking", "Wallet"], h("id", 21)).alias("payment_method"),
    F.round(100 + F.pow((h("id", 22) % 1000) / 1000.0, 2) * 9900, 2).alias("amount"),
    F.lit("INR").alias("currency"),
    F.when(F.col("failed"), "FAILED").otherwise("SUCCESS").alias("status"),
    F.when(F.col("failed"), pick(["05", "51", "91", "96"], h("id", 23))).otherwise("00").alias("bank_code"),
    F.col("start").alias("txn_ts"),
    (F.col("start") + F.make_dt_interval(F.lit(0), F.lit(0), F.lit(0), F.col("secs"))).alias("txn_end_ts"),
    F.round("secs", 1).alias("processing_seconds"))
txn.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.txn_history")

ok = spark.table("silver.txn_history").filter("status = 'SUCCESS'")
refunds = (ok.filter(h("txn_id", 30) % 100 < 4)
    .select(F.concat(F.lit("R"), F.substring("txn_id", 2, 6)).alias("refund_id"), "txn_id",
            F.round(F.col("amount") * F.when(h("txn_id", 31) % 3 == 0, 0.5).otherwise(1.0), 2).alias("refund_amount"),
            pick(["Cancelled", "Duplicate charge", "Item damaged", "Not delivered"], h("txn_id", 32)).alias("reason"),
            (F.col("txn_ts") + F.expr("INTERVAL 2 DAYS")).alias("refund_ts")))
orphans = spark.range(1, 13).select(F.format_string("RX%04d", "id").alias("refund_id"),
    F.format_string("H9%05d", "id").alias("txn_id"), F.lit(500.0).alias("refund_amount"),
    F.lit("Unknown transaction").alias("reason"), F.lit("2026-11-10 10:00:00").cast("timestamp").alias("refund_ts"))
refunds.unionByName(orphans).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.refunds_history")
print("transactions:", spark.table("silver.txn_history").count(), " refunds:", spark.table("silver.refunds_history").count())
display(spark.table("silver.txn_history").limit(5))'''),
]

NB01 = [
("md", """# Day 2 · 01 · Advanced Spark SQL and PySpark analytics
**Syllabus Module 1 hands-on:** success rate, failure rate by bank, merchant volume, customer spending patterns, refund %, hourly trend, P95 processing time, top payment methods.
Techniques: complex joins, window functions, CTEs, ranking, running totals, time-based analytics, conditional aggregation, approximate percentiles.
**Outcome:** reusable queries saved as views in the `analytics` schema."""),
("py", CONFIG),
("md", "## 1. Transaction success rate (conditional aggregation)"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_success_rate AS
SELECT CAST(txn_ts AS DATE)                                  AS txn_date,
       COUNT(*)                                              AS txns,
       COUNT_IF(status = 'SUCCESS')                          AS successful,
       ROUND(100 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2) AS success_rate_pct
FROM silver.txn_history
GROUP BY CAST(txn_ts AS DATE);
SELECT * FROM analytics.kpi_success_rate ORDER BY txn_date;"""),
("md", "## 2. Failure rate by bank (join + conditional aggregation)"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_bank_failure AS
SELECT b.bank_name,
       COUNT(*)                                                      AS txns,
       COUNT_IF(t.status = 'FAILED')                                 AS failed,
       ROUND(100 * AVG(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END), 2) AS failure_rate_pct
FROM silver.txn_history t
JOIN silver.banks_master b ON t.bank_id = b.bank_id
GROUP BY b.bank_name;
SELECT * FROM analytics.kpi_bank_failure ORDER BY failure_rate_pct DESC;"""),
("md", "## 3. Merchant transaction volume (CTE + RANK)"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_merchant_volume AS
WITH merchant_totals AS (
  SELECT m.merchant_name, m.category,
         COUNT(*) AS txns,
         ROUND(SUM(CASE WHEN t.status = 'SUCCESS' THEN t.amount ELSE 0 END), 2) AS success_value
  FROM silver.txn_history t
  JOIN silver.merchants_master m ON t.merchant_id = m.merchant_id
  GROUP BY m.merchant_name, m.category
)
SELECT *,
       RANK() OVER (ORDER BY success_value DESC)                       AS value_rank,
       RANK() OVER (PARTITION BY category ORDER BY success_value DESC) AS rank_in_category
FROM merchant_totals;
SELECT * FROM analytics.kpi_merchant_volume ORDER BY value_rank LIMIT 10;"""),
("md", "## 4. Customer spending patterns (window functions: running total, previous purchase)"),
("sql", """CREATE OR REPLACE VIEW analytics.customer_spend_timeline AS
SELECT customer_id, txn_id, txn_ts, amount,
       SUM(amount) OVER (PARTITION BY customer_id ORDER BY txn_ts
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_spend,
       LAG(txn_ts) OVER (PARTITION BY customer_id ORDER BY txn_ts)         AS previous_txn_ts,
       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY txn_ts)        AS purchase_number
FROM silver.txn_history
WHERE status = 'SUCCESS';
SELECT * FROM analytics.customer_spend_timeline WHERE customer_id = 'C001' ORDER BY txn_ts LIMIT 8;"""),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_customer_segments AS
SELECT c.segment,
       COUNT(DISTINCT t.customer_id)                AS customers,
       ROUND(SUM(t.amount) / COUNT(DISTINCT t.customer_id), 2) AS spend_per_customer,
       ROUND(AVG(t.amount), 2)                      AS avg_ticket,
       MODE(t.payment_method)                       AS favourite_method
FROM silver.txn_history t
JOIN silver.customers_master c ON t.customer_id = c.customer_id
WHERE t.status = 'SUCCESS'
GROUP BY c.segment;
SELECT * FROM analytics.kpi_customer_segments ORDER BY spend_per_customer DESC;"""),
("md", "## 5. Refund percentage (LEFT JOIN) and orphan refunds (LEFT ANTI JOIN)"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_refund_rate AS
SELECT m.merchant_name,
       COUNT_IF(t.status = 'SUCCESS')                                   AS successful,
       COUNT(r.refund_id)                                               AS refunds,
       ROUND(100 * COUNT(r.refund_id) / COUNT_IF(t.status = 'SUCCESS'), 2) AS refund_pct
FROM silver.txn_history t
JOIN silver.merchants_master m ON t.merchant_id = m.merchant_id
LEFT JOIN silver.refunds_history r ON t.txn_id = r.txn_id
GROUP BY m.merchant_name;
SELECT * FROM analytics.kpi_refund_rate ORDER BY refund_pct DESC LIMIT 10;"""),
("sql", """-- Refunds that point to a transaction we never saw: a reconciliation problem
SELECT r.*
FROM silver.refunds_history r
LEFT ANTI JOIN silver.txn_history t ON r.txn_id = t.txn_id
ORDER BY r.refund_id;"""),
("md", "## 6. Hourly transaction trend (time-based analytics + LAG)"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_hourly_trend AS
WITH by_hour AS (
  SELECT HOUR(txn_ts) AS hour_of_day, COUNT(*) AS txns,
         ROUND(100 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2) AS success_rate_pct
  FROM silver.txn_history
  GROUP BY HOUR(txn_ts)
)
SELECT *, txns - LAG(txns) OVER (ORDER BY hour_of_day) AS change_vs_previous_hour
FROM by_hour;
SELECT * FROM analytics.kpi_hourly_trend ORDER BY hour_of_day;"""),
("md", "## 7. P95 processing time (approximate percentile)\nP95 = 95% of payments finished faster than this. The average hides the slow tail."),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_processing_time AS
SELECT b.bank_name,
       ROUND(AVG(t.processing_seconds), 2)                     AS avg_seconds,
       approx_percentile(t.processing_seconds, 0.5)            AS p50_seconds,
       approx_percentile(t.processing_seconds, 0.95)           AS p95_seconds,
       MAX(t.processing_seconds)                               AS max_seconds
FROM silver.txn_history t
JOIN silver.banks_master b ON t.bank_id = b.bank_id
GROUP BY b.bank_name;
SELECT * FROM analytics.kpi_processing_time ORDER BY p95_seconds DESC;"""),
("md", "## 8. Top-performing payment methods (DENSE_RANK) and the same KPI in PySpark"),
("sql", """CREATE OR REPLACE VIEW analytics.kpi_payment_methods AS
SELECT payment_method,
       COUNT(*) AS txns,
       ROUND(100 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2) AS success_rate_pct,
       ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END), 2) AS success_value,
       DENSE_RANK() OVER (ORDER BY SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) DESC) AS value_rank
FROM silver.txn_history
GROUP BY payment_method;
SELECT * FROM analytics.kpi_payment_methods ORDER BY value_rank;"""),
("py", '''t = spark.table("silver.txn_history")
pyspark_version = (t.groupBy("payment_method")
    .agg(F.count("*").alias("txns"),
         F.round(100 * F.avg(F.when(F.col("status") == "SUCCESS", 1).otherwise(0)), 2).alias("success_rate_pct"))
    .orderBy(F.desc("txns")))
display(pyspark_version)'''),
("md", "## 9. The reusable views now in `analytics`"),
("sql", """SHOW VIEWS IN analytics;"""),
]

NB02 = [
("md", """# Day 2 · 02 · Gold layer and dimensional modelling
**Syllabus Module 2 hands-on:** create `fact_transactions`, `fact_refunds`, `dim_customer`, `dim_merchant`, `dim_bank`, `dim_date`, `gold_daily_payment_metrics`, `gold_bank_performance`.
Concepts: star schema, surrogate keys (identity columns), slowly changing dimension type 2, aggregated tables, KPI definitions.
**Outcome:** business-ready Gold analytics model."""),
("py", CONFIG),
("md", "## 1. Dimensions with surrogate keys\n`*_sk` columns are generated by Delta (`GENERATED ALWAYS AS IDENTITY`). They never change, even if the source ID does."),
("sql", """CREATE OR REPLACE TABLE gold.dim_bank (
  bank_sk BIGINT GENERATED ALWAYS AS IDENTITY, bank_id STRING, bank_name STRING);
INSERT INTO gold.dim_bank (bank_id, bank_name) SELECT bank_id, bank_name FROM silver.banks_master ORDER BY bank_id;

CREATE OR REPLACE TABLE gold.dim_merchant (
  merchant_sk BIGINT GENERATED ALWAYS AS IDENTITY, merchant_id STRING, merchant_name STRING, category STRING);
INSERT INTO gold.dim_merchant (merchant_id, merchant_name, category)
SELECT merchant_id, merchant_name, category FROM silver.merchants_master ORDER BY merchant_id;

CREATE OR REPLACE TABLE gold.dim_date AS
SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_sk, d AS calendar_date,
       date_format(d, 'EEEE') AS day_name, WEEKOFYEAR(d) AS week_of_year,
       DAYOFWEEK(d) IN (1, 7) AS is_weekend
FROM (SELECT explode(sequence(DATE'2026-11-01', DATE'2026-11-30', INTERVAL 1 DAY)) AS d);

SELECT 'dim_bank' AS table_name, COUNT(*) AS rows FROM gold.dim_bank
UNION ALL SELECT 'dim_merchant', COUNT(*) FROM gold.dim_merchant
UNION ALL SELECT 'dim_date', COUNT(*) FROM gold.dim_date;"""),
("md", "## 2. `dim_customer` as a slowly changing dimension (type 2)\nInitial load, valid from 1 Nov."),
("sql", """CREATE OR REPLACE TABLE gold.dim_customer (
  customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id STRING, customer_name STRING, city STRING, region STRING, segment STRING,
  valid_from DATE, valid_to DATE, is_current BOOLEAN);
INSERT INTO gold.dim_customer (customer_id, customer_name, city, region, segment, valid_from, valid_to, is_current)
SELECT customer_id, customer_name, city, region, segment, DATE'2026-11-01', NULL, true
FROM silver.customers_master ORDER BY customer_id;
SELECT COUNT(*) AS customers, COUNT_IF(is_current) AS current_rows FROM gold.dim_customer;"""),
("md", "On 8 Nov three customers change: C001 moves to Mumbai, C002 becomes Premium, C003 moves to Chennai. The MERGE closes the old row and inserts a new version."),
("sql", """CREATE OR REPLACE TEMP VIEW customer_changes AS
SELECT * FROM VALUES
  ('C001', 'Mumbai',  'West',  NULL,      DATE'2026-11-08'),
  ('C002', NULL,      NULL,    'Premium', DATE'2026-11-08'),
  ('C003', 'Chennai', 'South', NULL,      DATE'2026-11-08')
AS v(customer_id, new_city, new_region, new_segment, change_date);

CREATE OR REPLACE TEMP VIEW customer_updates AS
SELECT d.customer_id, d.customer_name,
       COALESCE(c.new_city, d.city) AS city, COALESCE(c.new_region, d.region) AS region,
       COALESCE(c.new_segment, d.segment) AS segment, c.change_date
FROM customer_changes c JOIN gold.dim_customer d ON c.customer_id = d.customer_id AND d.is_current;

MERGE INTO gold.dim_customer AS t
USING (
  SELECT customer_id AS merge_key, * FROM customer_updates
  UNION ALL
  SELECT NULL AS merge_key, u.* FROM customer_updates u
  JOIN gold.dim_customer d ON u.customer_id = d.customer_id AND d.is_current
  WHERE u.city <> d.city OR u.segment <> d.segment
) AS s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED AND (t.city <> s.city OR t.segment <> s.segment) THEN
  UPDATE SET t.is_current = false, t.valid_to = s.change_date
WHEN NOT MATCHED AND s.merge_key IS NULL THEN
  INSERT (customer_id, customer_name, city, region, segment, valid_from, valid_to, is_current)
  VALUES (s.customer_id, s.customer_name, s.city, s.region, s.segment, s.change_date, NULL, true);

SELECT customer_sk, customer_id, city, segment, valid_from, valid_to, is_current
FROM gold.dim_customer WHERE customer_id IN ('C001', 'C002', 'C003') ORDER BY customer_id, valid_from;"""),
("md", "## 3. Fact tables (keys only plus measures)\nThe customer key is chosen by date: a purchase before 8 Nov points to the old version of the customer."),
("sql", """CREATE OR REPLACE TABLE gold.fact_transactions AS
SELECT t.txn_id,
       CAST(date_format(t.txn_ts, 'yyyyMMdd') AS INT) AS date_sk,
       c.customer_sk, m.merchant_sk, b.bank_sk,
       t.payment_method, t.status, t.bank_code, t.amount, t.processing_seconds, t.txn_ts
FROM silver.txn_history t
JOIN gold.dim_customer c ON t.customer_id = c.customer_id
     AND CAST(t.txn_ts AS DATE) >= c.valid_from
     AND CAST(t.txn_ts AS DATE) <  COALESCE(c.valid_to, DATE'9999-12-31')
JOIN gold.dim_merchant m ON t.merchant_id = m.merchant_id
JOIN gold.dim_bank b     ON t.bank_id = b.bank_id;

CREATE OR REPLACE TABLE gold.fact_refunds AS
SELECT r.refund_id, f.txn_id, CAST(date_format(r.refund_ts, 'yyyyMMdd') AS INT) AS date_sk,
       f.customer_sk, f.merchant_sk, r.refund_amount, r.reason
FROM silver.refunds_history r
JOIN gold.fact_transactions f ON r.txn_id = f.txn_id;

SELECT (SELECT COUNT(*) FROM silver.txn_history)       AS silver_txns,
       (SELECT COUNT(*) FROM gold.fact_transactions)   AS fact_txns,
       (SELECT COUNT(*) FROM silver.refunds_history)   AS silver_refunds,
       (SELECT COUNT(*) FROM gold.fact_refunds)        AS fact_refunds,
       (SELECT COUNT(*) FROM silver.refunds_history) - (SELECT COUNT(*) FROM gold.fact_refunds) AS orphan_refunds_excluded;"""),
("sql", """-- SCD2 in action: C001's purchases split by the city they lived in at the time
SELECT c.customer_id, c.city, c.valid_from, c.valid_to, COUNT(*) AS purchases
FROM gold.fact_transactions f JOIN gold.dim_customer c ON f.customer_sk = c.customer_sk
WHERE c.customer_id = 'C001'
GROUP BY c.customer_id, c.city, c.valid_from, c.valid_to ORDER BY c.valid_from;"""),
("md", "## 4. KPI definitions (agreed once, used everywhere)"),
("sql", """CREATE OR REPLACE TABLE gold.kpi_definitions AS SELECT * FROM VALUES
  ('Transaction value', 'SUM(amount) WHERE status = SUCCESS', 'INR'),
  ('Transaction volume', 'COUNT(*) of all attempts', 'count'),
  ('Success rate', 'COUNT_IF(status = SUCCESS) / COUNT(*)', '%'),
  ('Failure rate', 'COUNT_IF(status = FAILED) / COUNT(*)', '%'),
  ('Refund %', 'refunds / successful transactions', '%'),
  ('P95 processing time', 'approx_percentile(processing_seconds, 0.95)', 'seconds')
AS v(kpi, definition, unit);
SELECT * FROM gold.kpi_definitions;"""),
("md", "## 5. Aggregated Gold tables for dashboards"),
("sql", """CREATE OR REPLACE TABLE gold.gold_daily_payment_metrics AS
SELECT d.calendar_date,
       COUNT(*)                                                         AS txns,
       ROUND(SUM(CASE WHEN f.status = 'SUCCESS' THEN f.amount END), 2)  AS success_value,
       ROUND(100 * COUNT_IF(f.status = 'SUCCESS') / COUNT(*), 2)        AS success_rate_pct,
       ROUND(100 * COUNT(r.refund_id) / COUNT_IF(f.status = 'SUCCESS'), 2) AS refund_pct,
       approx_percentile(f.processing_seconds, 0.95)                    AS p95_seconds
FROM gold.fact_transactions f
JOIN gold.dim_date d ON f.date_sk = d.date_sk
LEFT JOIN gold.fact_refunds r ON f.txn_id = r.txn_id
GROUP BY d.calendar_date;

CREATE OR REPLACE TABLE gold.gold_bank_performance AS
SELECT b.bank_name,
       COUNT(*)                                                   AS txns,
       ROUND(100 * COUNT_IF(f.status = 'FAILED') / COUNT(*), 2)   AS failure_rate_pct,
       ROUND(AVG(f.processing_seconds), 2)                        AS avg_seconds,
       approx_percentile(f.processing_seconds, 0.95)              AS p95_seconds,
       ROUND(SUM(CASE WHEN f.status = 'SUCCESS' THEN f.amount END), 2) AS success_value
FROM gold.fact_transactions f JOIN gold.dim_bank b ON f.bank_sk = b.bank_sk
GROUP BY b.bank_name;

SELECT * FROM gold.gold_bank_performance ORDER BY failure_rate_pct DESC;"""),
("sql", """SELECT * FROM gold.gold_daily_payment_metrics ORDER BY calendar_date;"""),
("md", "## 6. Reconcile: Gold matches Silver"),
("sql", """SELECT
  (SELECT ROUND(SUM(amount), 2) FROM silver.txn_history WHERE status = 'SUCCESS') AS silver_success_value,
  (SELECT ROUND(SUM(success_value), 2) FROM gold.gold_daily_payment_metrics)    AS gold_daily_success_value,
  (SELECT ROUND(SUM(success_value), 2) FROM gold.gold_bank_performance)         AS gold_bank_success_value;"""),
]

PIPE_SRC = [
("md", """# Day 2 · 03a · Lakeflow pipeline source (do not run this notebook directly)
This SQL notebook is the **source code** of the Lakeflow pipeline `payflow_day2_pipeline`. Notebook 03b creates the pipeline and runs it.
Bronze → Silver → Gold, with expectations that **warn**, **drop** and **fail**."""),
("sqlnb", """-- BRONZE: streaming table, reads only new files from the pipeline landing folder
CREATE OR REFRESH STREAMING TABLE bronze_payments
COMMENT 'Raw payments as received, plus source file'
AS SELECT *, _metadata.file_path AS source_file
FROM STREAM read_files(
  '/Volumes/dbw_payflow_lab/landing/raw/pipeline_payments/',
  format => 'csv', header => true,
  schema => 'txn_id STRING, customer_id STRING, merchant_id STRING, amount STRING, currency STRING, status STRING, bank_code STRING, payment_method STRING, txn_start_ts STRING, txn_end_ts STRING, event_ts STRING');"""),
("sqlnb", """-- SILVER: expectations decide what happens to bad rows
CREATE OR REFRESH STREAMING TABLE silver_payments (
  CONSTRAINT bank_code_present  EXPECT (bank_code IS NOT NULL AND bank_code <> ''),                         -- warn only
  CONSTRAINT valid_txn_id       EXPECT (txn_id IS NOT NULL AND txn_id <> '')  ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount    EXPECT (amount_value > 0)                     ON VIOLATION DROP ROW,
  CONSTRAINT currency_present   EXPECT (currency IS NOT NULL AND currency <> '') ON VIOLATION FAIL UPDATE  -- critical
)
COMMENT 'Typed and validated payments'
AS SELECT txn_id, customer_id, merchant_id,
          try_cast(amount AS DOUBLE)       AS amount_value,
          upper(trim(currency))            AS currency,
          upper(trim(status))              AS status,
          bank_code, payment_method,
          try_to_timestamp(txn_start_ts)   AS txn_start_ts,
          try_to_timestamp(txn_end_ts)     AS txn_end_ts,
          source_file
FROM STREAM bronze_payments;"""),
("sqlnb", """-- GOLD: materialized view kept up to date by the pipeline
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_status
COMMENT 'Daily payments by status'
AS SELECT CAST(txn_start_ts AS DATE) AS txn_date, status,
          COUNT(*) AS txns, ROUND(SUM(amount_value), 2) AS value
FROM silver_payments
GROUP BY CAST(txn_start_ts AS DATE), status;"""),
]

NB03 = [
("md", """# Day 2 · 03b · Lakeflow Pipelines: create, run, monitor, fail and recover
**Syllabus Module 3 hands-on:** Bronze → Silver → Gold Lakeflow pipeline with expectations that warn, drop and fail; record quality metrics.
Concepts: declarative pipelines, streaming tables, materialized views, incremental processing, dependencies, event logs, failure handling.
**Outcome:** automated, incremental and quality-controlled pipeline.

This notebook uses the Databricks SDK so every step is repeatable. The same pipeline can be created by hand: **Jobs & Pipelines → ETL pipeline → Add existing assets → choose notebook 03a**."""),
("py", CONFIG),
("md", "## 1. A landing folder just for the pipeline (copy of the Day 1 payment files)"),
("py", '''PIPE_DIR = f"{RAW}/pipeline_payments"
dbutils.fs.mkdirs(PIPE_DIR)
for f in dbutils.fs.ls(f"{RAW}/payments"):
    if f.name in ("payments_2026_11_20.csv", "payments_2026_11_21.csv"):
        dbutils.fs.cp(f.path, f"{PIPE_DIR}/{f.name}")
for f in dbutils.fs.ls(PIPE_DIR):
    print(f.name, f.size, "bytes")'''),
("md", "## 2. Create the pipeline (or reuse it if it already exists)"),
("py", '''from databricks.sdk import WorkspaceClient
from databricks.sdk.service import pipelines
import time

w = WorkspaceClient()
me = w.current_user.me().user_name
SOURCE = f"/Users/{me}/03a_lakeflow_pipeline_source"
NAME = "payflow_day2_pipeline"

existing = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{NAME}'")]
if existing:
    PIPELINE_ID = existing[0].pipeline_id
    print("Reusing pipeline", PIPELINE_ID)
else:
    created = w.pipelines.create(
        name=NAME, catalog=CATALOG, schema="lakeflow", serverless=True, edition="ADVANCED",
        channel="CURRENT", continuous=False,
        libraries=[pipelines.PipelineLibrary(notebook=pipelines.NotebookLibrary(path=SOURCE))])
    PIPELINE_ID = created.pipeline_id
    print("Created pipeline", PIPELINE_ID)
print("Open it: Jobs & Pipelines ->", NAME)

def wait_until_idle():
    # A failed update may be retried automatically; wait for any active update to end first
    for _ in range(60):
        latest = w.pipelines.get(pipeline_id=PIPELINE_ID).latest_updates or []
        if not latest or latest[0].state.value in ("COMPLETED", "FAILED", "CANCELED"):
            return
        time.sleep(10)

def run_pipeline(label, full_refresh=False):
    try:
        wait_until_idle()
    except Exception:
        pass
    for attempt in range(30):
        try:
            upd = w.pipelines.start_update(pipeline_id=PIPELINE_ID, full_refresh=full_refresh).update_id
            break
        except Exception as e:
            if "already exists" not in str(e):
                raise
            print("Another update is still active; waiting 20 s ...")
            time.sleep(20)
    while True:
        state = w.pipelines.get_update(pipeline_id=PIPELINE_ID, update_id=upd).update.state.value
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(15)
    print(f"{label}: update {upd} -> {state}")
    return upd, state'''),
("md", "## 3. Run 1: process the two files"),
("py", '''upd1, state1 = run_pipeline("Run 1 (two files)", full_refresh=True)
for t in ["bronze_payments", "silver_payments", "gold_daily_status"]:
    print(f"lakeflow.{t:20s}", spark.table(f"lakeflow.{t}").count(), "rows")'''),
("md", "## 4. Quality metrics from the event log\nWarned rows are kept, dropped rows are removed; both are counted."),
("py", '''def expectation_metrics(update_id):
    return spark.sql(f"""
      SELECT e.dataset, e.name AS expectation,
             SUM(e.passed_records) AS passed, SUM(e.failed_records) AS failed
      FROM (SELECT explode(from_json(details:flow_progress:data_quality:expectations,
                   'array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>')) e
            FROM event_log('{PIPELINE_ID}')
            WHERE event_type = 'flow_progress' AND origin.update_id = '{update_id}')
      GROUP BY e.dataset, e.name ORDER BY e.name""")
display(expectation_metrics(upd1))'''),
("md", "## 5. Run 2: incremental. One new file lands; only it is processed"),
("py", '''new_rows = ["T1072,C03,M02,820.00,INR,SUCCESS,00,UPI,2026-11-22 10:00:00,2026-11-22 10:00:02,2026-11-22 10:00:02",
            "T1073,C05,M04,1490.00,INR,FAILED,51,Card,2026-11-22 11:30:00,2026-11-22 11:30:05,2026-11-22 11:30:05",
            "T1074,C01,M01,350.00,INR,SUCCESS,00,UPI,2026-11-22 12:15:00,2026-11-22 12:15:01,2026-11-22 12:15:01"]
header = "txn_id,customer_id,merchant_id,amount,currency,status,bank_code,payment_method,txn_start_ts,txn_end_ts,event_ts"
dbutils.fs.put(f"{PIPE_DIR}/payments_2026_11_22.csv", header + "\\n" + "\\n".join(new_rows) + "\\n", overwrite=True)
before = spark.table("lakeflow.bronze_payments").count()
upd2, state2 = run_pipeline("Run 2 (one new file)")
after = spark.table("lakeflow.bronze_payments").count()
print(f"bronze rows {before} -> {after}  (+{after - before}, only the new file)")
display(expectation_metrics(upd2))'''),
("md", "## 6. Run 3: a critical violation stops the update (FAIL UPDATE)"),
("py", '''BAD = f"{PIPE_DIR}/payments_2026_11_23_bad.csv"
dbutils.fs.put(BAD, header + "\\nT1075,C02,M03,999.00,,SUCCESS,00,UPI,2026-11-23 09:00:00,2026-11-23 09:00:03,2026-11-23 09:00:03\\n", overwrite=True)
silver_before = spark.table("lakeflow.silver_payments").count()
upd3, state3 = run_pipeline("Run 3 (file with an empty currency)")
errors = spark.sql(f"""SELECT message FROM event_log('{PIPELINE_ID}')
                       WHERE origin.update_id = '{upd3}' AND level = 'ERROR' LIMIT 3""").collect()
for e in errors:
    print("ERROR:", e["message"][:300])
print("silver rows unchanged:", silver_before, "->", spark.table("lakeflow.silver_payments").count())'''),
("md", "## 7. Recover: remove the bad file and run again"),
("py", '''# 1) remove the bad file  2) stop the automatic retries of the failed update
# 3) FULL refresh: Bronze had already loaded the bad row, so it must be rebuilt from the clean files
dbutils.fs.rm(BAD)
w.pipelines.stop(pipeline_id=PIPELINE_ID)
upd4, state4 = run_pipeline("Run 4 (after removing the bad file)", full_refresh=True)
for t in ["bronze_payments", "silver_payments", "gold_daily_status"]:
    print(f"lakeflow.{t:20s}", spark.table(f"lakeflow.{t}").count(), "rows")
display(spark.table("lakeflow.gold_daily_status").orderBy("txn_date", "status"))'''),
("md", "## 8. Update history (failure handling at a glance)"),
("py", '''display(spark.sql(f"""SELECT timestamp, details:update_progress:state AS state, origin.update_id
                       FROM event_log('{PIPELINE_ID}')
                       WHERE event_type = 'update_progress'
                         AND details:update_progress:state IN ('COMPLETED', 'FAILED')
                       ORDER BY timestamp"""))'''),
]

NB04 = [
("md", """# Day 2 · 04 · Unity Catalog governance
**Syllabus Module 4 hands-on:** create analytics catalogs and schemas, grant analyst and engineer access, restrict sensitive customer information, mask customer identifiers, review table lineage, test unauthorized access.
**Before running:** create two groups in **Settings → Identity and access → Groups → Add group**: `payflow_analysts` and `payflow_engineers`.
**Outcome:** governed analytics environment with controlled access."""),
("py", CONFIG),
("md", "## 1. Catalog → schema → table"),
("py", '''try:
    spark.sql("CREATE CATALOG IF NOT EXISTS payflow_analytics COMMENT 'Governed analytics for PayFlow'")
    GOV = "payflow_analytics"
    print("Catalog payflow_analytics is ready")
except Exception as e:
    GOV = CATALOG
    print("Could not create a new catalog here:", str(e).splitlines()[0][:200])
    print("Falling back to schema-level governance inside", CATALOG)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOV}.reporting COMMENT 'Shared with analysts'")
spark.sql(f"""CREATE OR REPLACE TABLE {GOV}.reporting.customer_profile AS
              SELECT customer_id, customer_name, city, region, segment, phone, email
              FROM {CATALOG}.silver.customers_master""")
spark.sql(f"""CREATE OR REPLACE VIEW {GOV}.reporting.bank_performance AS
              SELECT * FROM {CATALOG}.gold.gold_bank_performance""")
display(spark.sql(f"SHOW TABLES IN {GOV}.reporting"))'''),
("md", "## 2. Grant analyst and engineer access (least privilege)"),
("py", '''grants = [
    f"GRANT USE CATALOG ON CATALOG {GOV} TO `payflow_analysts`",
    f"GRANT USE SCHEMA ON SCHEMA {GOV}.reporting TO `payflow_analysts`",
    f"GRANT SELECT ON TABLE {GOV}.reporting.customer_profile TO `payflow_analysts`",
    f"GRANT SELECT ON TABLE {GOV}.reporting.bank_performance TO `payflow_analysts`",
    f"GRANT USE CATALOG ON CATALOG {GOV} TO `payflow_engineers`",
    f"GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA {GOV}.reporting TO `payflow_engineers`",
]
for g in grants:
    spark.sql(g)
    print("OK ", g)
display(spark.sql(f"SHOW GRANTS ON TABLE {GOV}.reporting.customer_profile"))'''),
("md", "## 3. Restrict rows and mask identifiers\nEngineers see everything. Everyone else sees only the North region, and the phone, email and customer ID are masked."),
("py", '''spark.sql(f"""CREATE OR REPLACE FUNCTION {GOV}.reporting.region_filter(region STRING)
              RETURN IF(is_account_group_member('payflow_engineers'), true, region = 'North')""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {GOV}.reporting.mask_pii(value STRING)
              RETURN CASE WHEN is_account_group_member('payflow_engineers') THEN value
                          ELSE concat('***', right(value, 3)) END""")
spark.sql(f"GRANT EXECUTE ON FUNCTION {GOV}.reporting.region_filter TO `payflow_analysts`")
spark.sql(f"GRANT EXECUTE ON FUNCTION {GOV}.reporting.mask_pii TO `payflow_analysts`")
spark.sql(f"ALTER TABLE {GOV}.reporting.customer_profile SET ROW FILTER {GOV}.reporting.region_filter ON (region)")
for c in ["customer_id", "phone", "email"]:
    spark.sql(f"ALTER TABLE {GOV}.reporting.customer_profile ALTER COLUMN {c} SET MASK {GOV}.reporting.mask_pii")
print("Row filter and masks applied")'''),
("md", "## 4. Test what this user sees"),
("py", '''member = spark.sql("SELECT is_account_group_member('payflow_engineers') AS engineer, is_account_group_member('payflow_analysts') AS analyst").first()
print(f"Current user: engineer={member['engineer']}  analyst={member['analyst']}")
visible = spark.table(f"{GOV}.reporting.customer_profile")
print("Rows visible:", visible.count(), "of", spark.table(f"{CATALOG}.silver.customers_master").count())
display(visible.limit(10))'''),
("md", "## 5. Unauthorized access\nAnalysts hold only SELECT. The checks below show what they **cannot** do. A real denied-query test needs a second user (test-user-02) in `payflow_analysts`."),
("py", '''display(spark.sql(f"SHOW GRANTS `payflow_analysts` ON SCHEMA {GOV}.reporting"))
display(spark.sql(f"SHOW GRANTS `payflow_analysts` ON TABLE {GOV}.reporting.customer_profile"))
print("payflow_analysts has no MODIFY and no access to", f"{CATALOG}.silver", "-> an UPDATE or a read of silver would be denied.")'''),
("md", "## 6. Lineage and ownership\nUnity Catalog records lineage automatically. Open **Catalog → payflow_analytics → reporting → customer_profile → Lineage** to see it came from `silver.customers_master`."),
("sql", """DESCRIBE TABLE EXTENDED payflow_analytics.reporting.customer_profile;"""),
]

NB05 = [
("md", """# Day 2 · 05 · Delta performance optimization
**Syllabus Module 5 hands-on:** identify a slow query, examine the execution plan, optimize the table layout, enable liquid clustering, compare execution time, validate the improvement.
Concepts: execution plans, predicate pushdown, data skipping, file-size problems, OPTIMIZE, liquid clustering, caching, join strategies, Photon, compute selection.
**Outcome:** performance comparison and optimization report (`perf.optimization_report`)."""),
("py", CONFIG),
("md", "## 1. Build a 10-million-row table written as many small files (the classic problem)"),
("py", '''ROWS = 10_000_000
big = (spark.range(ROWS)
    .select(F.format_string("M%02d", (F.abs(F.hash("id", F.lit(1))) % 25 + 1).cast("int")).alias("merchant_id"),
            F.date_add(F.lit("2026-11-01").cast("date"), (F.abs(F.hash("id", F.lit(2))) % 30).cast("int")).alias("txn_date"),
            F.format_string("B%d", (F.abs(F.hash("id", F.lit(3))) % 6 + 1).cast("int")).alias("bank_id"),
            F.when(F.abs(F.hash("id", F.lit(4))) % 100 < 12, "FAILED").otherwise("SUCCESS").alias("status"),
            (F.abs(F.hash("id", F.lit(5))) % 10000 / 1.0).alias("amount"))
    .repartition(400))
spark.sql("DROP TABLE IF EXISTS perf.txn_big")
big.write.saveAsTable("perf.txn_big")
d = spark.sql("DESCRIBE DETAIL perf.txn_big").select("numFiles", "sizeInBytes", "clusteringColumns").first()
print(f"perf.txn_big: {ROWS:,} rows in {d['numFiles']} files ({d['sizeInBytes']/1e6:.1f} MB), clustering={d['clusteringColumns']}")'''),
("md", "## 2. The slow query and its plan\nLook for `PushedFilters` (predicate pushdown) and Photon operators in the plan."),
("py", '''QUERY = """SELECT bank_id, COUNT(*) AS txns, ROUND(AVG(amount), 2) AS avg_amount
           FROM perf.txn_big
           WHERE merchant_id = 'M07' AND txn_date = DATE'2026-11-15'
           GROUP BY bank_id ORDER BY bank_id"""
plan = spark.sql("EXPLAIN FORMATTED " + QUERY).first()[0]
print("\\n".join([l for l in plan.splitlines() if any(k in l for k in ("Scan", "PushedFilters", "Photon", "Filter", "files"))][:15]))

import time
results = []
def timed(label, runs=3):
    secs = []
    for _ in range(runs):
        t0 = time.time(); rows = spark.sql(QUERY).collect(); secs.append(time.time() - t0)
    d = spark.sql("DESCRIBE DETAIL perf.txn_big").first()
    best = round(min(secs), 2)
    results.append((label, int(d["numFiles"]), str(d["clusteringColumns"]), best, round(sorted(secs)[len(secs) // 2], 2)))
    print(f"{label:40s} files={d['numFiles']:4d}  best={best}s  runs={[round(s, 2) for s in secs]}")
    return rows
baseline = timed("1. Baseline (many small files)")'''),
("md", "## 3. Fix the file-size problem: OPTIMIZE (compaction)"),
("py", '''display(spark.sql("OPTIMIZE perf.txn_big"))
after_optimize = timed("2. After OPTIMIZE")'''),
("md", "## 4. Liquid clustering on the filter columns"),
("py", '''spark.sql("ALTER TABLE perf.txn_big CLUSTER BY (merchant_id, txn_date)")
display(spark.sql("OPTIMIZE perf.txn_big FULL"))
after_cluster = timed("3. After liquid clustering")'''),
("md", "## 5. Validate: same answer, and the report"),
("py", '''same = sorted(map(tuple, baseline)) == sorted(map(tuple, after_cluster))
print("Same result before and after:", same)
report = spark.createDataFrame(results, "step STRING, num_files INT, clustering STRING, best_seconds DOUBLE, median_seconds DOUBLE")
base_t = results[0][3]
report = report.withColumn("speedup_vs_baseline", F.round(F.lit(base_t) / F.col("best_seconds"), 1))
report.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("perf.optimization_report")
display(spark.table("perf.optimization_report"))
print("Note: serverless timings vary run to run and small tables may already be fast. "
      "Judge the trend, and compare files scanned in the query profile (click 'See performance').")'''),
("md", "## 6. Join strategies, Photon and compute choice"),
("py", '''plan_b = spark.sql("EXPLAIN SELECT /*+ BROADCAST(d) */ d.bank_name, COUNT(*) FROM perf.txn_big f JOIN gold.dim_bank d ON f.bank_id = concat('B', d.bank_sk) GROUP BY d.bank_name").first()[0]
plan_m = spark.sql("EXPLAIN SELECT /*+ MERGE(d) */ d.bank_name, COUNT(*) FROM perf.txn_big f JOIN gold.dim_bank d ON f.bank_id = concat('B', d.bank_sk) GROUP BY d.bank_name").first()[0]
def join_kind(p):
    return [k for k in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin", "PhotonBroadcastHashJoin", "PhotonShuffledHashJoin") if k in p]
print("BROADCAST hint plan uses:", join_kind(plan_b))
print("MERGE hint plan uses:    ", join_kind(plan_m))
print("Photon operators present:", "Photon" in plan_b)'''),
("md", """**Compute selection on this workspace:** everything runs on serverless (Photon on, no cluster sizing).
Classic clusters, Spark UI and `CACHE TABLE` are not available on serverless: use the query profile instead, and rely on the automatic disk cache."""),
]

NOTEBOOKS = {"d2_00_history_data": NB00, "d2_01_advanced_sql": NB01, "d2_02_gold_model": NB02,
             "03a_lakeflow_pipeline_source": PIPE_SRC, "d2_03b_lakeflow_pipeline": NB03,
             "d2_04_unity_catalog": NB04, "d2_05_performance": NB05}
