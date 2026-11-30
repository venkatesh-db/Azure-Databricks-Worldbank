"""Day 1 notebook cell definitions. Each notebook = list of (kind, source); kind in md|py|sql."""

CONFIG = '''# Lab settings: change CATALOG only if your workspace catalog has a different name
CATALOG = "dbw_payflow_lab"
RAW = f"/Volumes/{CATALOG}/landing/raw"
CHECKPOINTS = f"/Volumes/{CATALOG}/landing/checkpoints"
spark.sql(f"USE CATALOG {CATALOG}")
from pyspark.sql import functions as F
from pyspark.sql.window import Window
PAY_COLS = ["txn_id", "customer_id", "merchant_id", "amount", "currency", "status",
            "bank_code", "payment_method", "txn_start_ts", "txn_end_ts", "event_ts"]
print("Using catalog:", CATALOG)'''

NB00 = [
("md", """# 00 · Setup and source data (run first)
**Day 1 · PayFlow payments lab.** This notebook:
1. checks that serverless compute works,
2. creates the schemas `landing`, `bronze`, `silver`, `dq` and two volumes,
3. writes the raw source files that the bank and partners "send" us.

Cost: runs on serverless compute, billed only while cells run."""),
("py", CONFIG),
("md", "## 1. Compute check\nIf this cell prints your user and a Spark version, serverless compute works."),
("py", '''display(spark.sql("SELECT current_user() AS user, current_catalog() AS catalog, version() AS spark_version, current_timestamp() AS checked_at"))'''),
("md", "## 2. Schemas and volumes\nA **schema** groups tables. A **volume** stores files (our landing zone)."),
("sql", """CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw files as received';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Raw data as Delta tables, plus audit columns';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Clean, validated, joined data';
CREATE SCHEMA IF NOT EXISTS dq      COMMENT 'Data-quality results and quarantine';
CREATE VOLUME IF NOT EXISTS landing.raw         COMMENT 'Source files';
CREATE VOLUME IF NOT EXISTS landing.checkpoints COMMENT 'Auto Loader checkpoints';
SHOW SCHEMAS;"""),
("md", """## 3. Write the source files
Deterministic sample data (same every run). Problems are planted on purpose so Day 1 has something to find:

| Row | Problem |
|---|---|
| T1003, T1007 | exact duplicates |
| T1005 | negative amount |
| T1009 | amount `abc` |
| T1012-T1014 | status `success`, `Success `, ` failed` |
| T1016 | missing customer |
| T1018 | unknown merchant `M09` |
| T1020 | currency `XYZ` |
| T1022 | missing txn_id |
| T1024, T1025 | missing bank code |
| T1041 | malformed line with extra columns |
| T1010 | late update on 21 Nov (REFUNDED) |
| refunds | one broken JSON line |"""),
("py", '''import random, json, datetime as dt

def build_sources():
    random.seed(2026)
    customers = [("C01","Asha Verma","Delhi","North","+91-98100-11111","asha@example.com"),
                 ("C02","Ravi Kumar","Mumbai","West","+91-98200-22222","ravi@example.com"),
                 ("C03","Meera Iyer","Pune","West","+91-98300-33333","meera@example.com"),
                 ("C04","John Mathew","Bengaluru","South","+91-98400-44444","john@example.com"),
                 ("C05","Lina Das","Chennai","South","+91-98500-55555","lina@example.com"),
                 ("C06","Arjun Singh","Lucknow","North","+91-98600-66666","arjun@example.com"),
                 ("C07","Fatima Khan","Hyderabad","South","+91-98700-77777","fatima@example.com"),
                 ("C08","Neha Gupta","Jaipur","North","+91-98800-88888","neha@example.com")]
    merchants = [{"merchant_id":"M01","name":"BookMart","category":"Retail","city":"Delhi"},
                 {"merchant_id":"M02","name":"QuickFood","category":"Food","city":"Mumbai"},
                 {"merchant_id":"M03","name":"TravelGo","category":"Travel","city":"Bengaluru"},
                 {"merchant_id":"M04","name":"PharmaPlus","category":"Health","city":"Chennai"},
                 {"merchant_id":"M05","name":"GadgetHub","category":"Electronics","city":"Pune"}]
    banks = [("00","Approved","true"),("05","Do not honour","false"),("51","Insufficient funds","false"),
             ("91","Issuer unavailable","false"),("96","System error","false")]
    fmt = "%Y-%m-%d %H:%M:%S"

    def txn(n, day):
        start = dt.datetime(2026, 11, day, random.randint(8, 22), random.randint(0, 59), random.randint(0, 59))
        failed = random.random() < 0.15
        secs = round(random.uniform(1, 4), 1) if random.random() > 0.08 else round(random.uniform(8, 20), 1)
        end = start + dt.timedelta(seconds=secs)
        return {"txn_id": f"T{n}", "customer_id": random.choice(customers)[0],
                "merchant_id": random.choice(merchants)["merchant_id"], "amount": f"{random.randint(100, 5000)}.00",
                "currency": random.choice(["INR"] * 8 + ["USD", "EUR"]), "status": "FAILED" if failed else "SUCCESS",
                "bank_code": random.choice(["05", "51", "91", "96"]) if failed else "00",
                "payment_method": random.choice(["UPI", "UPI", "UPI", "Card", "Card", "NetBanking", "Wallet"]),
                "txn_start_ts": start.strftime(fmt), "txn_end_ts": end.strftime(fmt), "event_ts": end.strftime(fmt)}

    def to_csv(rows):
        return ",".join(PAY_COLS) + "\\n" + "".join(",".join(r[c] for c in PAY_COLS) + "\\n" for r in rows)

    day20 = [txn(1000 + i, 20) for i in range(1, 41)]
    by = {r["txn_id"]: r for r in day20}
    by["T1010"].update(status="SUCCESS", bank_code="00")
    by["T1005"]["amount"] = "-250.00"
    by["T1009"]["amount"] = "abc"
    by["T1012"]["status"] = "success"
    by["T1013"]["status"] = "Success "
    by["T1014"]["status"] = " failed"
    by["T1016"]["customer_id"] = ""
    by["T1018"]["merchant_id"] = "M09"
    by["T1020"]["currency"] = "XYZ"
    by["T1022"]["txn_id"] = ""
    by["T1024"]["bank_code"] = ""
    by["T1025"]["bank_code"] = ""
    day20 += [dict(by["T1003"]), dict(by["T1007"])]
    csv20 = to_csv(day20) + "T1041,C02,M01,640.00,INR,SUCCESS,00,UPI,2026-11-20 21:10:00,2026-11-20 21:10:04,2026-11-20 21:10:04,EXTRA,COLS\\n"

    day21 = [txn(1041 + i, 21) for i in range(1, 31)]
    late = dict(by["T1010"]); late.update(status="REFUNDED", event_ts="2026-11-21 09:00:00")
    csv21 = to_csv(day21 + [late])

    customers_csv = "customer_id,name,city,region,phone,email\\n" + "".join(",".join(c) + "\\n" for c in customers)
    merchants_json = "".join(json.dumps(m) + "\\n" for m in merchants)
    banks_csv = "bank_code,description,is_success\\n" + "".join(",".join(b) + "\\n" for b in banks)
    ok = [r for r in day20[:40] if r["status"] == "SUCCESS" and r["txn_id"]][:4]
    refunds = [{"refund_id": f"R00{i+1}", "txn_id": r["txn_id"], "amount": r["amount"], "reason": reason,
                "refund_ts": f"2026-11-21 1{i}:00:00"} for i, (r, reason) in
               enumerate(zip(ok, ["Cancelled", "Duplicate charge", "Item damaged", "Cancelled"]))]
    refunds_json = "".join(json.dumps(r) + "\\n" for r in refunds) + '{"refund_id": "R005", "txn_id": "T1030", "amount": }\\n'
    return {"payments/payments_2026_11_20.csv": csv20, "payments/payments_2026_11_21.csv": csv21,
            "customers/customers.csv": customers_csv, "merchants/merchants.json": merchants_json,
            "bank_codes/bank_codes.csv": banks_csv, "refunds/refunds_2026_11_21.json": refunds_json}

for rel, text in build_sources().items():
    dbutils.fs.put(f"{RAW}/{rel}", text, overwrite=True)
    print(f"wrote {RAW}/{rel}  ({text.count(chr(10))} lines)")'''),
("md", "## 4. Look at what landed"),
("py", '''for folder in ["payments", "customers", "merchants", "bank_codes", "refunds"]:
    for f in dbutils.fs.ls(f"{RAW}/{folder}"):
        print(f"{f.path}  {f.size} bytes")
print("\\nFirst lines of the 20 Nov payments file:")
print(dbutils.fs.head(f"{RAW}/payments/payments_2026_11_20.csv", 600))'''),
]

NB01 = [
("md", """# 01 · Databricks fundamentals
**Syllabus Module 1 hands-on:** explore the workspace, create notebooks, read CSV and JSON, execute PySpark and SQL, inspect schemas and data quality.
**Outcome:** source-data assessment saved as `dq.source_assessment`."""),
("py", CONFIG),
("md", "## 1. Explore the landing volume"),
("py", '''display(dbutils.fs.ls(RAW))'''),
("md", "## 2. Read CSV, letting Spark guess the types (schema inference)\nWatch the type of `amount`: one bad value (`abc`) makes Spark treat the whole column as text."),
("py", '''pay_inferred = (spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(f"{RAW}/payments/"))
pay_inferred.printSchema()
print("rows:", pay_inferred.count())'''),
("md", "## 3. Read JSON"),
("py", '''merchants = spark.read.json(f"{RAW}/merchants/")
merchants.printSchema()
display(merchants)'''),
("md", "## 4. The same question in PySpark and in SQL\nBoth compile to the same Spark plan."),
("py", '''pay_inferred.createOrReplaceTempView("payments_v")
display(pay_inferred.groupBy("status").count().orderBy(F.desc("count")))'''),
("sql", """SELECT status, COUNT(*) AS count
FROM payments_v
GROUP BY status
ORDER BY count DESC;"""),
("md", "SQL can also read files directly with `read_files`:"),
("sql", """SELECT status, COUNT(*) AS txns
FROM read_files('/Volumes/dbw_payflow_lab/landing/raw/payments/', format => 'csv', header => true)
GROUP BY status
ORDER BY txns DESC;"""),
("md", "## 5. Source-data assessment\nRead every column as text (nothing hidden), then count problems per check. Saved for the record."),
("py", '''p = spark.read.option("header", True).csv(f"{RAW}/payments/")
total = p.count()
checks = []
for c in p.columns:
    checks.append(("payments", c, "missing values", p.filter(F.col(c).isNull() | (F.trim(F.col(c)) == "")).count()))
amount_num = F.expr("try_cast(amount AS DOUBLE)")
checks += [
    ("payments", "amount", "not a number", p.filter(amount_num.isNull() & F.col("amount").isNotNull()).count()),
    ("payments", "amount", "zero or negative", p.filter(amount_num <= 0).count()),
    ("payments", "status", "not a standard value", p.filter(~F.col("status").isin("SUCCESS", "FAILED", "PENDING", "REFUNDED")).count()),
    ("payments", "currency", "unsupported currency", p.filter(~F.col("currency").isin("INR", "USD", "EUR")).count()),
    ("payments", "all columns", "exact duplicate rows", total - p.dropDuplicates().count()),
    ("payments", "txn_id", "txn_id seen more than once", p.filter(F.col("txn_id").isNotNull()).groupBy("txn_id").count().filter("count > 1").count()),
]
assessment = (spark.createDataFrame(checks, "source STRING, column_name STRING, check_name STRING, bad_rows LONG")
    .withColumn("total_rows", F.lit(total))
    .withColumn("assessed_at", F.current_timestamp()))
assessment.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("dq.source_assessment")
print(f"{total} payment rows assessed")
display(spark.table("dq.source_assessment").filter("bad_rows > 0").orderBy(F.desc("bad_rows")))'''),
]

PAY_SCHEMA_PY = '''from pyspark.sql.types import StructType, StructField, StringType
raw_schema = StructType([StructField(c, StringType()) for c in PAY_COLS] + [StructField("_corrupt_record", StringType())])
typed_schema = ("txn_id STRING, customer_id STRING, merchant_id STRING, amount DOUBLE, currency STRING, status STRING, "
                "bank_code STRING, payment_method STRING, txn_start_ts TIMESTAMP, txn_end_ts TIMESTAMP, event_ts TIMESTAMP, "
                "_corrupt_record STRING")'''

NB02 = [
("md", """# 02 · Ingestion and the Bronze layer
**Syllabus Module 2 hands-on:** ingest payments, customers, merchants, bank codes and refunds; create Bronze Delta tables that keep the original data.
Covers explicit schemas, bad-record handling, file metadata, audit columns and incremental ingestion (Auto Loader).
**Outcome:** auditable raw-data layer."""),
("py", CONFIG),
("py", PAY_SCHEMA_PY),
("md", "## 1. Explicit schema and bad-record modes\nWith a typed schema, `amount = abc` and the extra-column line cannot be parsed. Each mode treats them differently."),
("py", '''def read_mode(mode):
    return (spark.read.option("header", True).option("mode", mode)
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(typed_schema).csv(f"{RAW}/payments/payments_2026_11_20.csv"))

permissive = read_mode("PERMISSIVE").collect()
dropped = read_mode("DROPMALFORMED").collect()
print("PERMISSIVE    rows kept:", len(permissive), " flagged in _corrupt_record:", sum(1 for r in permissive if r["_corrupt_record"]))
print("DROPMALFORMED rows kept:", len(dropped), " (bad rows silently gone)")
try:
    read_mode("FAILFAST").collect()
    print("FAILFAST: no error")
except Exception as e:
    lines = [l for l in str(e).splitlines() if "alformed" in l or "FAILFAST" in l] or str(e).splitlines()
    print("FAILFAST stopped the whole read:", lines[0].strip()[:300])
display(read_mode("PERMISSIVE").filter("_corrupt_record IS NOT NULL"))'''),
("md", "## 2. Bronze tables\nBronze keeps every value **as text, exactly as received** (no data lost), plus audit columns: which file, and when we loaded it."),
("py", '''def ingest(fmt, folder, schema, table):
    df = (spark.read.format(fmt).option("header", True).option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", "_corrupt_record").schema(schema)
          .load(f"{RAW}/{folder}/")
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_ingest_ts", F.current_timestamp()))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    n = spark.table(table).count()
    print(f"{table:28s} {n:4d} rows")

def text_schema(cols):
    return StructType([StructField(c, StringType()) for c in cols] + [StructField("_corrupt_record", StringType())])

ingest("csv",  "payments",   raw_schema, "bronze.payments_raw")
ingest("csv",  "customers",  text_schema(["customer_id", "name", "city", "region", "phone", "email"]), "bronze.customers_raw")
ingest("json", "merchants",  text_schema(["merchant_id", "name", "category", "city"]), "bronze.merchants_raw")
ingest("csv",  "bank_codes", text_schema(["bank_code", "description", "is_success"]), "bronze.bank_codes_raw")
ingest("json", "refunds",    text_schema(["refund_id", "txn_id", "amount", "reason", "refund_ts"]), "bronze.refunds_raw")'''),
("md", "Empty table for manual corrections (used by the data-quality workflow in notebook 05):"),
("py", '''spark.sql("""CREATE TABLE IF NOT EXISTS bronze.payments_corrections AS
             SELECT * FROM bronze.payments_raw WHERE 1 = 0""")
print("bronze.payments_corrections rows:", spark.table("bronze.payments_corrections").count())'''),
("md", "## 3. Audit: every source line is accounted for"),
("py", '''lines = (spark.read.text(f"{RAW}/payments/")
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .groupBy("_source_file").agg((F.count("*") - 1).alias("data_lines_in_file")))
loaded = spark.table("bronze.payments_raw").groupBy("_source_file").agg(
    F.count("*").alias("rows_in_bronze"),
    F.sum(F.when(F.col("_corrupt_record").isNotNull(), 1).otherwise(0)).alias("flagged_bad"))
display(lines.join(loaded, "_source_file", "left").withColumn("match", F.col("data_lines_in_file") == F.col("rows_in_bronze")))'''),
("sql", """SELECT refund_id, txn_id, amount, _corrupt_record, _source_file, _ingest_ts
FROM bronze.refunds_raw;"""),
("md", """## 4. Incremental ingestion with Auto Loader
Auto Loader remembers processed files in a **checkpoint** and only reads new ones.
Serverless needs `trigger(availableNow=True)`: process what is there, then stop."""),
("py", '''CKPT = f"{CHECKPOINTS}/payments_autoloader"
NEW_FILE = f"{RAW}/payments/payments_2026_11_22.csv"
# Reset so this section can be re-run from scratch
spark.sql("DROP TABLE IF EXISTS bronze.payments_autoloader")
dbutils.fs.rm(CKPT, True)
try:
    dbutils.fs.rm(NEW_FILE)
except Exception:
    pass

def run_autoloader():
    q = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "csv")
         .option("header", True)
         .option("rescuedDataColumn", "_rescued_data")
         .schema(StructType([StructField(c, StringType()) for c in PAY_COLS]))
         .load(f"{RAW}/payments/")
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .withColumn("_ingest_ts", F.current_timestamp())
         .writeStream
         .option("checkpointLocation", CKPT)
         .trigger(availableNow=True)
         .toTable("bronze.payments_autoloader"))
    q.awaitTermination()

def show_counts(label):
    rows = spark.table("bronze.payments_autoloader").groupBy("_source_file").count().orderBy("_source_file").collect()
    print(label)
    for r in rows:
        print(f"   {r['_source_file'].split('/')[-1]:32s} {r['count']} rows")

run_autoloader()
show_counts("Run 1 (two files waiting):")'''),
("py", '''# A new file lands: 22 Nov
new_rows = ["T1072,C03,M02,820.00,INR,SUCCESS,00,UPI,2026-11-22 10:00:00,2026-11-22 10:00:02,2026-11-22 10:00:02",
            "T1073,C05,M04,1490.00,INR,FAILED,51,Card,2026-11-22 11:30:00,2026-11-22 11:30:05,2026-11-22 11:30:05",
            "T1074,C01,M01,350.00,INR,SUCCESS,00,UPI,2026-11-22 12:15:00,2026-11-22 12:15:01,2026-11-22 12:15:01"]
dbutils.fs.put(NEW_FILE, ",".join(PAY_COLS) + "\\n" + "\\n".join(new_rows) + "\\n", overwrite=True)
run_autoloader()
show_counts("Run 2 (one new file): only the new file is read, nothing is duplicated")
run_autoloader()
show_counts("Run 3 (no new files): nothing changes")'''),
]

NB03 = [
("md", """# 03 · Delta Lake fundamentals
**Syllabus Module 3 hands-on:** convert raw data to Delta, correct invalid transactions, MERGE, table history, recover a previous version, schema enforcement.
**Outcome:** reliable and recoverable Delta tables."""),
("py", CONFIG),
("md", "## 1. Convert raw CSV into a Delta table\nWe start a small demo table from five raw rows (version 0)."),
("sql", """DROP TABLE IF EXISTS silver.payments_delta_demo;
CREATE TABLE silver.payments_delta_demo AS
SELECT txn_id, customer_id, merchant_id, try_cast(amount AS DOUBLE) AS amount, currency, status, bank_code
FROM read_files('/Volumes/dbw_payflow_lab/landing/raw/payments/payments_2026_11_20.csv',
                format => 'csv', header => true,
                schemaHints => 'bank_code STRING')  -- keep "00" as text, not the number 0
WHERE txn_id IN ('T1001', 'T1002', 'T1005', 'T1012', 'T1013');
SELECT * FROM silver.payments_delta_demo ORDER BY txn_id;"""),
("md", "## 2. Correct invalid transactions (each change = a new version)"),
("sql", """UPDATE silver.payments_delta_demo SET status = upper(trim(status)) WHERE status <> upper(trim(status));
UPDATE silver.payments_delta_demo SET amount = abs(amount) WHERE txn_id = 'T1005';
SELECT * FROM silver.payments_delta_demo ORDER BY txn_id;"""),
("md", "## 3. MERGE: update one row (late refund) and insert a new one, in one atomic step"),
("sql", """MERGE INTO silver.payments_delta_demo AS t
USING (
  SELECT txn_id, customer_id, merchant_id, amount, currency, 'REFUNDED' AS status, bank_code
  FROM silver.payments_delta_demo WHERE txn_id = 'T1002'
  UNION ALL
  SELECT 'T1099', 'C04', 'M01', CAST(1250 AS DOUBLE), 'INR', 'SUCCESS', '00'
) AS s
ON t.txn_id = s.txn_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
SELECT * FROM silver.payments_delta_demo ORDER BY txn_id;"""),
("md", "## 4. Schema enforcement and schema evolution"),
("py", '''cols = "txn_id STRING, customer_id STRING, merchant_id STRING, amount STRING, currency STRING, status STRING, bank_code STRING"
bad_type = spark.createDataFrame([("T1100", "C01", "M01", "abc", "INR", "SUCCESS", "00")], cols)
try:
    bad_type.write.mode("append").saveAsTable("silver.payments_delta_demo")
    print("Wrong type: write accepted (unexpected)")
except Exception as e:
    print("Wrong type BLOCKED:", str(e).splitlines()[0][:300])

extra = spark.createDataFrame([("T1101", "C02", "M02", 499.0, "INR", "SUCCESS", "00", "UPI")],
    "txn_id STRING, customer_id STRING, merchant_id STRING, amount DOUBLE, currency STRING, status STRING, bank_code STRING, channel STRING")
try:
    extra.write.mode("append").saveAsTable("silver.payments_delta_demo")
    print("New column without mergeSchema: accepted (unexpected)")
except Exception as e:
    print("New column BLOCKED:", str(e).splitlines()[0][:300])

extra.write.mode("append").option("mergeSchema", "true").saveAsTable("silver.payments_delta_demo")
print("New column with mergeSchema: accepted, table now has columns:", spark.table("silver.payments_delta_demo").columns)'''),
("md", "## 5. Table history"),
("sql", """SELECT version, timestamp, operation, operationMetrics
FROM (DESCRIBE HISTORY silver.payments_delta_demo)
ORDER BY version;"""),
("md", "## 6. Time travel and recovery"),
("py", '''hist = spark.sql("DESCRIBE HISTORY silver.payments_delta_demo")
merge_version = hist.filter("operation = 'MERGE'").agg(F.max("version")).first()[0]
print("Version 0 rows:", spark.read.option("versionAsOf", 0).table("silver.payments_delta_demo").count())
print("Current rows: ", spark.table("silver.payments_delta_demo").count())
display(spark.sql("SELECT * FROM silver.payments_delta_demo VERSION AS OF 0 ORDER BY txn_id"))
spark.sql(f"RESTORE TABLE silver.payments_delta_demo TO VERSION AS OF {merge_version}")
print(f"Restored to version {merge_version} (after MERGE, before the new column)")
print("Columns now:", spark.table("silver.payments_delta_demo").columns)'''),
("sql", """SELECT version, operation, operationParameters
FROM (DESCRIBE HISTORY silver.payments_delta_demo)
ORDER BY version DESC
LIMIT 3;"""),
("md", "## 7. Delta vs Parquet\n`DESCRIBE DETAIL` shows the format and files. Plain Parquet has no transaction log, so it has no history, no MERGE and no restore."),
("sql", """DESCRIBE DETAIL silver.payments_delta_demo;"""),
]

NB04 = [
("md", """# 04 · Silver-layer transformation
**Syllabus Module 4 hands-on:** remove duplicates, standardise status, validate amount, join customer and merchant, map bank codes, separate rejected records, calculate processing duration. Also late-arriving data and aggregations.
**Outcome:** `silver.payments` (clean) and `silver.payments_rejected` (with reasons)."""),
("py", CONFIG),
("md", "## 1. Start from Bronze (plus any manual corrections)"),
("py", '''raw = spark.table("bronze.payments_raw").unionByName(spark.table("bronze.payments_corrections"))
steps = [("1. Bronze rows (incl. corrections)", raw.count())]
malformed = raw.filter("_corrupt_record IS NOT NULL")
rows = raw.filter("_corrupt_record IS NULL")
steps.append(("2. Malformed lines set aside", malformed.count()))'''),
("md", "## 2. Remove exact duplicates"),
("py", '''deduped = rows.dropDuplicates(PAY_COLS)
steps.append(("3. Exact duplicates removed", rows.count() - deduped.count()))'''),
("md", "## 3. Standardise text and correct data types\n`try_cast` returns null instead of failing (serverless runs with ANSI mode on)."),
("py", '''typed = (deduped
    .withColumn("txn_id", F.nullif(F.trim("txn_id"), F.lit("")))
    .withColumn("customer_id", F.nullif(F.trim("customer_id"), F.lit("")))
    .withColumn("merchant_id", F.nullif(F.trim("merchant_id"), F.lit("")))
    .withColumn("bank_code", F.nullif(F.trim("bank_code"), F.lit("")))
    .withColumn("status", F.upper(F.trim("status")))
    .withColumn("currency", F.upper(F.trim("currency")))
    .withColumn("amount_raw", F.col("amount"))
    .withColumn("amount", F.expr("try_cast(amount AS DOUBLE)"))
    .withColumn("txn_start_ts", F.expr("try_to_timestamp(txn_start_ts)"))
    .withColumn("txn_end_ts", F.expr("try_to_timestamp(txn_end_ts)"))
    .withColumn("event_ts", F.expr("try_to_timestamp(event_ts)")))
display(typed.filter("txn_id IN ('T1012','T1013','T1014','T1009')").select("txn_id", "status", "amount_raw", "amount"))'''),
("md", "## 4. Late-arriving data: keep only the latest version of each transaction"),
("py", '''w = Window.partitionBy("txn_id").orderBy(F.col("event_ts").desc(), F.col("_ingest_ts").desc())
ranked = typed.withColumn("_rank", F.row_number().over(w))
latest = ranked.filter("_rank = 1 OR txn_id IS NULL").drop("_rank")
steps.append(("4. Older versions replaced by late updates", typed.count() - latest.count()))
display(typed.filter("txn_id = 'T1010'").select("txn_id", "status", "event_ts", "_source_file"))'''),
("md", "## 5. Join customer, merchant and bank-code reference data"),
("py", '''customers = spark.table("bronze.customers_raw").select(
    F.trim("customer_id").alias("customer_id"), F.col("name").alias("customer_name"), "city", "region")
merchant_ref = spark.table("bronze.merchants_raw").select(
    F.trim("merchant_id").alias("merchant_id"), F.col("name").alias("merchant_name"), "category")
banks = spark.table("bronze.bank_codes_raw").select(
    F.trim("bank_code").alias("bank_code"), F.col("description").alias("bank_response"))
enriched = (latest
    .join(customers, "customer_id", "left")
    .join(merchant_ref, "merchant_id", "left")
    .join(banks, "bank_code", "left")
    .withColumn("bank_response", F.coalesce("bank_response", F.lit("UNKNOWN")))
    .withColumn("processing_seconds", F.expr("timestampdiff(SECOND, txn_start_ts, txn_end_ts)")))'''),
("md", "## 6. Validate and separate rejected records (first failing reason wins)"),
("py", '''reason = (F.when(F.col("txn_id").isNull(), "missing txn_id")
    .when(F.col("amount").isNull(), "amount is not a number")
    .when(F.col("amount") <= 0, "amount is zero or negative")
    .when(~F.col("currency").isin("INR", "USD", "EUR"), "unsupported currency")
    .when(~F.col("status").isin("SUCCESS", "FAILED", "PENDING", "REFUNDED"), "invalid status")
    .when(F.col("customer_id").isNull(), "missing customer")
    .when(F.col("customer_name").isNull(), "unknown customer")
    .when(F.col("merchant_name").isNull(), "unknown merchant"))
checked = enriched.withColumn("reject_reason", reason)
SILVER_COLS = ["txn_id", "customer_id", "customer_name", "city", "region", "merchant_id", "merchant_name", "category",
               "amount", "currency", "status", "bank_code", "bank_response", "payment_method",
               "txn_start_ts", "txn_end_ts", "processing_seconds", "event_ts", "_source_file", "_ingest_ts"]
good = checked.filter("reject_reason IS NULL").select(*SILVER_COLS)
rejected = (checked.filter("reject_reason IS NOT NULL")
    .select("txn_id", "customer_id", "merchant_id", "amount_raw", "currency", "status", "reject_reason", "_source_file")
    .unionByName(malformed.select("txn_id", "customer_id", "merchant_id", F.col("amount").alias("amount_raw"),
        "currency", "status", F.lit("malformed line").alias("reject_reason"), "_source_file"))
    .withColumn("rejected_at", F.current_timestamp()))
good.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.payments")
rejected.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.payments_rejected")
steps.append(("5. Rejected with a reason", spark.table("silver.payments_rejected").count()))
steps.append(("6. Clean rows in silver.payments", spark.table("silver.payments").count()))
display(spark.table("silver.payments_rejected").orderBy("txn_id"))'''),
("md", "## 7. Reconciliation: nothing silently lost"),
("py", '''for name, n in steps:
    print(f"{name:45s} {n}")
s = dict(steps)
accounted = s["6. Clean rows in silver.payments"] + s["5. Rejected with a reason"] + s["3. Exact duplicates removed"] + s["4. Older versions replaced by late updates"]
print(f"\\nBronze {s['1. Bronze rows (incl. corrections)']} = clean + rejected + duplicates + replaced = {accounted}  ->  {'OK' if accounted == s['1. Bronze rows (incl. corrections)'] else 'MISMATCH'}")'''),
("md", "## 8. Aggregation on clean data"),
("sql", """SELECT merchant_name,
       COUNT(*)                                                    AS txns,
       ROUND(100 * AVG(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END), 1) AS success_pct,
       ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END), 2) AS success_value,
       ROUND(AVG(processing_seconds), 1)                           AS avg_seconds
FROM silver.payments
GROUP BY merchant_name
ORDER BY success_value DESC;"""),
]

NB05 = [
("md", """# 05 · Data-quality controls
**Syllabus Module 5 hands-on:** rules for valid transaction ID, positive amount, supported currency, valid customer and merchant, valid status, duplicate detection, missing bank-response code.
**Outcome:** data-quality report (`dq.quality_report`) and rejected-record workflow (`dq.payments_quarantine`)."""),
("py", CONFIG),
("md", "## 1. Prepare the incoming batch"),
("py", '''THRESHOLD_PCT = 80
base = spark.table("bronze.payments_raw").filter("_corrupt_record IS NULL")
cust_ids = spark.table("bronze.customers_raw").select(F.trim("customer_id").alias("customer_id")).withColumn("_cust_ok", F.lit(True))
merch_ids = spark.table("bronze.merchants_raw").select(F.trim("merchant_id").alias("merchant_id")).withColumn("_merch_ok", F.lit(True))
dup_w = Window.partitionBy("txn_id", "event_ts").orderBy("_ingest_ts")
batch = (base.withColumn("customer_id", F.trim("customer_id")).withColumn("merchant_id", F.trim("merchant_id"))
    .join(cust_ids, "customer_id", "left").join(merch_ids, "merchant_id", "left")
    .withColumn("_dup_rank", F.row_number().over(dup_w)))
print("rows to check:", batch.count())'''),
("md", "## 2. The rules\nNote: `valid_status` trims and upper-cases first, so `success` counts as valid here (Silver standardises it). Malformed lines were already set aside in Bronze, so they are not checked again."),
("py", '''RULES = [
    ("valid_txn_id",            "Validity",     "txn_id RLIKE '^T[0-9]{4}$'"),
    ("positive_amount",         "Accuracy",     "try_cast(amount AS DOUBLE) > 0"),
    ("supported_currency",      "Validity",     "upper(trim(currency)) IN ('INR', 'USD', 'EUR')"),
    ("valid_customer_merchant", "Consistency",  "coalesce(_cust_ok, false) AND coalesce(_merch_ok, false)"),
    ("valid_status",            "Validity",     "upper(trim(status)) IN ('SUCCESS', 'FAILED', 'PENDING', 'REFUNDED')"),
    ("not_duplicate",           "Uniqueness",   "_dup_rank = 1"),
    ("bank_code_present",       "Completeness", "nullif(trim(bank_code), '') IS NOT NULL"),
]
for name, dim, expr in RULES:
    print(f"{name:25s} {dim:13s} {expr}")'''),
("md", "## 3. Check every row"),
("py", '''passes = {name: F.coalesce(F.expr(expr), F.lit(False)) for name, _, expr in RULES}
checked = batch
for name in passes:
    checked = checked.withColumn(f"ok_{name}", passes[name])
checked = (checked
    .withColumn("failed_rules", F.array_compact(F.array(*[F.when(~F.col(f"ok_{n}"), F.lit(n)) for n in passes])))
    .withColumn("passed", F.size("failed_rules") == 0))
total = checked.count()
passed = checked.filter("passed").count()
pass_pct = round(100.0 * passed / total, 1)
print(f"{passed} of {total} rows passed every rule = {pass_pct}%")'''),
("md", "## 4. Quality report (one row per rule, appended every run)"),
("py", '''run_id = spark.sql("SELECT uuid() AS id").first()["id"]
report = spark.createDataFrame(
    [(run_id, n, d, e) for n, d, e in RULES], "run_id STRING, rule STRING, dimension STRING, rule_sql STRING")
stats = checked.agg(*[F.sum(F.when(F.col(f"ok_{n}"), 0).otherwise(1)).alias(n) for n in passes]).first().asDict()
report = (spark.createDataFrame([(n, int(stats[n])) for n in passes], "rule STRING, failed_rows LONG")
    .join(report, "rule")
    .withColumn("checked_rows", F.lit(total))
    .withColumn("pass_pct", F.round(100.0 * (F.col("checked_rows") - F.col("failed_rows")) / F.col("checked_rows"), 1))
    .withColumn("run_ts", F.current_timestamp()))
report.write.mode("append").option("mergeSchema", "true").saveAsTable("dq.quality_report")
display(spark.table("dq.quality_report").filter(F.col("run_id") == run_id).orderBy("pass_pct"))'''),
("md", "## 5. Quarantine and the publish / halt decision"),
("py", '''quarantine = (checked.filter("NOT passed")
    .select("txn_id", "customer_id", "merchant_id", "amount", "currency", "status", "bank_code", "payment_method",
            "txn_start_ts", "txn_end_ts", "event_ts", "_source_file", "failed_rules")
    .withColumn("quarantine_status", F.lit("NEW"))
    .withColumn("quarantined_at", F.current_timestamp()))
quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("dq.payments_quarantine")
display(spark.table("dq.payments_quarantine").orderBy("txn_id"))
decision = "PUBLISH" if pass_pct >= THRESHOLD_PCT else "HALT"
print(f"Pass rate {pass_pct}% vs threshold {THRESHOLD_PCT}%  ->  {decision}")
if decision == "HALT":
    print("In a scheduled job this is where we stop the pipeline and alert the team (raise an exception).")'''),
("md", """## 6. Rejected-record workflow: fix, then reprocess
The merchant confirms that **T1020** was paid in INR (the file said `XYZ`). We correct it, mark it FIXED, and add it to `bronze.payments_corrections`.
Re-run notebook **04** afterwards: T1020 then appears in `silver.payments`."""),
("py", '''FIX_TXN = "T1020"
fix = spark.table("dq.payments_quarantine").filter(F.col("txn_id") == FIX_TXN)
if fix.count() == 0:
    print(FIX_TXN, "is not in quarantine (already fixed?)")
else:
    corrected = (spark.table("bronze.payments_raw")
        .filter((F.col("txn_id") == FIX_TXN) & F.col("_corrupt_record").isNull())
        .limit(1)
        .withColumn("currency", F.lit("INR"))
        .withColumn("event_ts", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("_source_file", F.lit("manual_correction: currency confirmed by merchant"))
        .withColumn("_ingest_ts", F.current_timestamp()))
    corrected.write.mode("append").saveAsTable("bronze.payments_corrections")
    spark.sql(f"""UPDATE dq.payments_quarantine
                  SET quarantine_status = 'FIXED - reprocess'
                  WHERE txn_id = '{FIX_TXN}'""")
    print(FIX_TXN, "corrected and queued for reprocessing")
display(spark.table("dq.payments_quarantine").groupBy("quarantine_status").count())
display(spark.table("bronze.payments_corrections").select("txn_id", "currency", "event_ts", "_source_file"))'''),
]

NOTEBOOKS = {"00_setup_and_data": NB00, "01_fundamentals": NB01, "02_bronze_ingestion": NB02,
             "03_delta_lake": NB03, "04_silver_transformation": NB04, "05_data_quality": NB05}
