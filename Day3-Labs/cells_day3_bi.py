"""Day 3 Module 2: Power BI on the Gold layer (connect, model, report, validate, refresh, security)."""

CONNECT_PY = '''# Connection details for Power BI. Copy the two values printed at the end.
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
wh = next((x for x in w.warehouses.list() if x.name == "wh-payflow-lab"), None) or next(iter(w.warehouses.list()), None)
assert wh is not None, "Create a SQL warehouse first (Day 3 · 01, section 0)."
odbc = getattr(wh, "odbc_params", None)
host = getattr(odbc, "hostname", None) or w.config.host.replace("https://", "")
path = getattr(odbc, "path", None) or f"/sql/1.0/warehouses/{wh.id}"
print("Warehouse      :", wh.name, "| state:", wh.state)
print("Server hostname:", host)
print("HTTP path      :", path)
print("Catalog        : dbw_payflow_lab   Schema: gold")'''

TOTALS_SQL = """-- Power BI card values must match these exactly
SELECT COUNT(*)                                                  AS transactions,
       ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount END), 2) AS total_success_value,
       ROUND(100.0 * COUNT_IF(status = 'SUCCESS') / COUNT(*), 2)  AS success_rate_pct,
       ROUND(100.0 * COUNT_IF(status = 'FAILED') / COUNT(*), 2)   AS failure_rate_pct
FROM gold.fact_transactions;"""

BANK_SQL = """-- Bank table in Power BI. percentile() is exact, like DAX PERCENTILE.INC, so P95 should match to 0.1 s.
SELECT b.bank_name,
       COUNT(*)                                                    AS transactions,
       ROUND(100.0 * COUNT_IF(f.status = 'FAILED') / COUNT(*), 2)  AS failure_rate_pct,
       ROUND(percentile(f.processing_seconds, 0.95), 2)            AS p95_exact,
       approx_percentile(f.processing_seconds, 0.95)               AS p95_approx
FROM gold.fact_transactions f
JOIN gold.dim_bank b ON f.bank_sk = b.bank_sk
GROUP BY b.bank_name
ORDER BY failure_rate_pct DESC;"""

REFUND_SQL = """-- Refund % (refunds / successful transactions) for the refund card
SELECT (SELECT COUNT(*) FROM gold.fact_refunds)                                     AS refunds,
       (SELECT COUNT(*) FROM gold.fact_transactions WHERE status = 'SUCCESS')        AS successful,
       ROUND(100.0 * (SELECT COUNT(*) FROM gold.fact_refunds)
             / (SELECT COUNT(*) FROM gold.fact_transactions WHERE status = 'SUCCESS'), 2) AS refund_pct;"""

DAX = """Total Value     = CALCULATE ( SUM ( fact_transactions[amount] ), fact_transactions[status] = "SUCCESS" )
Transactions    = COUNTROWS ( fact_transactions )
Successful      = CALCULATE ( [Transactions], fact_transactions[status] = "SUCCESS" )
Success Rate %  = DIVIDE ( [Successful], [Transactions] ) * 100
Failure Rate %  = DIVIDE ( CALCULATE ( [Transactions], fact_transactions[status] = "FAILED" ), [Transactions] ) * 100
P95 Seconds     = PERCENTILE.INC ( fact_transactions[processing_seconds], 0.95 )
Refund %        = DIVIDE ( COUNTROWS ( fact_refunds ), [Successful] ) * 100"""

NB02 = [
("md", """# Day 3 · 02 · Power BI on the Gold layer
**Syllabus Module 2.** Topics: connecting Power BI to Databricks, SQL warehouse connectivity, Import versus DirectQuery,
semantic modelling, dataset refresh, performance, security propagation.
**Hands-on:** connect Power BI to Gold, build a payment-performance report, add filters and drill-down,
validate totals against Databricks SQL, configure refresh.
**Outcome:** a business-facing Power BI report whose numbers match Databricks.

**You need:** Power BI Desktop (Windows only), the SQL warehouse from notebook 01, and the Day 2 Gold tables.
**No Windows PC or no Power BI licence?** Do sections 1, 5 and 7 here and follow sections 2 to 4 on the trainer's screen.
The Module 1 dashboard covers the same report inside Databricks."""),
("md", "## 1. Get the connection details"),
("pydbx", CONNECT_PY),
("md", """## 2. Connect (two ways)
**A. Partner Connect (fastest):** in Databricks, **Marketplace → Partner Connect → Power BI** → choose the warehouse →
**Download connection file**. Opening the `.pbids` file starts Power BI Desktop already pointed at the warehouse.

**B. By hand:** Power BI Desktop → **Get data** → search **Azure Databricks** → paste *Server hostname* and *HTTP path* →
under Advanced options set catalog `dbw_payflow_lab` → choose **Import** or **DirectQuery** (section 3) →
sign in with **Microsoft Entra ID** (your work account) → Navigator: tick `gold.fact_transactions`, `gold.fact_refunds`,
`gold.dim_bank`, `gold.dim_merchant`, `gold.dim_customer`, `gold.dim_date` → **Load**.
Use the **Azure Databricks** connector, not the generic one: it supports Entra ID sign-in and DirectQuery."""),
("md", """## 3. Import or DirectQuery?
| | Import | DirectQuery |
|---|---|---|
| Where data lives | Copied into the Power BI model | Stays in Databricks; every visual sends SQL to the warehouse |
| Speed for users | Fastest | Depends on the warehouse |
| Freshness | As of the last refresh | Live |
| Size limit | Model size limits apply | None in Power BI |
| Who sees what | Whatever the refresh account could read (add Power BI RLS) | With SSO, each viewer's own Unity Catalog permissions |
| Warehouse cost | Only during refresh | While people use the report |

**For this lab:** start with **Import** (20,000 rows is small). Then switch `fact_transactions` to DirectQuery and keep the
dimensions as **Dual**, a composite model: big facts stay live, small dimensions stay fast."""),
("md", f"""## 4. Model and report
**Relationships (Model view)**, all many-to-one, single direction, from fact to dimension:
`fact_transactions[bank_sk] → dim_bank[bank_sk]`, `[merchant_sk] → dim_merchant`, `[customer_sk] → dim_customer`,
`[date_sk] → dim_date`; `fact_refunds[merchant_sk] → dim_merchant`, `fact_refunds[date_sk] → dim_date`.
Mark `dim_date` as the date table (column `calendar_date`).

**Measures** (New measure, one per line):
```
{DAX}
```
**Report page "Payment performance":**
- Cards: Total Value, Transactions, Success Rate %, Refund %.
- Clustered bar: `dim_bank[bank_name]` × Failure Rate %, with P95 Seconds in the tooltip.
- Line: `dim_date[calendar_date]` × Transactions and Failure Rate %.
- Table: merchant name, category, Total Value, Success Rate %.
- Slicers: bank name, payment method, date range.
- **Drill-down:** build a hierarchy *category → merchant_name* and put it on a bar chart; turn on drill mode
  and click *Travel* to see its merchants. **Drill-through:** a second page filtered by bank, opened by right-clicking a bank bar."""),
("md", "## 5. Validate: Power BI must show these numbers\nWrite them down, then compare with the cards and the bank table. Any difference is a modelling mistake (usually a wrong relationship or a missing status filter)."),
("sql", TOTALS_SQL),
("sql", BANK_SQL),
("sql", REFUND_SQL),
("md", """## 6. Publish and refresh
1. **Publish** to a Power BI workspace.
2. In the Power BI service: semantic model → **Settings → Data source credentials** → OAuth2 with your Entra ID account.
3. **Import:** turn on **Scheduled refresh** (for example daily 07:30, after the 02:00 job and the 07:00 dashboard snapshot).
   Each refresh starts the SQL warehouse; it stops again after its auto-stop time.
4. **DirectQuery:** no refresh is needed. Instead, set *Report viewers can only access this data source with their own
   Power BI identities using DirectQuery* (single sign-on), so Unity Catalog applies each viewer's permissions and masks.

## 7. Performance and security checklist
- Point Power BI at **Gold**, never Silver or Bronze.
- Use a **serverless SQL warehouse** with auto stop; size it up only if DirectQuery visuals queue at 09:00.
- Keep visuals per page low: each DirectQuery visual is one SQL query.
- Import mode stores a copy of the data inside Power BI: Unity Catalog masks no longer apply to people who open the report.
  Use DirectQuery with SSO, or recreate the rules as Power BI row-level security.
- Check the warehouse's **Query history**: every Power BI visual shows up there with its duration.

**Evidence to capture:** the report page, the drill-down, the validation numbers side by side, the refresh settings."""),
]

NOTEBOOKS = {"d3_02_power_bi": NB02}
