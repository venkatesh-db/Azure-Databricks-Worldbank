import html, os
from PIL import Image, ImageDraw
D='/Users/venkatesh/.claude/projects/-Users-venkatesh-GenAI-Boeing/fc31b2a5-fb01-4445-95a6-1142786720a5/tool-results/mcp-claude-in-chrome-blob-'
O='/Users/venkatesh/WorldBank-DataAnalytics/Day1-Evidence'
os.makedirs(O+'/screenshots',exist_ok=True)
# name -> (source id, mask boxes in pixels)
S={
'01_before_empty':('1795627727390-ngohvq',[]),
'02_subscription':('1795626815255-q9x2dy',[(174,214,354,231)]),
'03_my_roles':('1795627579058-jq8ii8',[]),
'04_provider_databricks':('1795626874177-wcu1cl',[]),
'05_provider_identity':('1795627727390-5gywf3',[]),
'10_workspace_basics':('1795627902117-vw8xs7',[]),
'11_workspace_review':('1795627918963-b4zuqn',[]),
'12_workspace_deploying':('1795627949173-ecfhm3',[]),
'13_workspace_complete':('1795628052045-vx3npv',[]),
'14_workspace_active':('1795628069402-i3zzrz',[(274,221,455,238)]),
'20_connector_basics':('1795628052045-rzfa8v',[]),
'21_connector_trap_none':('1795628052045-3sm8ux',[]),
'22_connector_identity_on':('1795628084606-n69m7a',[]),
'23_connector_review':('1795628084606-7a6nto',[]),
'24_connector_complete':('1795628127040-f7d516',[]),
'25_connector_overview':('1795628308511-ej0d2y',[(304,202,485,218),(694,162,1036,179)]),
'30_storage_lrs':('1795628161442-cplfsr',[]),
'31_storage_basics':('1795628181193-o8349c',[]),
'32_storage_hns_off':('1795628185318-5japkk',[]),
'33_storage_hns_on':('1795628203790-hfqdw2',[]),
'34_storage_review':('1795628203790-myy5m3',[]),
'35_storage_security':('1795628203790-cspg70',[]),
'36_storage_complete':('1795628264655-l9dghr',[]),
'37_storage_overview':('1795628308511-8kwl90',[(309,210,493,226)]),
'40_after_three':('1795628308511-nolz5m',[]),
'41_databricks_terms':('1795628264655-t0paj1',[]),
'50_dbx_home':('1795629258567-awkjhz',[]),
'51_catalog':('1795629305419-62hhf0',[]),
'52_warehouses':('1795629305419-5y0jtq',[]),
'53_compute':('1795629305419-8y1to9',[]),
'54_admin_settings':('1795629339373-eqfejg',[]),
'55_workspace_catalog':('1795629339374-e5094l',[]),
'56_create_menu':('1795629339374-xfpsa2',[]),
'57_system_catalog':('1795629368070-dt2lbz',[]),
'58_metastore_rights':('1795629401539-2z3xvm',[]),
'60_notebooks':('1795668310202-n0jfzp',[]),
'61_compute_check':('1795668407120-tb5g66',[]),
'62_schemas':('1795668407120-f1ao9c',[]),
'63_files':('1795668407120-33erzb',[]),
'64_explore_volume':('1795668521435-ki0vjb',[]),
'65_schema_inference':('1795668531458-tili8w',[]),
'66_sql_same_answer':('1795668521435-6ycd0i',[]),
'67_read_files':('1795668521435-f0k859',[]),
'68_assessment':('1795668531458-kw9650',[]),
'70_bad_record_modes':('1795668689995-j7s1uu',[]),
'71_bronze_tables':('1795668689996-ses3l3',[]),
'72_bronze_audit':('1795668700508-o8vvju',[]),
'73_autoloader':('1795668700509-yim8s1',[]),
'80_delta_v0':('1795669317052-3seszh',[]),
'81_delta_merge':('1795669317052-fre8w2',[]),
'82_delta_enforcement':('1795669317052-g6x1o1',[]),
'83_delta_history':('1795668849825-ijfq8x',[]),
'84_delta_restore':('1795668849825-63nlv1',[]),
'85_bank_code_bug':('1795668833991-84k4w9',[]),
'90_silver_rejected':('1795668956966-vjbkq9',[]),
'91_silver_reconcile':('1795668956966-8oqsne',[]),
'92_silver_aggregate':('1795668956966-c750lr',[]),
'93_silver_rerun_reconcile':('1795669146861-qqfknc',[]),
'94_silver_rerun_rejected':('1795669146861-jfevwx',[]),
'95_dq_report':('1795669060066-zxe4m9',[]),
'96_dq_quarantine_decision':('1795669071551-90bhyj',[]),
'97_dq_fix_code':('1795669060066-ps3fac',[]),
'98_dq_correction':('1795669060066-nipvhs',[]),
'99_storage_role_missing':('1795629895203-tl0juh',[]),
}
for n,(src,boxes) in S.items():
    im=Image.open(D+src+'.jpg').convert('RGB'); d=ImageDraw.Draw(im)
    for b in boxes: d.rectangle(b,fill=(90,90,90))
    im.save(f'{O}/screenshots/{n}.png')
e=html.escape
def shots(*a):
    return '<div class="shots">'+''.join(f'<figure><a href="screenshots/{n}.png" target="_blank"><img src="screenshots/{n}.png" alt="{e(c)}" loading="lazy"></a><figcaption>{e(c)}</figcaption></figure>' for n,c in a)+'</div>'
def table(head,rows):
    return '<div class="tw"><table><tr>'+''.join(f'<th>{h}</th>' for h in head)+'</tr>'+''.join('<tr>'+''.join(f'<td>{c}</td>' for c in r)+'</tr>' for r in rows)+'</table></div>'
def step(no,title,time,tag,where,fields,why,verify,trap,cost,undo,sh):
    return f'''<section class="card" id="s{no}"><div class="sh"><span class="stepno">{no}</span><div><h3>{title}</h3><small>{time} &middot; {tag}</small></div><span class="pill ok">Done</span></div>
<p><b>Where to click:</b> {where}</p>{table(["Field","What I entered"],fields)}
<p><b>Why:</b> {why}</p><p><b>How to check it worked:</b> {verify}</p>
<p class="trap"><b>Watch out:</b> {trap}</p><p><b>Cost:</b> {cost}<br><b>Undo:</b> {undo}</p>{sh}</section>'''
steps=[
step(1,'Create the Databricks workspace','25 Nov 2026, about 23:02 IST','Module 1: working environment',
 'Portal search &rarr; <b>Azure Databricks</b> &rarr; <b>Create</b> &rarr; Basics &rarr; <b>Review + create</b> &rarr; <b>Create</b>',
 [['Subscription','Azure subscription 1'],['Resource group','rg-sukhada-test'],['Workspace name','dbw-payflow-lab'],['Region','Central India (form opened on East US)'],['Pricing tier','Premium (kept)'],['Workspace type','Serverless (kept)'],['Networking, Encryption, Security, Tags','Defaults kept']],
 'The workspace is where learners open notebooks, tables and SQL. Serverless needs no VM quota and no second (managed) resource group.',
 'Deployment says complete; the workspace Overview shows Status <b>Active</b>.',
 'The region may open on East US. After <b>Review + create</b>, the <b>Create</b> button appears in the same corner, so read the summary before clicking.',
 'No compute was started by this step. Serverless compute and SQL warehouses bill when used.',
 'Open dbw-payflow-lab &rarr; Delete. This permanently removes the workspace and its contents.',
 shots(('10_workspace_basics','Basics filled in'),('11_workspace_review','Validation succeeded'),('12_workspace_deploying','Deploying'),('13_workspace_complete','Deployment complete'),('14_workspace_active','Workspace is Active'))),
step(2,'Create the access connector','25 Nov 2026, 23:04 IST','Module 2: ADLS Gen2 integration',
 'Portal search &rarr; <b>Access Connector for Azure Databricks</b> &rarr; <b>Create</b> &rarr; Basics &rarr; <b>Managed Identity</b> tab &rarr; <b>Review + create</b> &rarr; <b>Create</b>',
 [['Resource group','rg-sukhada-test'],['Name','dbac-payflow-lab'],['Region','Central India'],['System assigned managed identity','On']],
 'The connector is the ID card Databricks shows to storage, so no storage key goes into a notebook.',
 'Review shows Identity type <b>SystemAssigned</b>; Overview shows State <b>Succeeded</b>.',
 'Going straight from Basics to Review showed Identity type <b>None</b>. A connector with no identity cannot be given a storage role. Open the Managed Identity tab first.',
 'No compute or data; not expected to bill.',
 'Open dbac-payflow-lab &rarr; Delete.',
 shots(('20_connector_basics','Basics filled in'),('21_connector_trap_none','The trap: Identity type None'),('22_connector_identity_on','Identity turned on'),('23_connector_review','Now SystemAssigned'),('24_connector_complete','Deployment complete'),('25_connector_overview','State Succeeded'))),
step(3,'Create the ADLS Gen2 storage account','25 Nov 2026, 23:07 IST','Module 2: ADLS Gen2 integration',
 'Portal search &rarr; <b>Storage accounts</b> &rarr; <b>Create</b> &rarr; Basics &rarr; <b>Advanced</b> &rarr; <b>Review + create</b> &rarr; <b>Create</b>',
 [['Resource group','rg-sukhada-test'],['Storage account name','stpayflowlab2611'],['Region','Central India'],['Primary service','Azure Blob Storage or Azure Data Lake Storage'],['Performance','Standard'],['Redundancy','LRS (form opened on GRS)'],['Advanced &rarr; Enable hierarchical namespace','Ticked'],['Other tabs','Defaults kept']],
 'This holds the raw payment files. Hierarchical namespace is what turns Blob storage into ADLS Gen2.',
 'Overview shows Hierarchical namespace <b>Enabled</b> and Replication <b>LRS</b>.',
 'Hierarchical namespace is <b>off</b> by default, and the default GRS costs more than a lab needs. The default also leaves account keys enabled and allows public network access from all networks (anonymous blob access is off), so use sample data only.',
 'Empty now. Storage bills for data stored and requests; lab files should cost very little.',
 'Open stpayflowlab2611 &rarr; Delete. This deletes every file in it.',
 shots(('31_storage_basics','Basics'),('30_storage_lrs','LRS selected'),('32_storage_hns_off','Default: namespace off'),('33_storage_hns_on','Namespace ticked'),('34_storage_review','Review'),('35_storage_security','Security defaults'),('36_storage_complete','Deployment complete'),('37_storage_overview','Hierarchical namespace Enabled'))),
step(4,'First Databricks sign-in (done by you)','25 Nov 2026, about 23:24 IST','Module 1: explore the workspace',
 'dbw-payflow-lab &rarr; <b>Launch Workspace</b> &rarr; <b>Continue with Microsoft Entra ID</b> &rarr; account setup &rarr; human check &rarr; home page',
 [['Account name and location','Entered by you; not recorded here'],['Suggested values','Sukhada Training Lab, India, marketing unticked'],['Human check','Solved by you, 3 rounds']],
 'The first person to open a new workspace accepts the terms and sets up the account.',
 'The home page shows <b>Welcome to Databricks</b> and the workspace name at the top right.',
 'Account name is required (the form says Required). The location may be pre-filled wrongly. If the human check fails, use Try again; it asks to match the number of rocks with the number shown.',
 'Signing in starts no compute.',
 'Not applicable.',
 shots(('41_databricks_terms','Sign up page'),('50_dbx_home','Databricks home page'),('51_catalog','Catalog'),('52_warehouses','No SQL warehouse yet'),('53_compute','Serverless compute listed'))),
step(5,'Import and run the 6 Day 1 notebooks on serverless compute','26 Nov 2026, 10:10-10:31 IST','All 5 modules',
 'Workspace &rarr; Home &rarr; &#8942; &rarr; <b>Import</b> &rarr; File &rarr; one .ipynb at a time &rarr; <b>Import</b>; open each notebook &rarr; <b>Run all</b> (00, 01, 02, 03, 04, 05, then 04 again)',
 [['Notebooks','00_setup_and_data, 01_fundamentals, 02_bronze_ingestion, 03_delta_lake, 04_silver_transformation, 05_data_quality'],
  ['Compute','Serverless (attached automatically)'],
  ['Schemas created','dbw_payflow_lab.landing, bronze, silver, dq'],
  ['Volumes created','landing.raw (6 source files + 1 incremental), landing.checkpoints'],
  ['Tables created','bronze: payments_raw, customers_raw, merchants_raw, bank_codes_raw, refunds_raw, payments_corrections, payments_autoloader; silver: payments, payments_rejected, payments_delta_demo; dq: source_assessment, quality_report, payments_quarantine'],
  ['Result','Every notebook: Finished running, all cells succeeded']],
 'The notebooks are the hands-on labs. Running them on the real workspace proves every task works, not just the simulator.',
 'Each notebook shows <b>Finished running N cells: N succeeded</b>. Catalog shows the schemas and tables above.',
 'Import shows a success message but the list does not refresh: reload the page before importing the next file. Use Import File (one file at a time). Reading CSV with read_files or inferSchema turns bank code 00 into the number 0, so notebook 03 uses schemaHints. The first copy of 03 (without that fix) was moved to Trash and re-imported.',
 'Serverless compute billed only while cells ran (about 20 minutes in total). Tables and files are tiny.',
 'DROP SCHEMA dbw_payflow_lab.landing CASCADE (and bronze, silver, dq); move the notebooks to Trash.',
 shots(('60_notebooks','6 notebooks imported'),('61_compute_check','Serverless compute check'),('62_schemas','Schemas and volumes'),('63_files','Source files landed'))),
]
EVID={
'Explore the workspace':['50_dbx_home','64_explore_volume'],'Create notebooks':['60_notebooks'],
'Read CSV and JSON data':['65_schema_inference','71_bronze_tables'],'Execute PySpark and SQL':['66_sql_same_answer','67_read_files'],
'Inspect schemas and data quality':['65_schema_inference','68_assessment'],
'Ingest payment transactions':['71_bronze_tables','72_bronze_audit'],'Ingest customer master':['71_bronze_tables'],'Ingest merchant master':['71_bronze_tables'],
'Ingest bank response codes':['71_bronze_tables'],'Ingest refund transactions':['71_bronze_tables'],'Create Bronze Delta tables':['71_bronze_tables','70_bad_record_modes','73_autoloader'],
'Convert raw data to Delta':['80_delta_v0'],'Correct invalid transactions':['81_delta_merge'],'Perform MERGE':['81_delta_merge'],
'Examine table history':['82_delta_enforcement','83_delta_history'],'Recover a previous version':['84_delta_restore'],'Test schema enforcement':['82_delta_enforcement'],
'Remove duplicates':['91_silver_reconcile'],'Standardize payment status':['81_delta_merge','92_silver_aggregate'],'Validate transaction amount':['90_silver_rejected'],
'Join customer and merchant':['92_silver_aggregate'],'Map bank-response codes':['91_silver_reconcile'],'Separate rejected records':['90_silver_rejected'],
'Calculate processing duration':['92_silver_aggregate'],
'Valid transaction ID':['95_dq_report'],'Positive amount':['95_dq_report'],'Supported currency':['95_dq_report'],'Valid customer and merchant':['95_dq_report'],
'Valid transaction status':['95_dq_report'],'Duplicate detection':['95_dq_report','96_dq_quarantine_decision'],'Missing bank-response code':['95_dq_report','96_dq_quarantine_decision']}
NB={'1':'01_fundamentals','2':'02_bronze_ingestion','3':'03_delta_lake','4':'04_silver_transformation','5':'05_data_quality'}
def links(t): return ' '.join(f'<a href="screenshots/{n}.png" target="_blank">{n[3:].replace("_"," ")}</a>' for n in EVID[t])
mods=[('1','Databricks fundamentals',['Explore the workspace','Create notebooks','Read CSV and JSON data','Execute PySpark and SQL','Inspect schemas and data quality']),
('2','Data ingestion and Bronze',['Ingest payment transactions','Ingest customer master','Ingest merchant master','Ingest bank response codes','Ingest refund transactions','Create Bronze Delta tables']),
('3','Delta Lake',['Convert raw data to Delta','Correct invalid transactions','Perform MERGE','Examine table history','Recover a previous version','Test schema enforcement']),
('4','Silver transformation',['Remove duplicates','Standardize payment status','Validate transaction amount','Join customer and merchant','Map bank-response codes','Separate rejected records','Calculate processing duration']),
('5','Data quality',['Valid transaction ID','Positive amount','Supported currency','Valid customer and merchant','Valid transaction status','Duplicate detection','Missing bank-response code'])]
n_tasks=sum(len(m[2]) for m in mods); assert n_tasks==31
ready=[
['<span class="pill ok">Ready</span>','1-3','Databricks workspace, Premium, Serverless','dbw-payflow-lab is Active','-'],
['<span class="pill ok">Ready</span>','1','ADLS Gen2 account and access connector','Both created','-'],
['<span class="pill ok">Ready</span>','1-3','First sign-in to Databricks','Home page opened','-'],
['<span class="pill no">Admin</span>','1','Storage role for the connector','Requested; rechecked 26 Nov 10:32 IST: still not on stpayflowlab2611','Owner: Kiran CV or ekkamit'],
['<span class="pill ok">Ready</span>','1-3','Workspace admin and Unity Catalog rights','Metastore grants CREATE CATALOG, CREATE EXTERNAL LOCATION and CREATE STORAGE CREDENTIAL to the workspace admins','-'],
['<span class="pill q">Unknown</span>','1-3','Serverless notebook and SQL warehouse actually start','Notebook serverless compute proven on 26 Nov (all Day 1 notebooks ran). No SQL warehouse yet (Day 3)','SQL warehouse needs your OK'],
['<span class="pill ok">Ready</span>','1','Sample data: payments, customers, merchants, bank codes, refunds','Written by notebook 00 into landing.raw','-'],
['<span class="pill ok">Ready</span>','1','Day 1 notebooks for all 31 tasks','Ran successfully on 26 Nov','-'],
['<span class="pill wait">To build</span>','2-3','Day 2 and Day 3 notebooks, pipeline, dashboard, jobs','Not written yet','Claude'],
['<span class="pill no">Admin</span>','2','A second user to test analyst access, masking and denied access','Only test-user-01 is available','Admin adds one analyst user'],
['<span class="pill q">Not tried</span>','2','Groups and a service principal','Manage buttons for Users, Groups and Service principals are available','Try when building Day 2'],
['<span class="pill q">Unknown</span>','2','Serverless Lakeflow pipeline','Docs list it as supported; not run','Try when building Day 2'],
['<span class="pill warn">Limit</span>','2','Caching, Spark UI, RDDs, classic clusters','Serverless has no Spark UI, RDDs or classic clusters, and DataFrame caching is a preview. Use the query profile; explain classic from the simulator','Trainer'],
['<span class="pill warn">Limit</span>','1-3','Continuous streaming triggers','Serverless supports AvailableNow; processingTime is not supported','Code must use AvailableNow'],
['<span class="pill no">You</span>','3','Windows PC with Power BI Desktop','Power BI Desktop runs on Windows only; this laptop is a Mac','Windows laptop or VM, plus a Power BI account'],
['<span class="pill no">Admin</span>','3','System tables for cost and audit','Checked: this user sees only ai and information_schema, not billing, access or query','Databricks account and metastore admin'],
['<span class="pill q">Unknown</span>','3','Budgets','Docs: account admins; workspace admins can budget their own workspaces in Governance Hub','Try when building Day 3'],
['<span class="pill no">Admin</span>','3','Seeing Azure cost','Current cost showed Unauthorized','Cost Management Reader role'],
['<span class="pill warn">Limit</span>','3','Serverless vs classic comparison','Cannot be run live in a Serverless workspace','Simulator, or an extra Hybrid workspace'],
]
css=''':root{--bg:#f4f6fa;--card:#fff;--ink:#1b2333;--mut:#5d6778;--line:#dde2ea;--navy:#0b2545;--ok:#1a7a42;--no:#b3390b;--gold:#8a5a00;--blue:#1f5fbf}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:17px/1.5 system-ui,-apple-system,Segoe UI,sans-serif}
header{background:var(--navy);color:#fff;padding:20px 26px}header h1{margin:0;font-size:29px}header p{margin:4px 0 0}
nav{position:sticky;top:0;background:#fff;border-bottom:1px solid var(--line);padding:10px 20px;display:flex;gap:8px;flex-wrap:wrap;z-index:5}
nav a{border:2px solid var(--line);border-radius:24px;padding:5px 13px;text-decoration:none;color:var(--navy);font-size:15px}
main{max-width:1250px;margin:0 auto;padding:18px}h2{margin:26px 0 8px;scroll-margin-top:70px}h3{margin:0}
.card{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px;margin:12px 0}
.sh{display:flex;gap:12px;align-items:center}.sh>div{flex:1}.sh small{color:var(--mut)}
.stepno{background:var(--navy);color:#fff;border-radius:50%;width:38px;height:38px;display:grid;place-items:center;font-weight:800;flex:none}
.pill{border-radius:6px;padding:2px 9px;font-size:13px;font-weight:700;color:#fff;white-space:nowrap;background:var(--mut)}
.pill.ok{background:var(--ok)}.pill.no{background:var(--no)}.pill.wait{background:var(--blue)}.pill.warn{background:var(--gold)}
.tw{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:15px}th{background:var(--navy);color:#fff;text-align:left;padding:7px 9px}td{border-bottom:1px solid var(--line);padding:7px 9px;vertical-align:top}
.trap{background:#fff4dc;border-left:5px solid var(--gold);border-radius:8px;padding:8px 12px}
.shots{display:grid;grid-template-columns:repeat(auto-fill,minmax(270px,1fr));gap:12px;margin-top:12px}figure{margin:0}img{width:100%;border:1px solid var(--line);border-radius:8px;display:block}figcaption{font-size:14px;color:var(--mut)}
.msg{background:#eef4ff;border-left:5px solid var(--blue);border-radius:8px;padding:10px 14px}@media print{nav{display:none}.card{break-inside:avoid}}'''
page=f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Day 1 Azure Evidence</title><style>{css}</style></head><body>
<header><h1>Day 1 Azure evidence</h1><p>Every change made in the Azure portal and Databricks as test-user-01, and the proof that each Day 1 lab works, so you can repeat it by hand. Last updated 26 Nov 2026.</p></header>
<nav><a href="#now">Status</a><a href="#changes">Changes made</a><a href="#admin">Admin request</a><a href="#ready">Day 1-3 readiness</a><a href="#tasks">Day 1 tasks</a><a href="#checks">Checks only</a></nav><main>
<h2 id="now">Status now</h2><div class="card"><p><b>All {n_tasks} Day 1 hands-on tasks ran successfully on Databricks serverless compute (26 Nov 2026).</b> Still open: the ADLS Gen2 connection (topic in Module 2), because the storage role for the connector has not been granted yet.</p>{shots(('01_before_empty','Before: no resources'),('40_after_three','After: three resources'),('50_dbx_home','Databricks is open'),('99_storage_role_missing','Storage role still missing (rechecked 26 Nov)'))}
<p>The subscription ID is masked. No password is stored on this page.</p></div>
<h2 id="changes">Changes made, in order</h2>{''.join(steps)}
<h2 id="admin">Admin request: storage role (not done)</h2><div class="card"><div class="msg">Please give the <b>managed identity</b> of access connector <b>dbac-payflow-lab</b> the role <b>Storage Blob Data Contributor</b> on storage account <b>stpayflowlab2611</b>, both in <b>rg-sukhada-test</b>.</div>
<p><b>Steps for the Owner:</b> stpayflowlab2611 &rarr; Access Control (IAM) &rarr; Add role assignment &rarr; Storage Blob Data Contributor &rarr; Managed identity &rarr; Access connector for Azure Databricks &rarr; dbac-payflow-lab &rarr; Review + assign.</p></div>
<h2 id="ready">Readiness for Day 1, 2 and 3</h2><div class="card">{table(['Status','Day','Needed','What we know','Who or next step'],ready)}</div>
<h2 id="tasks">Day 1 hands-on tasks ({n_tasks})</h2><div class="card">{table(['Module','Task','Evidence (notebook and screenshots)'],[[f'{m[0]}. {m[1]}',t,'<span class="pill ok">Done</span> '+NB[m[0]]+'<br><small>'+links(t)+'</small>'] for m in mods for t in m[2]])}</div>
<h2 id="checks">Checks only (nothing changed)</h2><div class="card">{shots(('02_subscription','Subscription active'),('03_my_roles','Contributor and Storage Blob Data Contributor'),('04_provider_databricks','Databricks provider registered'),('05_provider_identity','Managed Identity provider registered'),('58_metastore_rights','Unity Catalog rights'),('55_workspace_catalog','Workspace catalog, owned by workspace admins'),('56_create_menu','Create menu'),('54_admin_settings','Workspace admin settings'),('57_system_catalog','System tables visible'))}</div>
</main></body></html>'''
open(O+'/day1_evidence.html','w').write(page); print('ok',len(S),'shots',n_tasks,'tasks')
