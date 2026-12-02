/* tool.js: Experience 1 (workspace simulator with missions) and Experience 3 (concept spotlight on the screen). */
(function () {
  'use strict';
  const { esc } = M1;
  const HOST = 'adb-1234567890123456.7.azuredatabricks.net';
  const files = PAYFLOW.files;
  const kb = (n) => (n >= 1024 ? (n / 1024).toFixed(1) + ' KB' : n + ' B');
  const fileList = () => Object.entries(files).map(([p, f]) => ({ path: p, name: p.split('/').pop(), size: f.text.length, mtime: f.mtime }));
  const when = (ms) => new Date(ms).toLocaleString('en-GB', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' });

  /* =================== Experience 1: workspace tour =================== */
  M1.reg('tool', {
    n: 1, title: 'Tool experience', sub: 'Walk the workspace',
    init() {
      const app = document.getElementById('app');
      const S = { page: 'workspace', open: { dbw_payflow_lab: true }, sel: null, nb: false, cluster: 'TERMINATED', wh: 'STOPPED', whTab: 'overview', compTab: 'serverless' };
      let nbObj = null; const nbHost = document.createElement('div');
      const missions = M1.Missions(document.getElementById('toolMissions'), document.getElementById('toolScore'), 'tool', [
        { id: 'files', title: "Find today's landing files", text: 'Catalog → dbw_payflow_lab → landing → Volumes → raw.', show: () => go('catalog', 'nav-catalog') },
        { id: 'preview', title: 'Preview payments.csv', text: 'Open the file inside the raw volume and look at the first rows. Spot anything odd?', show: () => { S.open.landing = true; S.open.vols = true; go('catalog', 'nav-catalog'); } },
        { id: 'compute', title: 'Feel the difference in compute', text: 'Compute → All-purpose compute → start payflow-classic. Compare the wait with serverless.', show: () => { S.compTab = 'classic'; go('compute', 'nav-compute'); } },
        { id: 'warehouse', title: 'Find what Power BI will connect to', text: 'SQL Warehouses → wh-payflow-lab → Connection details.', show: () => go('warehouses', 'nav-wh') },
        { id: 'notebook', title: 'Create a notebook', text: 'Workspace → Create → Notebook. It is saved in your user folder.', show: () => go('workspace', 'nav-ws') },
        { id: 'run', title: 'Run your first cell on serverless', text: 'Open the notebook and press ▶ Run on the first cell.', show: () => (S.nb ? go('notebook') : go('workspace', 'nav-ws')) },
      ]);
      const urlFor = () => ({
        workspace: '/browse/folders/Users/trainee@payflow.in', catalog: '/explore/data/dbw_payflow_lab' + (S.sel ? '/' + S.sel.replace(/^\/Volumes\/dbw_payflow_lab\//, '') : ''),
        compute: '/compute/' + (S.compTab === 'classic' ? 'interactive' : 'serverless'), warehouses: '/sql/warehouses/wh-payflow-lab', jobs: '/jobs', notebook: '/editor/notebooks/payflow-first-look',
      }[S.page]);
      function go(page, flash) {
        S.page = page; render();
        if (flash) { const b = app.querySelector('#' + flash); if (b) { b.animate([{ boxShadow: '0 0 0 0 var(--spark)' }, { boxShadow: '0 0 0 6px transparent' }], { duration: 700, iterations: 3 }); } }
      }
      const NAV = [['nav-new', '+ New', 'new'], ['nav-ws', 'Workspace', 'workspace'], ['nav-catalog', 'Catalog', 'catalog'], ['nav-jobs', 'Jobs & Pipelines', 'jobs'], ['nav-compute', 'Compute', 'compute'], ['grp', 'SQL'], ['nav-wh', 'SQL Warehouses', 'warehouses']];
      function render() {
        app.innerHTML = `<div class="bar"><span class="ws">dbw-payflow-lab</span><span class="url">https://${HOST}${urlFor()}</span><span class="pill">trainee@payflow.in</span></div>
          <div class="body"><nav class="side" aria-label="Workspace">${NAV.map((n) => (n[0] === 'grp' ? `<div class="grp">${n[1]}</div>` :
            `<button class="nav ${n[2] === 'new' ? 'new' : ''}" id="${n[0]}" data-go="${n[2]}" ${S.page === n[2] || (S.page === 'notebook' && n[2] === 'workspace') ? 'aria-current="page"' : ''}>${n[1]}</button>`)).join('')}</nav>
          <div class="main">${PAGES[S.page]()}</div></div>`;
        app.querySelectorAll('[data-go]').forEach((b) => b.addEventListener('click', () => {
          if (b.dataset.go === 'new') { S.page = 'workspace'; render(); const m = app.querySelector('#createBtn'); if (m) m.click(); return; }
          go(b.dataset.go);
        }));
        WIRE[S.page] && WIRE[S.page]();
      }
      const PAGES = {
        workspace: () => `<div class="crumbs">Workspace › Users › trainee@payflow.in</div>
          <div class="row" style="justify-content:space-between;margin-bottom:10px"><h3>trainee@payflow.in</h3>
          <div class="menu"><button class="btn" id="createBtn">Create ▾</button><div class="pop" hidden id="createPop"><button data-c="nb">Notebook</button><button data-c="folder">Folder</button><button data-c="query">Query</button></div></div></div>
          <div class="tw"><table class="t"><thead><tr><th>Name</th><th>Type</th><th>Owner</th></tr></thead><tbody>
          ${S.nb ? '<tr><td><button class="nav" data-open-nb style="padding:0">PayFlow – first look</button></td><td>Notebook</td><td>trainee</td></tr>' : ''}
          ${S.folder ? '<tr><td>day1</td><td>Folder</td><td>trainee</td></tr>' : ''}
          ${!S.nb && !S.folder ? '<tr><td colspan="3" class="null">This folder is empty. Use Create to add a notebook.</td></tr>' : ''}</tbody></table></div>
          <p class="muted small" style="margin-top:10px">Your home folder is private. The lab notebooks (00_setup_and_data … 05_data_quality) are imported here on the training day.</p>`,
        catalog: () => {
          const tb = (lvl, key, ico, label, extra = '') => `<button class="lvl${lvl}" data-key="${key}" ${extra}><span class="ico ${ico}">${{ cat: 'C', sch: 'S', vol: 'V', file: 'F', grp: '▸' }[ico]}</span>${label}</button>`;
          let tree = tb(0, 'dbw_payflow_lab', 'cat', '<b>dbw_payflow_lab</b>');
          if (S.open.dbw_payflow_lab) {
            tree += tb(1, 'landing', 'sch', 'landing');
            if (S.open.landing) {
              tree += tb(2, 'vols', 'grp', 'Volumes');
              if (S.open.vols) {
                tree += tb(3, 'raw', 'vol', 'raw');
                if (S.open.raw) tree += fileList().map((f) => `<button class="lvl3" style="padding-left:72px" data-file="${f.path}"><span class="ico file">F</span>${f.name}</button>`).join('');
              }
            }
            ['bronze', 'silver', 'gold', 'default'].forEach((s) => { tree += tb(1, 'schema:' + s, 'sch', s); });
          }
          tree += tb(0, 'samples', 'cat', 'samples') + tb(0, 'system', 'cat', 'system');
          return `<div class="crumbs">Catalog Explorer</div><div class="split2" style="grid-template-columns:240px minmax(0,1fr)"><div class="tree" role="tree">${tree}</div><div>${catDetail()}</div></div>`;
        },
        compute: () => `<div class="crumbs">Compute</div><div class="chips" style="margin-bottom:12px">
            <button class="chip" data-ct="serverless" aria-pressed="${S.compTab === 'serverless'}">Serverless</button><button class="chip" data-ct="classic" aria-pressed="${S.compTab === 'classic'}">All-purpose compute</button></div>
          ${S.compTab === 'serverless' ? `<div class="compute-card"><div class="row" style="justify-content:space-between"><h3>Serverless compute</h3><span class="status run"><i></i>Ready</span></div>
            <p>Notebooks, jobs and pipelines in this workspace use serverless compute. There is no cluster to create, size or start: Databricks keeps a pool warm and attaches you in seconds.</p>
            <dl class="kv"><dt>Start time</dt><dd>About 5–10 seconds</dd><dt>You manage</dt><dd>Nothing (no VM sizes, no autoscaling settings)</dd><dt>You pay for</dt><dd>DBUs while your code runs</dd><dt>Runs in</dt><dd>Databricks serverless compute plane, Central India</dd></dl></div>` :
            `<div class="compute-card"><div class="row" style="justify-content:space-between"><h3>payflow-classic</h3><span class="status ${S.cluster === 'RUNNING' ? 'run' : S.cluster === 'PENDING' ? 'pend' : ''}"><i></i>${S.cluster === 'PENDING' ? 'Pending · ' + (S.cdown || '') : S.cluster === 'RUNNING' ? 'Running' : 'Terminated'}</span></div>
            <dl class="kv"><dt>Databricks Runtime</dt><dd>15.4 LTS (Apache Spark 3.5)</dd><dt>Driver</dt><dd>Standard_D4ds_v5 · 4 cores · 16 GB</dd><dt>Workers</dt><dd>2–6 × Standard_D4ds_v5 (autoscaling)</dd><dt>Auto-terminate</dt><dd>After 20 minutes idle</dd><dt>Runs in</dt><dd>VMs in your own Azure subscription</dd></dl>
            <div class="row">${S.cluster === 'TERMINATED' ? '<button class="btn" id="startCl">Start</button>' : S.cluster === 'RUNNING' ? '<button class="btn quiet" id="stopCl">Terminate</button>' : '<button class="btn" disabled>Starting…</button>'}
            <span class="muted small">Classic clusters must boot VMs first. This demo compresses about 4 minutes into 8 seconds.</span></div></div>`}`,
        warehouses: () => `<div class="crumbs">SQL Warehouses › wh-payflow-lab</div><div class="compute-card">
          <div class="row" style="justify-content:space-between"><h3>wh-payflow-lab</h3><span class="status ${S.wh === 'RUNNING' ? 'run' : S.wh === 'STARTING' ? 'pend' : ''}"><i></i>${S.wh === 'RUNNING' ? 'Running' : S.wh === 'STARTING' ? 'Starting' : 'Stopped'}</span></div>
          <div class="chips"><button class="chip" data-wt="overview" aria-pressed="${S.whTab === 'overview'}">Overview</button><button class="chip" data-wt="conn" aria-pressed="${S.whTab === 'conn'}">Connection details</button></div>
          ${S.whTab === 'overview' ? `<dl class="kv"><dt>Type</dt><dd>Serverless</dd><dt>Cluster size</dt><dd>2X-Small (4 DBU per hour)</dd><dt>Auto stop</dt><dd>After 10 minutes idle</dd><dt>Scaling</dt><dd>Min 1, max 1 cluster</dd><dt>Used by</dt><dd>SQL editor, dashboards, alerts, Power BI (Day 3)</dd></dl>
            <div class="row">${S.wh === 'STOPPED' ? '<button class="btn" id="whStart">Start</button>' : S.wh === 'RUNNING' ? '<button class="btn quiet" id="whStop">Stop</button>' : ''}</div>` :
            `<dl class="kv"><dt>Server hostname</dt><dd>${HOST}</dd><dt>Port</dt><dd>443</dd><dt>Protocol</dt><dd>HTTPS</dd><dt>HTTP path</dt><dd>/sql/1.0/warehouses/7a1c3e9b2d4f5061</dd></dl>
            <p class="note">Power BI Desktop asks for exactly these two values: <b>Server hostname</b> and <b>HTTP path</b>. Sign-in uses Microsoft Entra ID.</p>`}</div>`,
        jobs: () => `<div class="crumbs">Jobs &amp; Pipelines</div><div class="note"><h3>No jobs yet</h3><p>On Day 3 you will build <code>payflow_daily_workflow</code> here: ingest → validate → Silver → Gold → quality checks → refresh dashboard → notify.</p></div>`,
        notebook: () => '<div id="nbSlot"></div>',
      };
      function catDetail() {
        if (!S.sel) return '<div class="note">Pick something in the tree. A <b>catalog</b> holds <b>schemas</b>; a schema holds tables and <b>volumes</b>; a volume holds files.</div>';
        if (S.sel.startsWith('schema:')) {
          const s = S.sel.slice(7);
          return `<h3>dbw_payflow_lab.${s}</h3><p class="muted" style="margin:6px 0 10px">Schema · owner trainee@payflow.in</p><div class="note">No tables yet. ${{ bronze: 'Module 2 writes the raw Delta tables here.', silver: 'Module 4 writes cleaned and joined tables here.', gold: 'Day 2 builds the business model here.', default: 'Created automatically with every catalog.' }[s]}</div>`;
        }
        if (S.sel === 'raw') {
          return `<h3>dbw_payflow_lab.landing.raw</h3><p class="muted" style="margin:6px 0 10px">Managed volume · path <code>/Volumes/dbw_payflow_lab/landing/raw</code></p>
            <div class="tw"><table class="t"><thead><tr><th>Name</th><th>Size</th><th>Last modified</th></tr></thead><tbody>${fileList().map((f) => `<tr><td><button class="nav" style="padding:0" data-file="${f.path}">${f.name}</button></td><td class="num">${kb(f.size)}</td><td>${when(f.mtime)}</td></tr>`).join('')}</tbody></table></div>
            <p class="muted small" style="margin-top:8px">A volume is a governed folder for files. Delta tables come later; these are the raw files exactly as the banks sent them.</p>`;
        }
        const f = files[S.sel];
        if (f) {
          const name = S.sel.split('/').pop();
          if (name.endsWith('.csv')) {
            const lines = f.text.split('\n').slice(0, 11).map((l) => l.split(','));
            return `<h3>${name}</h3><p class="muted" style="margin:6px 0 10px">${kb(f.text.length)} · ${f.text.split('\n').length - 2} data lines · preview of the first 10</p><div class="tw"><table class="t"><thead><tr>${lines[0].map((h) => `<th>${esc(h)}</th>`).join('')}</tr></thead><tbody>${lines.slice(1).map((r) => '<tr>' + r.map((v) => (v === '' ? '<td class="null">empty</td>' : `<td>${esc(v)}</td>`)).join('') + '</tr>').join('')}</tbody></table></div><p class="say" style="margin-top:10px"><b>Look closely:</b> everything in a CSV is text. The file cannot tell Spark that <code>amount</code> is a number. That is why schemas matter.</p>`;
          }
          return `<h3>${name}</h3><p class="muted" style="margin:6px 0 10px">${kb(f.text.length)} · JSON</p><pre class="o-text" style="white-space:pre-wrap">${esc(f.text.slice(0, 700))}…</pre><p class="say" style="margin-top:10px"><b>Look closely:</b> ${name === 'customers.json' ? 'one big JSON array over many lines. Spark needs <code>multiLine</code> to read this one.' : 'one JSON object per line (JSON Lines), the shape Spark reads by default. Note the nested <code>address</code>.'}</p>`;
        }
        return '';
      }
      const WIRE = {
        workspace() {
          const btn = app.querySelector('#createBtn'), pop = app.querySelector('#createPop');
          btn.addEventListener('click', () => { pop.hidden = !pop.hidden; });
          pop.querySelectorAll('button').forEach((b) => b.addEventListener('click', () => {
            pop.hidden = true;
            if (b.dataset.c === 'nb') { S.nb = true; missions.complete('notebook', 'Created "PayFlow – first look" in your folder'); go('notebook'); }
            else if (b.dataset.c === 'folder') { S.folder = true; render(); }
            else M1.toast('Queries live in the SQL editor (Day 3).');
          }));
          const o = app.querySelector('[data-open-nb]'); if (o) o.addEventListener('click', () => go('notebook'));
        },
        catalog() {
          app.querySelectorAll('[data-key]').forEach((b) => b.addEventListener('click', () => {
            const k = b.dataset.key;
            if (k.startsWith('schema:')) S.sel = k;
            else if (k === 'raw') { S.open.raw = !S.open.raw; S.sel = 'raw'; missions.complete('files', '5 files in /Volumes/dbw_payflow_lab/landing/raw'); }
            else if (k === 'samples' || k === 'system') { M1.toast(k === 'system' ? 'system holds billing and audit tables (Day 3, needs an admin grant).' : 'samples holds Databricks demo datasets.'); return; }
            else S.open[k] = !S.open[k];
            render();
          }));
          app.querySelectorAll('[data-file]').forEach((b) => b.addEventListener('click', () => {
            S.sel = b.dataset.file; render();
            if (S.sel.endsWith('payments.csv')) missions.complete('preview', 'Saw 11 text columns, some empty values');
          }));
        },
        compute() {
          app.querySelectorAll('[data-ct]').forEach((b) => b.addEventListener('click', () => { S.compTab = b.dataset.ct; render(); }));
          const st = app.querySelector('#startCl');
          if (st) st.addEventListener('click', () => {
            S.cluster = 'PENDING'; let s = 8;
            const tick = () => {
              S.cdown = ['Requesting VMs', 'Booting VMs', 'Installing runtime', 'Starting Spark'][Math.min(3, Math.floor((8 - s) / 2))] + ' (' + Math.round((s / 8) * 4 * 60) + ' s left)';
              if (S.page === 'compute') render();
              if (s-- > 0) setTimeout(tick, 1000);
              else { S.cluster = 'RUNNING'; if (S.page === 'compute') render(); missions.complete('compute', 'Classic: ~4 min to start. Serverless: ~5 s.'); }
            };
            tick();
          });
          const sp = app.querySelector('#stopCl'); if (sp) sp.addEventListener('click', () => { S.cluster = 'TERMINATED'; render(); });
        },
        warehouses() {
          app.querySelectorAll('[data-wt]').forEach((b) => b.addEventListener('click', () => {
            S.whTab = b.dataset.wt; render();
            if (S.whTab === 'conn') missions.complete('warehouse', 'Server hostname + HTTP path');
          }));
          const a = app.querySelector('#whStart'); if (a) a.addEventListener('click', () => { S.wh = 'STARTING'; render(); setTimeout(() => { S.wh = 'RUNNING'; if (S.page === 'warehouses') render(); }, 3000); });
          const b = app.querySelector('#whStop'); if (b) b.addEventListener('click', () => { S.wh = 'STOPPED'; render(); });
        },
        notebook() {
          const slot = app.querySelector('#nbSlot');
          if (!nbObj) {
            nbObj = new NB.Notebook(nbHost, {
              id: 'toolnb', title: 'PayFlow – first look', session: new PYSPARK.Session(PAYFLOW.files),
              cells: ['# Which Spark version is this compute running?\nspark.version', '# What landed in the lake today?\ndisplay(dbutils.fs.ls("/Volumes/dbw_payflow_lab/landing/raw"))'],
              onRun: (res) => { if (!res.error) missions.complete('run', 'Connected to serverless and ran a cell'); },
            });
          }
          slot.appendChild(nbHost);
        },
      };
      render();
    },
  });

  /* =================== Experience 3: concept + tool =================== */
  const CONNECT = [
    { k: 'Control plane', spots: ['url', 'side'], what: 'The whole web page you are looking at (workspace, notebook editor, catalog, job scheduler) is served by the <b>control plane</b>, run by Databricks.', check: 'Look at the address bar: <code>adb-…azuredatabricks.net</code> is the control plane of your workspace.', code: null },
    { k: 'Compute plane', spots: ['compute', 'navcompute'], what: 'Your code does not run in the browser or the control plane. It runs on <b>compute</b>: serverless (managed by Databricks) or classic clusters (VMs in your subscription).', check: 'Top right of every notebook: the compute selector. Green dot = attached.', code: 'spark.version' },
    { k: 'Driver and executors', spots: ['jobs'], what: 'When an action runs, the <b>driver</b> splits the work into a job, stages and tasks, and the <b>executors</b> run the tasks.', check: 'Expand <b>(n) Spark Jobs</b> under a cell: each stage shows how many tasks ran.', code: 'df.count()' },
    { k: 'Partitions', spots: ['jobs', 'cell2'], what: 'Data is split into <b>partitions</b>. One task processes one partition, so tasks per stage = partitions.', check: 'Stage line “1/1 tasks” means one partition. Check it in code.', code: 'df.rdd.getNumPartitions()' },
    { k: 'Lazy evaluation', spots: ['cell1', 'cell1out'], what: 'Transformations only build a plan. The cell that defines <code>df</code> returns instantly with a schema line and <b>no Spark job</b>.', check: 'Cell 1 shows “df: DataFrame = […]” and no Spark Jobs. Cell 2 calls an action and shows jobs.', code: 'failed = df.filter(df.status == "FAILED")' },
    { k: 'DataFrames and Spark SQL', spots: ['lang', 'sqlcell'], what: 'Python and SQL are two ways to write the same plan. A <code>%sql</code> cell can query any DataFrame registered as a view.', check: 'The language label on each cell, and the <code>%sql</code> magic on its first line.', code: 'df.createOrReplaceTempView("payments")' },
    { k: 'Schema and data quality', spots: ['schema'], what: 'Every DataFrame has a <b>schema</b>: column names and types. Wrong types and nulls are your first data-quality signals.', check: 'Run <code>printSchema()</code>; in Catalog the Columns tab shows the same for tables.', code: 'df.printSchema()' },
    { k: 'Lakehouse storage', spots: ['catalog', 'path'], what: 'Files and tables live in <b>your</b> ADLS Gen2 storage, governed by Unity Catalog. A volume path such as <code>/Volumes/…/raw</code> points at that storage.', check: 'Catalog → landing → raw shows the files; the path is what you pass to <code>spark.read</code>.', code: 'display(dbutils.fs.ls("/Volumes/dbw_payflow_lab/landing/raw"))' },
    { k: 'Medallion layers', spots: ['medal'], what: '<b>Bronze</b>, <b>Silver</b> and <b>Gold</b> are simply schemas in the catalog, filled step by step through the course.', check: 'Catalog tree: dbw_payflow_lab → bronze / silver / gold.', code: null },
    { k: 'Batch and streaming', spots: ['stream'], what: 'The same DataFrame API reads a stream: <code>spark.readStream</code> with Auto Loader picks up only new files. Module 2 uses it.', check: 'A streaming cell shows a live input-rate chart instead of a table.', code: 'spark.readStream.format("cloudFiles")' },
  ];
  M1.reg('connect', {
    n: 3, title: 'Concept + tool', sub: 'Spot it on screen',
    init() {
      const mock = document.getElementById('mock');
      mock.innerHTML = `<div class="app" style="min-height:0">
        <div class="bar spot" data-spot="url"><span class="ws">dbw-payflow-lab</span><span class="url">https://${HOST}/editor/notebooks/payflow-first-look</span></div>
        <div class="body" style="grid-template-columns:210px minmax(0,1fr)">
          <div class="side spot" data-spot="side" style="gap:6px">
            <button class="nav" tabindex="-1">Workspace</button><button class="nav spot" data-spot="catalog" tabindex="-1">Catalog</button>
            <div class="tree small spot" data-spot="medal" style="padding:2px 0 2px 8px"><div><span class="ico cat">C</span> dbw_payflow_lab</div><div class="lvl1">▸ landing</div><div class="lvl1">▸ bronze</div><div class="lvl1">▸ silver</div><div class="lvl1">▸ gold</div></div>
            <div class="small mono spot" data-spot="path" style="padding:4px 8px;overflow-wrap:anywhere">/Volumes/dbw_payflow_lab/landing/raw</div>
            <button class="nav spot" data-spot="navcompute" tabindex="-1">Compute</button>
          </div>
          <div class="main" style="display:grid;gap:10px">
            <div class="nb-head" style="margin:0"><span class="nb-title">PayFlow – first look</span><span class="conn on spot" data-spot="compute"><i></i>Serverless</span></div>
            <div class="cell spot" data-spot="cell1" style="margin:0"><div class="ch"><span class="lang spot" data-spot="lang">PYTHON</span></div><div class="codebox" style="border-radius:0">df = spark.read.option("header", True).csv(path)</div>
              <div class="outs spot" data-spot="cell1out"><div class="o-info">▸ df: pyspark.sql.connect.dataframe.DataFrame = [txn_id: string, txn_ts: string ... 9 more fields]</div></div></div>
            <div class="cell spot" data-spot="cell2" style="margin:0"><div class="ch"><span class="lang">PYTHON</span></div><div class="codebox" style="border-radius:0">df.count()</div>
              <div class="outs"><div class="jobs spot" data-spot="jobs" style="font-size:.82rem"><b style="color:var(--accent)">▾ (1) Spark Jobs</b><div class="job" style="margin-top:4px">Job 3 · Stage 7: 1/1 tasks · Stage 8: 1/1 tasks</div></div><div class="o-out">Out[4]: 2014</div></div></div>
            <div class="split2">
              <div class="cell spot" data-spot="sqlcell" style="margin:0"><div class="ch"><span class="lang">SQL</span></div><div class="codebox" style="border-radius:0">%sql
SELECT status, COUNT(*)
FROM payments GROUP BY status</div></div>
              <div class="cell spot" data-spot="schema" style="margin:0"><div class="ch"><span class="lang">PYTHON</span></div><div class="o-text" style="border-radius:0;max-height:none">root
 |-- txn_id: string
 |-- amount: double
 |-- status: string</div></div>
            </div>
            <div class="cell spot" data-spot="stream" style="margin:0"><div class="ch"><span class="lang">PYTHON</span><span class="sp"></span><span class="pill spark">streaming</span></div>
              <div class="o-meta" style="padding:8px 12px"><svg viewBox="0 0 300 40" width="300" height="40" aria-label="Input rate"><polyline points="0,32 30,28 60,30 90,18 120,22 150,10 180,16 210,8 240,14 270,6 300,12" fill="none" stroke="var(--spark)" stroke-width="2"/></svg><span>Input rate: 42 rows/s · Batch 118</span></div></div>
          </div></div></div>`;
      const list = document.getElementById('connList'), call = document.getElementById('connCallout');
      list.innerHTML = CONNECT.map((c, i) => `<button class="citem" data-i="${i}" aria-pressed="false"><span class="k">${String(i + 1).padStart(2, '0')}</span><b>${c.k}</b></button>`).join('');
      const seen = new Set();
      const pick = (i) => {
        const c = CONNECT[i];
        list.querySelectorAll('.citem').forEach((b) => b.setAttribute('aria-pressed', String(+b.dataset.i === i)));
        const m = mock.querySelector('.app').parentElement;
        m.classList.add('focus');
        mock.querySelectorAll('.spot').forEach((s) => {
          const direct = c.spots.includes(s.dataset.spot);
          s.classList.toggle('lit', direct);
          s.classList.toggle('host', !direct && [...s.querySelectorAll('.spot')].some((x) => c.spots.includes(x.dataset.spot)));
        });
        call.innerHTML = `<div class="row" style="justify-content:space-between"><h3>${c.k}</h3><span class="pill spark">Look at the highlighted area</span></div><p>${c.what}</p><p class="note"><b>On your screen:</b> ${c.check}</p>${c.code ? `<div class="row"><code class="codebox" style="padding:6px 10px;flex:1;min-width:0">${esc(c.code)}</code><button class="btn ghost" data-try>Try it in Experience 7</button></div>` : ''}`;
        const t = call.querySelector('[data-try]');
        if (t) t.addEventListener('click', () => M1.tryCode && M1.tryCode(c.code));
        seen.add(i);
        if (seen.size === CONNECT.length) M1.markDone('connect');
      };
      list.querySelectorAll('.citem').forEach((b) => b.addEventListener('click', () => pick(+b.dataset.i)));
      call.innerHTML = '<h3>Pick an idea on the left</h3><p class="muted">Ten ideas, one screen. Go through all ten to complete this experience.</p>';
    },
  });
})();
