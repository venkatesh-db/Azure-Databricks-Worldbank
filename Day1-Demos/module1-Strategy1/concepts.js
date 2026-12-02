/* concepts.js: Experience 2, seven interactive concept models. */
(function () {
  'use strict';
  const { esc } = M1;
  let cleanup = null;
  const setCleanup = (f) => { if (cleanup) cleanup(); cleanup = f; };
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  // Real numbers from today's files, so the concept pages agree with the notebook
  const facts = (() => {
    const s = new PYSPARK.Session(PAYFLOW.files);
    s.run('df = spark.read.option("header", True).option("inferSchema", True).csv("/Volumes/dbw_payflow_lab/landing/raw/payments.csv")\ndf.createOrReplaceTempView("payments")');
    const q = (sql) => s.sql(sql).rows;
    const sbi = q("SELECT COUNT(*) AS n, SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS f FROM payments WHERE bank_code = 'SBIN'")[0];
    return { session: s, sbiTxns: sbi.n, sbiFailed: sbi.f, total: q('SELECT COUNT(*) AS n FROM payments')[0].n };
  })();

  const C = [];
  /* ---------- 1. Architecture ---------- */
  C.push({
    key: 'arch', chip: 'Architecture',
    side: { what: 'Azure Databricks has two halves. The <b>control plane</b> (run by Databricks) serves the web app, notebooks, scheduler and Unity Catalog. The <b>compute plane</b> runs your code: serverless compute managed by Databricks, or classic VMs in your Azure subscription. Your data stays in <b>your</b> storage.', why: 'PayFlow\'s payment files never leave its own ADLS Gen2 account. Databricks only brings compute to them.', line: 'Control plane = the brain and the UI. Compute plane = the muscle. Storage = yours.' },
    render(stage) {
      stage.innerHTML = `<div class="row" style="justify-content:space-between;margin-bottom:8px"><div class="chips"><button class="chip" data-m="serverless" aria-pressed="true">Serverless</button><button class="chip" data-m="classic" aria-pressed="false">Classic cluster</button></div><button class="btn spark" id="archPlay">▶ Run a cell</button></div>
        <svg viewBox="0 0 760 390" role="img" aria-label="Azure Databricks architecture">
          <rect x="160" y="10" width="290" height="185" rx="12" class="zone"/><text x="175" y="32" class="lab" font-weight="600">Control plane</text><text x="175" y="48" class="lab-m">run by Databricks</text>
          <rect x="160" y="210" width="290" height="170" rx="12" class="zone"/><text x="175" y="232" class="lab" font-weight="600">Serverless compute plane</text><text x="175" y="248" class="lab-m">run by Databricks · Central India</text>
          <rect x="475" y="10" width="275" height="370" rx="12" class="zone" style="stroke-dasharray:6 4"/><text x="490" y="32" class="lab" font-weight="600">Your Azure subscription</text><text x="490" y="48" class="lab-m">rg-sukhada-test</text>
          <rect id="a-br" x="12" y="160" width="120" height="64" rx="10" class="box"/><text x="72" y="188" text-anchor="middle" class="lab">Your browser</text><text x="72" y="206" text-anchor="middle" class="lab-m">notebook tab</text>
          <rect id="a-web" x="180" y="60" width="250" height="38" rx="8" class="box"/><text x="305" y="84" text-anchor="middle" class="lab">Web app · notebooks · REST API</text>
          <rect id="a-job" x="180" y="104" width="250" height="34" rx="8" class="box"/><text x="305" y="126" text-anchor="middle" class="lab">Job scheduler</text>
          <rect id="a-uc" x="180" y="144" width="250" height="38" rx="8" class="box"/><text x="305" y="168" text-anchor="middle" class="lab">Unity Catalog (who may read what)</text>
          <rect id="a-sv" x="180" y="262" width="250" height="100" rx="10" class="box"/><text x="305" y="298" text-anchor="middle" class="lab">Serverless compute</text><text x="305" y="318" text-anchor="middle" class="lab-m">Spark driver + executors</text><text x="305" y="336" text-anchor="middle" class="lab-m">ready in seconds</text>
          <rect id="a-cl" x="495" y="62" width="235" height="96" rx="10" class="box"/><text x="612" y="96" text-anchor="middle" class="lab">Classic cluster VMs</text><text x="612" y="116" text-anchor="middle" class="lab-m">in your virtual network</text><text x="612" y="134" text-anchor="middle" class="lab-m">minutes to start</text>
          <rect id="a-st" x="495" y="200" width="235" height="100" rx="10" class="box"/><text x="612" y="232" text-anchor="middle" class="lab">ADLS Gen2 storage</text><text x="612" y="252" text-anchor="middle" class="lab-m">landing files (volumes)</text><text x="612" y="270" text-anchor="middle" class="lab-m">Delta tables: bronze · silver · gold</text>
          <rect id="a-ac" x="495" y="318" width="235" height="44" rx="8" class="box"/><text x="612" y="345" text-anchor="middle" class="lab-m">Access connector (managed identity)</text>
          <path id="w-br" class="wire" d="M132 185 C150 150 160 90 180 80"/>
          <path id="w-sv" class="wire" d="M180 88 C150 130 150 270 180 300"/>
          <path id="w-cl" class="wire" d="M430 80 L495 105"/>
          <path id="w-uc" class="wire" d="M430 300 C460 260 460 190 430 165"/>
          <path id="w-uc2" class="wire" d="M495 140 C470 150 455 160 430 165"/>
          <path id="w-st" class="wire" d="M430 320 C460 300 470 260 495 250"/>
          <path id="w-st2" class="wire" d="M612 158 L612 200"/>
          <path id="w-back" class="wire" d="M180 330 C90 330 60 260 72 224"/>
        </svg>
        <ol class="small" id="archSteps" style="margin:8px 0 0;padding-left:20px;display:grid;gap:2px"></ol>`;
      let mode = 'serverless';
      stage.querySelectorAll('[data-m]').forEach((b) => b.addEventListener('click', () => { mode = b.dataset.m; stage.querySelectorAll('[data-m]').forEach((x) => x.setAttribute('aria-pressed', String(x === b))); reset(); }));
      const $ = (id) => stage.querySelector('#' + id);
      const reset = () => { stage.querySelectorAll('.hot').forEach((e) => e.classList.remove('hot')); stage.querySelector('#archSteps').innerHTML = ''; };
      let alive = true; setCleanup(() => { alive = false; });
      $('archPlay').addEventListener('click', async () => {
        reset();
        const comp = mode === 'serverless' ? 'a-sv' : 'a-cl';
        const steps = [
          [['a-br', 'w-br', 'a-web'], 'You press Run. The browser sends the cell to the control plane.'],
          [['a-web', mode === 'serverless' ? 'w-sv' : 'w-cl', comp], mode === 'serverless' ? 'The control plane attaches serverless compute (a few seconds) and hands it the code.' : 'The control plane starts the cluster VMs in your subscription (a few minutes), then hands them the code.'],
          [[comp, mode === 'serverless' ? 'w-uc' : 'w-uc2', 'a-uc'], 'Unity Catalog checks that you are allowed to read the landing volume.'],
          [[comp, mode === 'serverless' ? 'w-st' : 'w-st2', 'a-st', 'a-ac'], 'Compute reads the files straight from your ADLS Gen2 storage, using the access connector identity.'],
          [mode === 'serverless' ? [comp, 'w-back', 'a-br'] : [comp, 'w-cl', 'a-web', 'w-br', 'a-br'], 'Only the result (for example 6 rows) travels back to your browser. The data stays in your storage.'],
        ];
        for (const [ids, text] of steps) {
          if (!alive) return;
          stage.querySelectorAll('.hot').forEach((e) => e.classList.remove('hot'));
          ids.forEach((i) => $(i) && $(i).classList.add('hot'));
          const li = document.createElement('li'); li.textContent = text; stage.querySelector('#archSteps').appendChild(li);
          await sleep(1700);
        }
      });
    },
  });

  /* ---------- 2. Spark cluster ---------- */
  C.push({
    key: 'spark', chip: 'Spark cluster',
    side: { what: 'Spark splits a big file into <b>partitions</b> (about 128 MB each). The <b>driver</b> plans the work and hands one <b>task</b> per partition to the <b>executors</b>. Every core runs one task at a time, so work happens in waves.', why: 'A month of PayFlow payments is about 40 GB. One laptop reads it in hours; a cluster reads it in minutes.', line: 'More cores means more tasks at once, until there are more cores than partitions.' },
    render(stage) {
      stage.innerHTML = `<div class="split2" style="margin-bottom:10px"><div class="slider"><label for="gb">Data to process <span id="gbv"></span></label><input type="range" id="gb" min="1" max="64" value="8"></div>
        <div class="slider"><label for="wk">Workers (4 cores each) <span id="wkv"></span></label><input type="range" id="wk" min="1" max="8" value="2"></div></div>
        <div class="stats" id="sstats"></div>
        <div class="cluster" style="margin-top:12px"><div class="driver"><b>Driver</b><p class="small muted">Plans the job, tracks tasks</p><div class="queue" id="q"></div></div><div class="execs" id="ex"></div></div>
        <div class="row" style="margin-top:12px"><button class="btn spark" id="runJob">▶ Run the job</button><span class="small muted" id="jobMsg"></span></div>`;
      const gb = stage.querySelector('#gb'), wk = stage.querySelector('#wk');
      let running = false, alive = true; setCleanup(() => { alive = false; });
      const calc = () => { const P = Math.ceil((+gb.value * 1024) / 128), cores = +wk.value * 4; return { P, cores, waves: Math.ceil(P / cores) }; };
      const draw = () => {
        const { P, cores, waves } = calc();
        stage.querySelector('#gbv').textContent = gb.value + ' GB';
        stage.querySelector('#wkv').textContent = wk.value;
        const t = waves * 9, single = P * 9;
        stage.querySelector('#sstats').innerHTML = [[P, 'partitions = tasks'], [cores, 'cores working in parallel'], [waves, 'waves of tasks'], [fmtT(t), 'estimated time'], [fmtT(single), 'one core alone']].map(([b, s]) => `<div class="stat"><b>${b}</b><span>${s}</span></div>`).join('');
        stage.querySelector('#ex').innerHTML = Array.from({ length: +wk.value }, (_, i) => `<div class="exec"><b class="small">Executor ${i + 1}</b><div class="cores">${'<div class="core"></div>'.repeat(4)}</div></div>`).join('');
        const show = Math.min(P, 160);
        stage.querySelector('#q').innerHTML = '<i></i>'.repeat(show) + (P > show ? `<span class="small muted">+${P - show}</span>` : '');
        stage.querySelector('#jobMsg').textContent = cores >= P ? 'Every task runs in the first wave: extra workers would sit idle.' : `${P - cores} tasks wait for a free core in the first wave.`;
      };
      const fmtT = (s) => (s >= 3600 ? (s / 3600).toFixed(1) + ' h' : s >= 60 ? Math.round(s / 60) + ' min' : s + ' s');
      gb.addEventListener('input', () => { if (!running) draw(); });
      wk.addEventListener('input', () => { if (!running) draw(); });
      draw();
      stage.querySelector('#runJob').addEventListener('click', async () => {
        if (running) return; running = true;
        const { P, cores, waves } = calc();
        const coreEls = [...stage.querySelectorAll('.core')], qs = [...stage.querySelectorAll('#q i')];
        let next = 0;
        const per = Math.max(60, Math.min(500, 4000 / waves));
        for (let w = 0; w < waves && alive; w++) {
          const batch = Math.min(cores, P - next);
          coreEls.forEach((c, k) => { if (k < batch) { c.classList.add('busy'); c.textContent = 'T' + (next + k + 1); } });
          await sleep(per);
          coreEls.forEach((c) => { c.classList.remove('busy'); c.textContent = ''; });
          for (let k = 0; k < batch; k++) if (qs[next + k]) qs[next + k].classList.add('done');
          next += batch;
          stage.querySelector('#jobMsg').textContent = `Wave ${w + 1} of ${waves}: ${next} of ${P} tasks done`;
        }
        if (alive) stage.querySelector('#jobMsg').textContent = `Done: ${P} tasks in ${waves} wave${waves > 1 ? 's' : ''}. Try more workers, or more data.`;
        running = false;
      });
    },
  });

  /* ---------- 3. Lazy evaluation ---------- */
  C.push({
    key: 'lazy', chip: 'Lazy evaluation',
    side: { what: '<b>Transformations</b> (read, filter, select, groupBy) only add a step to a plan and return instantly. <b>Actions</b> (count, show, display, write) make Spark optimise the whole plan and run it as a job.', why: 'Because Spark sees the whole plan first, it can push PayFlow\'s <code>status = FAILED</code> filter into the file scan and skip most rows.', line: 'Transformations describe. Actions execute.' },
    render(stage) {
      const T = [['read', 'spark.read.csv("payments.csv")', 'Scan payments.csv'], ['filter', '.filter(col("status") == "FAILED")', 'Filter status = FAILED'], ['select', '.select("bank_code", "amount")', 'Project bank_code, amount'], ['group', '.groupBy("bank_code").count()', 'Aggregate count by bank_code']];
      const A = [['count()', 'count'], ['show()', 'show'], ['display()', 'display']];
      stage.innerHTML = `<div class="split2"><div><span class="label">Transformations</span><div class="stack" style="margin-top:6px">${T.map((t, i) => `<button class="btn quiet" data-t="${i}" style="text-align:left;font-family:var(--mono);font-size:.82rem">${esc(t[1])}</button>`).join('')}</div>
        <span class="label" style="display:block;margin-top:12px">Actions</span><div class="row" style="margin-top:6px">${A.map((a, i) => `<button class="btn spark" data-a="${i}">${a[0]}</button>`).join('')}<button class="btn ghost" id="lzReset">Reset</button></div></div>
        <div><div class="row" style="justify-content:space-between"><span class="label">Plan on the driver</span><span class="pill" id="jobs">Spark jobs run: 0</span></div><div class="plan" id="lzPlan" style="margin-top:8px"></div><div class="o-text" id="lzLog" style="margin-top:10px;min-height:120px;white-space:pre-wrap"></div></div></div>`;
      let plan = [], jobs = 0, log = [];
      const draw = (ran) => {
        stage.querySelector('#lzPlan').innerHTML = plan.length ? plan.map((p, k) => `<div class="pnode ${ran ? 'ran' : ''} ${k === plan.length - 1 && !ran ? 'new' : ''}">${esc(p)}</div>`).join('') : '<span class="muted small">Empty. Add a transformation.</span>';
        stage.querySelector('#jobs').textContent = 'Spark jobs run: ' + jobs;
        stage.querySelector('#lzLog').textContent = log.slice(-7).join('\n');
      };
      stage.querySelectorAll('[data-t]').forEach((b) => b.addEventListener('click', () => {
        const t = T[+b.dataset.t];
        if (t[0] !== 'read' && !plan.length) { log.push('✗ Start with spark.read: there is no data to transform yet.'); draw(); return; }
        if (t[0] === 'read' && plan.length) { log.push('Plan already starts with a read. Reset to start again.'); draw(); return; }
        plan.push(t[2]); log.push(`→ ${t[1]}\n  returned in 0.01 s: a DataFrame (a plan). No data read.`); draw();
      }));
      stage.querySelectorAll('[data-a]').forEach((b) => b.addEventListener('click', async () => {
        if (!plan.length) { log.push('✗ Nothing to run: build a plan first.'); draw(); return; }
        jobs++; log.push(`▶ ${A[+b.dataset.a][0]}  →  Spark optimises the plan and runs job ${jobs - 1}`);
        if (plan.some((p) => p.startsWith('Filter'))) log.push('  optimiser pushed the status filter into the scan: fewer rows read');
        draw();
        const nodes = [...stage.querySelectorAll('.pnode')];
        for (const n of nodes) { n.classList.add('ran'); await sleep(350); }
        log.push(`  finished: ${plan.length} plan step${plan.length > 1 ? 's' : ''} executed`); draw(true);
      }));
      stage.querySelector('#lzReset').addEventListener('click', () => { plan = []; log = []; draw(); });
      draw();
      setCleanup(null);
    },
  });

  /* ---------- 4. DataFrames and Spark SQL ---------- */
  C.push({
    key: 'df', chip: 'DataFrame + SQL',
    side: { what: 'A <b>DataFrame</b> is a table with named, typed columns, spread over the cluster. You can write it in Python (PySpark) or in SQL. Both go through the same optimiser and produce the <b>same physical plan</b>.', why: 'PayFlow\'s analysts write SQL and its engineers write Python. They share one engine and get the same answer.', line: 'Two languages, one engine, one plan.' },
    render(stage) {
      const py = [['scan', '(spark.table("payments")'], ['filter', '   .filter(col("status") == "FAILED")'], ['group', '   .groupBy("bank_code")'], ['agg', '   .count()'], ['sort', '   .orderBy(desc("count")))']];
      const sq = [['agg', 'SELECT bank_code, COUNT(*) AS count'], ['scan', 'FROM payments'], ['filter', "WHERE status = 'FAILED'"], ['group', 'GROUP BY bank_code'], ['sort', 'ORDER BY count DESC']];
      const plan = [['scan', 'Scan payments'], ['filter', 'Filter (status = FAILED)'], ['agg', 'HashAggregate · partial count'], ['group', 'Exchange · shuffle by bank_code'], ['agg', 'HashAggregate · final count'], ['sort', 'Sort count DESC']];
      const seg = (arr) => arr.map(([k, t]) => `<span class="seg" data-k="${k}">${esc(t)}</span>`).join('\n');
      stage.innerHTML = `<p class="small muted" style="margin-bottom:8px">Hover or tap any part. The same part lights up in the other language and in the plan.</p>
        <div class="split2"><div><span class="label">PySpark</span><div class="codebox" style="margin-top:4px">${seg(py)}</div></div><div><span class="label">Spark SQL</span><div class="codebox" style="margin-top:4px">${seg(sq)}</div></div></div>
        <div style="margin-top:12px"><span class="label">One physical plan (both compile to this)</span><div class="row" style="margin-top:6px;gap:6px">${plan.map(([k, t], i) => `<span class="pnode ${k === 'group' ? 'shuffle' : ''}" data-k="${k}">${esc(t)}</span>${i < plan.length - 1 ? '<span class="muted">→</span>' : ''}`).join('')}</div></div>
        <div class="row" style="margin-top:12px"><button class="btn spark" id="dfRun">▶ Run both on today's file</button></div><div class="split2" id="dfOut" style="margin-top:10px"></div>`;
      const all = () => stage.querySelectorAll('[data-k]');
      const hl = (k) => all().forEach((e) => { e.classList.toggle('hl', e.dataset.k === k); if (e.classList.contains('pnode')) e.classList.toggle('ran', e.dataset.k === k); });
      all().forEach((e) => { e.addEventListener('mouseenter', () => hl(e.dataset.k)); e.addEventListener('click', () => hl(e.dataset.k)); });
      stage.querySelector('#dfRun').addEventListener('click', () => {
        const s = facts.session;
        s.run('from pyspark.sql.functions import col, desc');
        const a = s.run('display(spark.table("payments").filter(col("status") == "FAILED").groupBy("bank_code").count().orderBy(desc("count")))');
        const b = s.run("%sql\nSELECT bank_code, COUNT(*) AS count FROM payments WHERE status = 'FAILED' GROUP BY bank_code ORDER BY count DESC");
        const box = stage.querySelector('#dfOut');
        box.innerHTML = '<div><span class="label">PySpark result</span><div></div></div><div><span class="label">SQL result</span><div></div></div>';
        NB.renderOutputs(box.children[0].lastElementChild, a, 300);
        NB.renderOutputs(box.children[1].lastElementChild, b, 300);
        M1.toast('Same rows, same order: one engine.');
      });
      setCleanup(null);
    },
  });

  /* ---------- 5. Lakehouse ---------- */
  C.push({
    key: 'lake', chip: 'Lakehouse',
    side: { what: 'A <b>data lake</b> is cheap open storage but unreliable for BI. A <b>data warehouse</b> is reliable and fast but closed and costly for raw data and ML. A <b>lakehouse</b> keeps open files in the lake and adds warehouse features on top with Delta Lake and Unity Catalog.', why: 'PayFlow used to copy data from its lake into a warehouse every night. Two copies meant two sets of numbers. The lakehouse keeps one copy.', line: 'One copy of the data, used for BI, ML and streaming.' },
    render(stage) {
      const rows = [
        ['Store any file cheaply (CSV, JSON, images)', 'y', 'n', 'y', 'The raw bank files sit in ADLS Gen2 at storage prices.'],
        ['Open formats, no lock-in', 'y', 'n', 'y', 'Delta tables are Parquet files plus a log. Any engine can read them.'],
        ['ACID transactions: no half-written data', 'n', 'y', 'y', 'A failed load never leaves the ops dashboard half updated.'],
        ['Fast SQL for dashboards', 'p', 'y', 'y', 'SQL warehouses serve Power BI straight from the Gold tables.'],
        ['Data science and ML on the same data', 'y', 'p', 'y', 'The fraud model trains on the same Silver table finance reports from.'],
        ['Batch and streaming together', 'p', 'n', 'y', 'Live UPI events and the nightly settlement file land in the same tables.'],
        ['One place for permissions and lineage', 'n', 'p', 'y', 'Unity Catalog masks customer phone numbers for every tool at once.'],
        ['Schema enforcement', 'n', 'y', 'y', 'A file with a renamed column is rejected instead of silently breaking reports.'],
      ];
      const mark = { y: ['✓', 'y'], n: ['✗', 'n'], p: ['~', 'p'] };
      stage.innerHTML = `<p class="small muted" style="margin-bottom:8px">Click a need. ✓ = built in, ~ = possible with extra work or copies, ✗ = missing.</p>
        <div class="cmp3" id="cmp"><div class="h">PayFlow needs…</div><div class="h c">Data lake</div><div class="h c">Warehouse</div><div class="h c">Lakehouse</div>
        ${rows.map((r, i) => `<div data-r="${i}" style="cursor:pointer">${r[0]}</div>${[1, 2, 3].map((k) => `<div class="c ${mark[r[k]][1]}" data-r="${i}">${mark[r[k]][0]}</div>`).join('')}`).join('')}
        <div class="h">Score</div>${[1, 2, 3].map((k) => `<div class="h c">${rows.filter((r) => r[k] === 'y').length} / ${rows.length}</div>`).join('')}</div>
        <div class="say" id="lkWhy" style="margin-top:10px"><b>Pick a row</b> to see what it means for PayFlow.</div>`;
      stage.querySelectorAll('[data-r]').forEach((e) => e.addEventListener('click', () => {
        const i = +e.dataset.r;
        stage.querySelectorAll('[data-r]').forEach((x) => x.classList.toggle('lit', +x.dataset.r === i));
        stage.querySelector('#lkWhy').innerHTML = `<b>${esc(rows[i][0])}:</b> ${esc(rows[i][4])}`;
      }));
      setCleanup(null);
    },
  });

  /* ---------- 6. Medallion ---------- */
  C.push({
    key: 'medal', chip: 'Medallion',
    side: { what: '<b>Bronze</b> keeps data exactly as received, plus where and when it came from. <b>Silver</b> cleans, types, de-duplicates and joins it. <b>Gold</b> holds business-ready numbers. Each layer is rebuilt from the one before.', why: 'When the ops head questions a Gold number, PayFlow can trace it back through Silver to the exact line in the bank\'s file in Bronze.', line: 'Bronze = as received. Silver = cleaned and trusted. Gold = ready for the business.' },
    render(stage) {
      const raw = 'TXN100412,2026-11-24 19:04:51,C0187,M012,SBIN,UPI,2450.00,INR,Failed,U30,1890';
      const rate = ((100 * facts.sbiFailed) / facts.sbiTxns).toFixed(1);
      stage.innerHTML = `<div class="note small" style="margin-bottom:10px"><b>Raw line in payments.csv:</b> <code style="overflow-wrap:anywhere">${raw}</code></div>
        <div class="medal">
          <div class="layer bronze" id="lb"><h3><span class="medal-dot" style="background:var(--bronze)"></span>Bronze</h3><p class="small muted">Everything as text, nothing fixed. Two audit columns added.</p>
            <pre>txn_id        TXN100412
amount        "2450.00"   (string)
status        "Failed"
bank_code     "SBIN"
<span class="chg">_source_file  payments.csv</span>
<span class="chg">_ingested_at  2026-11-24 06:02</span></pre><p class="small" style="margin-top:6px"><b>Used by:</b> data engineers, for audit and replays</p></div>
          <div class="layer silver" id="ls"><h3><span class="medal-dot" style="background:var(--silver)"></span>Silver</h3><p class="small muted">Typed, standardised, validated and joined.</p>
            <pre>txn_id        TXN100412
amount        <span class="chg">2450.0      (double)</span>
status        <span class="chg">"FAILED"</span>
bank_name     <span class="chg">SBI</span>
merchant      <span class="chg">Fresh Grocery Mumbai</span>
reason        <span class="chg">Debit failed at remitter bank</span></pre><p class="small" style="margin-top:6px"><b>Used by:</b> analysts and data scientists</p></div>
          <div class="layer gold" id="lg"><h3><span class="medal-dot" style="background:var(--gold)"></span>Gold</h3><p class="small muted">One row per bank per day, ready for dashboards.</p>
            <pre>bank          SBI
date          2026-11-24
txns          ${facts.sbiTxns}
failed        ${facts.sbiFailed}
failure_rate  <span class="chg">${rate} %</span></pre><p class="small" style="margin-top:6px"><b>Used by:</b> the ops head, Power BI, alerts</p></div></div>
        <div class="row" style="margin-top:12px"><button class="btn quiet" data-l="lb">Land in Bronze</button><button class="btn quiet" data-l="ls">Clean into Silver</button><button class="btn quiet" data-l="lg">Aggregate into Gold</button><button class="btn spark" id="mdPlay">▶ Play</button></div>
        <p class="small muted" style="margin-top:8px">The Gold numbers come from today's real file: SBI handled ${facts.sbiTxns} payments and ${facts.sbiFailed} failed.</p>`;
      const on = (id) => ['lb', 'ls', 'lg'].forEach((x, k, a) => stage.querySelector('#' + x).classList.toggle('on', a.indexOf(x) <= a.indexOf(id)));
      stage.querySelectorAll('[data-l]').forEach((b) => b.addEventListener('click', () => on(b.dataset.l)));
      let alive = true; setCleanup(() => { alive = false; });
      stage.querySelector('#mdPlay').addEventListener('click', async () => { for (const x of ['lb', 'ls', 'lg']) { if (!alive) return; on(x); await sleep(1100); } });
      on('lb');
    },
  });

  /* ---------- 7. Batch vs streaming ---------- */
  C.push({
    key: 'stream', chip: 'Batch vs streaming',
    side: { what: '<b>Batch</b> processes a bounded set of data on a schedule, such as every hour or every night. <b>Streaming</b> processes data continuously in small micro-batches as it arrives. In Spark both use the same DataFrame code.', why: 'The fraud team needs failed payments within seconds (streaming). Finance needs one settled total per day (batch).', line: 'Batch = wait, then process everything. Streaming = process as it arrives.' },
    render(stage) {
      stage.innerHTML = `<div class="row" style="justify-content:space-between;margin-bottom:10px"><div class="chips"><button class="chip" data-s="batch" aria-pressed="true">Batch · every hour</button><button class="chip" data-s="stream" aria-pressed="false">Streaming · micro-batches</button></div><span class="pill" id="clock">09:00</span></div>
        <div class="lane" id="lane"><div class="gate"><span id="gateTxt">Next batch run</span></div></div>
        <div class="stats" style="margin-top:12px"><div class="stat"><b id="sIn">0</b><span>payments arrived</span></div><div class="stat"><b id="sWait">0</b><span>waiting to be processed</span></div><div class="stat"><b id="sLat">-</b><span>average delay before processed</span></div><div class="stat"><b id="sOut">0</b><span>processed</span></div></div>
        <p class="small muted" style="margin-top:8px">Simulated time: 1 second here = 10 minutes at PayFlow.</p>`;
      let mode = 'batch', alive = true, last = performance.now(), simMin = 0, nextBatch = 60, arrived = 0, out = 0, latSum = 0, spawnAcc = 0;
      const lane = stage.querySelector('#lane'); const dots = [];
      stage.querySelectorAll('[data-s]').forEach((b) => b.addEventListener('click', () => {
        mode = b.dataset.s; stage.querySelectorAll('[data-s]').forEach((x) => x.setAttribute('aria-pressed', String(x === b)));
        latSum = 0; out = 0; nextBatch = mode === 'batch' ? Math.ceil((simMin + 1) / 60) * 60 : simMin;
        stage.querySelector('#gateTxt').textContent = mode === 'batch' ? 'Hourly batch run' : 'Micro-batch every 5 s';
      }));
      const tick = (now) => {
        if (!alive) return;
        const dt = Math.min(0.1, (now - last) / 1000); last = now;
        simMin += dt * 10; spawnAcc += dt * 6;
        while (spawnAcc >= 1) { spawnAcc -= 1; const el = document.createElement('i'); el.className = 'pay'; el.style.left = '0%'; lane.appendChild(el); dots.push({ el, x: 0, y: 15 + Math.random() * 70, born: simMin, done: false }); arrived++; }
        const release = mode === 'stream' || simMin >= nextBatch;
        if (mode === 'batch' && simMin >= nextBatch) nextBatch += 60;
        let waiting = 0;
        for (let k = dots.length - 1; k >= 0; k--) {
          const d = dots[k];
          if (!d.done && d.x < 68) d.x = Math.min(68, d.x + dt * 40);
          if (!d.done && d.x >= 68 && release) { d.done = true; out++; latSum += simMin - d.born; }
          if (d.done) d.x += dt * 60;
          if (!d.done) waiting++;
          d.el.style.left = d.x + '%'; d.el.style.top = d.y + '%';
          d.el.classList.toggle('held', !d.done && d.x >= 68);
          if (d.x > 102) { d.el.remove(); dots.splice(k, 1); }
        }
        const h = 9 + Math.floor(simMin / 60), m = Math.floor(simMin % 60);
        stage.querySelector('#clock').textContent = `${String(h % 24).padStart(2, '0')}:${String(m).padStart(2, '0')}`;
        stage.querySelector('#sIn').textContent = arrived;
        stage.querySelector('#sWait').textContent = waiting;
        stage.querySelector('#sOut').textContent = out;
        stage.querySelector('#sLat').textContent = out ? (mode === 'stream' ? '≈ 5 s' : Math.round(latSum / out) + ' min') : '-';
        requestAnimationFrame(tick);
      };
      requestAnimationFrame(tick);
      setCleanup(() => { alive = false; });
    },
  });

  let show = null, cur = 0;
  M1.reg('concept', {
    n: 2, title: 'Concept', sub: 'Seven ideas to play with',
    init() {
      const chips = document.getElementById('conceptChips'), stage = document.getElementById('conceptStage'), side = document.getElementById('conceptSide');
      const seen = new Set();
      chips.innerHTML = C.map((c, i) => `<button class="chip" data-c="${i}" aria-pressed="false">${i + 1}. ${c.chip}</button>`).join('');
      show = (i) => {
        cur = i;
        const c = C[i];
        chips.querySelectorAll('.chip').forEach((b) => b.setAttribute('aria-pressed', String(+b.dataset.c === i)));
        c.render(stage);
        side.innerHTML = `<div class="card stack"><span class="label">What it is</span><p>${c.side.what}</p></div><div class="card stack"><span class="label">Why PayFlow cares</span><p>${c.side.why}</p></div><div class="say"><b>Say it in one line:</b> ${c.side.line}</div>
          <div class="row"><button class="btn quiet" id="cPrev" ${i === 0 ? 'disabled' : ''}>Previous idea</button><button class="btn" id="cNext" ${i === C.length - 1 ? 'disabled' : ''}>Next idea</button></div>`;
        side.querySelector('#cPrev').addEventListener('click', () => show(i - 1));
        side.querySelector('#cNext').addEventListener('click', () => show(i + 1));
        seen.add(i);
        if (seen.size === C.length) M1.markDone('concept');
      };
      chips.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => show(+b.dataset.c)));
      show(0);
    },
    onHide() { if (cleanup) { cleanup(); cleanup = null; } },
    onShow() { if (show) show(cur); },
  });
})();
