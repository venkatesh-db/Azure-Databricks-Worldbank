/* codeflow.js: Experience 4, step through seven lines of PySpark and see plan, jobs and data at each line. */
(function () {
  'use strict';
  const { esc } = M1;
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const PATH = '/Volumes/dbw_payflow_lab/landing/raw/payments.csv';
  const PY = [
    'df = (spark.read',
    '        .option("header", True)',
    '        .option("inferSchema", True)',
    `        .csv("${PATH}"))`,
    'failed = df.filter(df.status == "FAILED")',
    'by_bank = failed.groupBy("bank_code").count()',
    'display(by_bank)',
  ];
  const SQL = ['CREATE OR REPLACE TEMP VIEW payments', 'USING csv OPTIONS (header "true",', '  inferSchema "true",', `  path "${PATH}");`, '', 'SELECT bank_code, COUNT(*) AS count', 'FROM payments', "WHERE status = 'FAILED'", 'GROUP BY bank_code;'];
  const SQL_MAP = [[0, 1], [1], [2], [3], [7], [5, 8], [5, 6, 7, 8]];
  const STEPS = [
    { t: 'Start a reader', x: '<code>spark</code> is the SparkSession, your entry point to the cluster. <code>spark.read</code> returns a reader object. Nothing has touched the file yet.', job: null, plan: [] },
    { t: 'Option: the first line has column names', x: 'Only stored in the reader. Without it the columns would be called <code>_c0</code>, <code>_c1</code>… and the header line would become a data row.', job: null, plan: [] },
    { t: 'Option: guess the column types', x: 'Without it every column is a string, even <code>amount</code>. With it, Spark has to look at the data once to decide the types.', job: null, plan: [] },
    { t: '.csv(path) builds the DataFrame', x: 'Because <code>inferSchema</code> is on, Spark runs one small job <b>now</b> to scan the file and decide types. That is the only work on this line. <code>df</code> is a plan plus a schema, not rows in memory.', job: 'infer', plan: ['Scan csv payments.csv'] },
    { t: 'filter is a transformation', x: 'Returns instantly. Spark adds a Filter step to the plan and reads nothing. This is lazy evaluation.', job: null, plan: ['Scan csv payments.csv', 'Filter status = FAILED'] },
    { t: 'groupBy + count: still a transformation', x: 'Adds the aggregation. Spark already knows it will need a <b>shuffle</b>: rows for each bank must meet on the same executor to be counted.', job: null, plan: ['Scan csv payments.csv', 'Filter status = FAILED', 'HashAggregate · partial count', 'Exchange · shuffle by bank_code', 'HashAggregate · final count'] },
    { t: 'display is an action', x: 'Now the driver optimises the plan (the filter is pushed into the scan), cuts it into <b>stages</b> at the shuffle and sends <b>tasks</b> to the executors. Stage 1 reads and pre-counts each partition. Stage 2 adds up the partial counts per bank.', job: 'action', plan: ['Scan csv payments.csv · PushedFilters: status = FAILED', 'Filter status = FAILED', 'HashAggregate · partial count', 'Exchange · shuffle by bank_code', 'HashAggregate · final count'] },
  ];

  M1.reg('codeflow', {
    n: 4, title: 'Code flow', sub: 'Line by line',
    init() {
      const sess = new PYSPARK.Session(PAYFLOW.files);
      sess.run(`df = spark.read.option("header", True).option("inferSchema", True).csv("${PATH}")\nfailed = df.filter(df.status == "FAILED")\nby_bank = failed.groupBy("bank_code").count()`);
      const env = sess.env;
      let cur = -1, lang = 'py', scale = 'today', busy = false;
      const $ = (id) => document.getElementById(id);
      const langChips = $('cfLang'), scaleChips = $('cfScale');
      langChips.innerHTML = '<button class="chip" data-l="py" aria-pressed="true">PySpark</button><button class="chip" data-l="sql" aria-pressed="false">Same in SQL</button>';
      scaleChips.innerHTML = '<button class="chip" data-s="today" aria-pressed="true">Today · 155 KB</button><button class="chip" data-s="month" aria-pressed="false">A month · 40 GB</button>';
      langChips.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => { lang = b.dataset.l; langChips.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', String(x === b))); drawCode(); }));
      scaleChips.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => { scale = b.dataset.s; scaleChips.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', String(x === b))); drawCluster(); }));
      const parts = () => (scale === 'today' ? { p: 1, p2: 1 } : { p: 320, p2: 8 });

      function drawCode() {
        const lines = lang === 'py' ? PY : SQL;
        const hot = cur < 0 ? [] : lang === 'py' ? [cur] : SQL_MAP[cur];
        const past = lang === 'py' ? (i) => i < cur : (i) => cur >= 0 && SQL_MAP.slice(0, cur).flat().includes(i);
        $('cfCode').innerHTML = lines.map((l, i) => `<div class="fl ${hot.includes(i) ? 'cur' : past(i) ? 'past' : cur < 0 ? '' : 'future'}" data-i="${i}"><span class="ln">${l ? i + 1 : ''}</span><span>${NB.highlight(lang === 'sql' && i === 0 ? l : l).replace(/\n$/, '') || ' '}</span></div>`).join('');
        if (lang === 'py') $('cfCode').querySelectorAll('.fl').forEach((el) => el.addEventListener('click', () => go(+el.dataset.i)));
      }
      function drawPlan(ranAll) {
        const st = STEPS[cur];
        $('cfPlan').innerHTML = !st || !st.plan.length ? '<span class="muted small">Empty: no DataFrame yet.</span>' :
          st.plan.map((p, k) => `<div class="pnode ${p.startsWith('Exchange') ? 'shuffle' : ''} ${ranAll || (st.job === 'infer' && k === 0) ? 'ran' : ''} ${k >= (STEPS[cur - 1] ? STEPS[cur - 1].plan.length : 0) ? 'new' : ''}">${esc(p)}</div>`).join('<span class="muted small" style="padding-left:12px">↓</span>');
        const f = $('cfJobFlag');
        f.className = 'jobflag ' + (st && st.job ? 'yes' : 'none');
        f.textContent = !st ? 'No Spark job yet' : st.job === 'infer' ? 'Spark job: scan to infer types' : st.job === 'action' ? 'Spark job: 2 stages' : 'No Spark job: plan only';
      }
      function drawCluster(active) {
        const { p, p2 } = parts();
        const st = STEPS[cur];
        const exec = (i) => `<div class="exec"><b class="small">Executor ${i}</b><div class="cores">${'<div class="core"></div>'.repeat(4)}</div></div>`;
        $('cfCluster').innerHTML = `<div class="cluster"><div class="driver"><b>Driver</b><p class="small muted" id="cfDrv">${!st ? 'Waiting for code' : st.job ? 'Scheduling tasks' : 'Building the plan'}</p></div><div><div class="execs">${exec(1)}${exec(2)}</div>
          <div class="stage" style="grid-template-columns:110px minmax(0,1fr) 90px;margin-top:10px"><span class="small">Stage 1 · ${p} task${p > 1 ? 's' : ''}</span><span class="tb"><i id="cfS1"></i></span><span class="small muted" id="cfS1t">idle</span></div>
          <div class="stage" style="grid-template-columns:110px minmax(0,1fr) 90px"><span class="small">Stage 2 · ${p2} task${p2 > 1 ? 's' : ''}</span><span class="tb"><i id="cfS2"></i></span><span class="small muted" id="cfS2t">idle</span></div></div></div>
          <p class="small muted" style="margin-top:6px">${scale === 'today' ? 'Today\'s file is small: one partition, one task per stage.' : 'A month of payments: 320 partitions of 128 MB run in waves over 8 cores.'}</p>`;
        if (active) animate(active);
      }
      async function animate(kind) {
        const { p, p2 } = parts();
        const cores = [...$('cfCluster').querySelectorAll('.core')];
        const run = async (bar, label, n, waveMs) => {
          const waves = Math.ceil(n / 8);
          for (let w = 0; w < waves; w++) {
            const k = Math.min(8, n - w * 8);
            cores.forEach((c, i) => c.classList.toggle('busy', i < k));
            $(bar).style.width = Math.round(((w + 1) / waves) * 100) + '%';
            $(label).textContent = `${Math.min(n, (w + 1) * 8)}/${n} done`;
            await sleep(waveMs);
          }
          cores.forEach((c) => c.classList.remove('busy'));
        };
        busy = true;
        if (kind === 'infer') { $('cfS2t').textContent = 'not needed'; await run('cfS1', 'cfS1t', p, p > 1 ? 40 : 700); }
        else { await run('cfS1', 'cfS1t', p, p > 1 ? 45 : 700); $('cfDrv').textContent = 'Shuffle: rows grouped by bank'; await sleep(500); await run('cfS2', 'cfS2t', p2, 500); $('cfDrv').textContent = 'Job finished'; }
        busy = false;
      }
      function drawData() {
        const box = $('cfData');
        const ghost = (html, note) => `<p class="small muted" style="margin-bottom:6px">${note}</p><div style="opacity:.55;border:2px dashed var(--line);border-radius:8px">${html}</div>`;
        if (cur < 3) {
          box.innerHTML = `<div class="note">Nothing read yet. The reader only holds options:<br><code>${cur >= 1 ? 'header=True' : ''}${cur >= 2 ? ', inferSchema=True' : ''}${cur < 1 ? '(none)' : ''}</code></div>`; return;
        }
        if (cur === 3) { box.innerHTML = `<p class="small muted" style="margin-bottom:6px">What <code>df</code> holds right now: a schema. Types came from the inference scan.</p><div class="o-text">${esc(PYSPARK.printSchema(env.df.schema))}</div>`; return; }
        if (cur === 4) { box.innerHTML = ghost(NB.tableHtml({ schema: env.failed.schema.filter((f) => ['txn_id', 'bank_code', 'amount', 'status', 'response_code'].includes(f.name)), rows: env.failed.rows.slice(0, 5) }), 'Not computed. If you ran an action, rows like these would come back (shown here for teaching):'); return; }
        if (cur === 5) { box.innerHTML = ghost(NB.tableHtml({ schema: env.by_bank.schema, rows: env.by_bank.rows }), 'Still not computed. The plan would produce:'); return; }
        const sorted = env.by_bank.rows.slice().sort((a, b) => b.count - a.count);
        box.innerHTML = `<p class="small" style="margin-bottom:6px"><b>Computed.</b> ${sorted[0].bank_code} has the most failed payments today: <b>${sorted[0].count}</b>.</p>${NB.tableHtml({ schema: env.by_bank.schema, rows: env.by_bank.rows })}<p class="say small" style="margin-top:8px"><b>Your turn:</b> type these lines yourself in Experience 7, then sort with <code>.orderBy(F.desc("count"))</code>.</p>`;
      }
      function go(i) {
        if (busy) return;
        cur = Math.max(-1, Math.min(STEPS.length - 1, i));
        const st = STEPS[cur];
        drawCode(); drawPlan(st && st.job === 'action');
        drawCluster(st && st.job);
        drawData();
        $('cfExplain').innerHTML = st ? `<span class="label">Line ${cur + 1} of ${PY.length}</span><h3>${st.t}</h3><p>${st.x}</p>` : '<h3>Press “Next line” to start</h3><p class="muted">Seven lines answer the ops head\'s question. Only two of them make the cluster work. Guess which before you step through.</p>';
        $('cfBack').disabled = cur < 0; $('cfNext').disabled = cur >= STEPS.length - 1;
        if (cur === STEPS.length - 1) M1.markDone('codeflow');
      }
      $('cfNext').addEventListener('click', () => go(cur + 1));
      $('cfBack').addEventListener('click', () => go(cur - 1));
      $('cfPlay').addEventListener('click', async () => {
        go(-1);
        for (let i = 0; i < STEPS.length; i++) { await sleep(250); while (busy) await sleep(100); go(i); await sleep(STEPS[i].job ? 2200 : 1500); while (busy) await sleep(100); }
      });
      go(-1);
    },
  });
})();
