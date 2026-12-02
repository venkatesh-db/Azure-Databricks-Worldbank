/* architecture.js: Experience 6, the PayFlow platform end to end, with animated data paths. */
(function () {
  'use strict';
  const { esc } = M1;
  const N = {
    core: [20, 70, 'Core banking DB', 'payment instructions', 'src'], upi: [20, 160, 'UPI and card switch', 'live payment events', 'src'],
    files: [20, 250, 'Bank and merchant files', 'CSV and JSON drops', 'src'], codes: [20, 340, 'Reference data', 'bank response codes', 'src'],
    adf: [205, 90, 'Azure Data Factory', 'scheduled batch copy', 'ing'], eh: [205, 180, 'Azure Event Hubs', 'Kafka-compatible stream', 'ing'], sftp: [205, 290, 'SFTP file drop', 'partner uploads', 'ing'],
    adls: [390, 120, 'ADLS Gen2 · landing', 'raw files (volume)', 'sto'], delta: [390, 290, 'ADLS Gen2 · Delta', 'bronze · silver · gold', 'sto'],
    autoloader: [600, 70, 'Auto Loader', 'only new files', 'dbx'], compute: [600, 150, 'Serverless Spark', 'notebooks run here', 'dbx'],
    pipelines: [600, 230, 'Lakeflow Pipelines', 'Bronze → Silver → Gold', 'dbx'], jobs: [600, 310, 'Lakeflow Jobs', 'schedule · retry · alert', 'dbx'],
    wh: [835, 90, 'SQL warehouse', 'wh-payflow-lab', 'srv'], dash: [835, 180, 'AI/BI dashboards', 'and SQL alerts', 'srv'], ml: [835, 290, 'Model serving', 'fraud score', 'srv'],
    pbi: [1010, 90, 'Power BI', 'executive report', 'use'], ops: [1010, 180, 'Ops and finance', 'analysts', 'use'], fraud: [1010, 290, 'Fraud team', 'alerts in seconds', 'use'],
    entra: [20, 505, 'Microsoft Entra ID', 'sign-in · groups', 'plt'], kv: [240, 505, 'Azure Key Vault', 'secrets', 'plt'], monitor: [460, 505, 'Azure Monitor', 'logs · metrics', 'plt'],
    cost: [680, 505, 'Cost Management', 'budgets · alerts', 'plt'], git: [900, 505, 'GitHub / Azure DevOps', 'Git folders', 'plt'],
  };
  const W = 160, H = 56;
  const UC = [585, 400, 220, 44];
  const INFO = {
    core: ['PayFlow\'s transaction database (OLTP).', 'Holds every payment instruction and its current status.', 'Data Factory copies yesterday\'s rows each night over a private connection.', 'Ingestion ideas: Day 1, Module 2', 'Lakeflow Connect database connectors, CDC tools'],
    upi: ['Live events from the UPI and card switch.', 'About 25 payments per second at peak, each as a JSON event.', 'Publishes events to Event Hubs.', 'Streaming tables: Day 2, Module 3', 'Apache Kafka, Confluent'],
    files: ['Files sent by partner banks and merchants.', 'Today\'s payments.csv, merchants.json, customers.json and refunds.csv.', 'Uploaded over SFTP or copied by Data Factory into the landing volume.', 'You read these today: Experience 7', 'Logic Apps, direct Blob upload'],
    codes: ['Reference data that rarely changes.', 'bank_response_codes.csv explains what U30, 51 and 91 mean.', 'Dropped next to the payment files.', 'Silver joins: Day 1, Module 4', 'A master-data service'],
    adf: ['Azure Data Factory: managed copy and scheduling.', 'Copies core-banking extracts into the landing volume every night.', 'Writes to ADLS Gen2 with a managed identity.', 'Mentioned in Day 1, Module 2', 'Lakeflow Connect, Databricks Jobs'],
    eh: ['Azure Event Hubs: a Kafka-compatible event stream.', 'Buffers live UPI events so nothing is lost if processing pauses.', 'Spark reads it with readStream and the Kafka connector.', 'Day 2, Module 3', 'Apache Kafka'],
    sftp: ['A secure file drop for partners.', 'Banks upload their daily files here.', 'Files land in the raw volume in ADLS Gen2.', 'Day 1, Module 2', 'Azure Blob SFTP support'],
    adls: ['Azure Data Lake Storage Gen2: the landing area.', 'Raw files exactly as received, shown in Databricks as /Volumes/dbw_payflow_lab/landing/raw.', 'Databricks reaches it through Unity Catalog using the access connector\'s managed identity.', 'Today: Experiences 1 and 7', 'Object storage on other clouds'],
    delta: ['Delta tables, stored in ADLS Gen2.', 'bronze.payments_raw, silver.payments, gold.gold_bank_performance.', 'Parquet files plus a _delta_log transaction log.', 'Day 1, Modules 2–5 and Day 2', 'Apache Iceberg'],
    autoloader: ['Auto Loader: incremental file ingestion.', 'Picks up only the files that arrived since the last run.', 'spark.readStream.format("cloudFiles")', 'Day 1, Module 2', 'COPY INTO'],
    compute: ['Serverless Spark compute.', 'Runs your notebook: read the files, filter, count, answer the ops head.', 'Attached from the compute selector in the notebook.', 'Today: every experience', 'Classic all-purpose clusters'],
    pipelines: ['Lakeflow Declarative Pipelines.', 'Builds Bronze → Silver → Gold with data-quality expectations.', 'Declared in SQL or Python; Databricks works out the order and retries.', 'Day 2, Module 3', 'Notebook jobs, dbt'],
    jobs: ['Lakeflow Jobs: orchestration.', 'Runs payflow_daily_workflow at 02:00 and emails on failure.', 'Calls notebooks and pipelines as tasks with dependencies.', 'Day 3, Module 3', 'Azure Data Factory, Airflow'],
    uc: ['Unity Catalog: governance for everything.', 'One set of permissions, column masks, lineage and audit for files and tables.', 'Every read and write is checked here first.', 'Today: Catalog Explorer. Day 2, Module 4', 'Hive metastore (legacy)'],
    wh: ['Databricks SQL warehouse.', 'wh-payflow-lab serves SQL to dashboards and Power BI.', 'JDBC/ODBC over HTTPS: server hostname and HTTP path.', 'Day 3, Module 1', 'Synapse dedicated SQL pool'],
    dash: ['AI/BI dashboards and SQL alerts.', 'Payment-operations dashboard; alert when the failure rate passes 15%.', 'Queries run on the SQL warehouse.', 'Day 3, Module 1', 'Power BI'],
    ml: ['Model serving.', 'Scores each payment for fraud risk as it happens.', 'A REST endpoint fed with features from Silver.', 'Beyond this course', 'Azure Machine Learning'],
    pbi: ['Power BI.', 'The executive payment-performance report.', 'Azure Databricks connector, Import or DirectQuery.', 'Day 3, Module 2', 'Tableau, Excel'],
    ops: ['Operations and finance analysts.', 'Watch failure rates and settle money with banks.', 'Use dashboards and the SQL editor.', 'Day 3', '-'],
    fraud: ['Fraud team and apps.', 'Need failed or risky payments within seconds.', 'Receive alerts and risk scores.', 'Day 2–3', '-'],
    entra: ['Microsoft Entra ID.', 'Single sign-on for every user and service principal.', 'Groups such as payflow_analysts sync into Databricks.', 'Day 2, Module 4', '-'],
    kv: ['Azure Key Vault.', 'Holds secrets such as the Event Hubs connection key.', 'Read in notebooks through a secret scope, never pasted into code.', 'Best practice, all days', '-'],
    monitor: ['Azure Monitor and Databricks system tables.', 'Logs, metrics and the audit trail.', 'Diagnostic settings stream workspace logs.', 'Day 3, Module 4', '-'],
    cost: ['Azure Cost Management.', 'Budgets and alerts on compute and storage spend.', 'Reads usage from the subscription; DBUs from system.billing.', 'Day 3, Module 4', '-'],
    git: ['GitHub or Azure DevOps.', 'Version control for notebooks and pipeline code.', 'Git folders in the workspace.', 'Good practice', '-'],
  };
  const MODES = {
    batch: { t: 'Batch · nightly files', nodes: ['core', 'files', 'codes', 'adf', 'sftp', 'adls', 'autoloader', 'compute', 'pipelines', 'jobs', 'delta', 'wh', 'pbi', 'dash', 'ops', 'uc'],
      edges: [['core', 'adf'], ['adf', 'adls'], ['files', 'sftp'], ['codes', 'sftp'], ['sftp', 'adls'], ['adls', 'autoloader'], ['autoloader', 'compute'], ['compute', 'pipelines'], ['jobs', 'pipelines'], ['pipelines', 'delta'], ['delta', 'wh'], ['wh', 'pbi'], ['wh', 'dash'], ['dash', 'ops']],
      steps: ['Banks and the core system produce files and extracts overnight.', 'Data Factory and SFTP put them in the landing volume in ADLS Gen2.', 'At 02:00 Lakeflow Jobs starts the pipeline; Auto Loader picks up only the new files.', 'Lakeflow Pipelines builds Bronze, Silver and Gold Delta tables on serverless Spark.', 'The SQL warehouse serves Gold to Power BI and the ops dashboard by 06:00.'] },
    stream: { t: 'Streaming · live payments', nodes: ['upi', 'eh', 'pipelines', 'delta', 'ml', 'fraud', 'dash', 'ops', 'uc'],
      edges: [['upi', 'eh'], ['eh', 'pipelines'], ['pipelines', 'delta'], ['delta', 'ml'], ['ml', 'fraud'], ['delta', 'dash'], ['dash', 'ops']],
      steps: ['The UPI switch publishes each payment as an event.', 'Event Hubs buffers the events.', 'A streaming table in Lakeflow Pipelines reads them every few seconds into Bronze and Silver.', 'Model serving scores risky payments; alerts reach the fraud team within seconds.', 'The ops dashboard shows the live failure rate.'] },
    security: { t: 'Security and governance', nodes: ['entra', 'kv', 'uc', 'adls', 'delta', 'compute', 'wh', 'pbi', 'monitor', 'cost', 'git'],
      edges: [['entra', 'compute'], ['kv', 'compute'], ['adls', 'compute'], ['delta', 'wh'], ['wh', 'pbi']],
      steps: ['Everyone signs in with Microsoft Entra ID; groups decide roles.', 'Unity Catalog checks every read of the landing files and Delta tables, and masks customer data.', 'Secrets come from Key Vault, never from code.', 'Power BI inherits the same permissions through the SQL warehouse.', 'Azure Monitor, system tables and Cost Management keep the audit trail and the bill visible.'] },
    m1: { t: 'What you touch in Module 1', nodes: ['files', 'adls', 'compute', 'uc'],
      edges: [['files', 'sftp'], ['sftp', 'adls'], ['adls', 'compute']],
      steps: ['The bank files are already in the landing volume.', 'You browse them in Catalog Explorer, governed by Unity Catalog.', 'Your notebook on serverless Spark reads them as DataFrames.', 'You inspect schemas and data quality, and answer: which bank fails most?'] },
  };
  const center = (id) => (id === 'uc' ? [UC[0] + UC[2] / 2, UC[1] + UC[3] / 2] : [N[id][0] + W / 2, N[id][1] + H / 2]);
  const edgePath = (a, b) => {
    const [ax, ay] = center(a), [bx, by] = center(b);
    if (Math.abs(ax - bx) < 40) { const s = by > ay ? 1 : -1; return `M${ax} ${ay + (s * H) / 2} L${bx} ${by - (s * H) / 2}`; }
    const dir = bx > ax ? 1 : -1;
    const x1 = ax + (dir * W) / 2, x2 = bx - (dir * W) / 2, mx = (x1 + x2) / 2;
    return `M${x1} ${ay} C${mx} ${ay} ${mx} ${by} ${x2} ${by}`;
  };
  const ALL_EDGES = (() => { const s = new Map(); Object.values(MODES).forEach((m) => m.edges.forEach(([a, b]) => s.set(a + '-' + b, [a, b]))); return [...s.values()]; })();

  M1.reg('flow', {
    n: 6, title: 'Flow + tools', sub: 'The whole platform',
    init() {
      const arch = document.getElementById('arch'), detail = document.getElementById('flowDetail'), pathBox = document.getElementById('flowPath'), modes = document.getElementById('flowModes');
      const lanes = [[10, 'Sources'], [195, 'Ingest'], [380, 'Store'], [585, 'Azure Databricks'], [825, 'Serve'], [1000, 'Consume']];
      arch.innerHTML = `<svg viewBox="0 0 1190 580" role="img" aria-label="PayFlow data platform architecture">
        ${lanes.map(([x, t]) => `<rect x="${x}" y="8" width="${t === 'Azure Databricks' ? 235 : 180}" height="450" rx="10" class="lanebg"/><text x="${x + 12}" y="30" class="lanettl">${t}</text>`).join('')}
        <rect x="582" y="40" width="226" height="412" rx="12" class="dbx"/>
        <rect x="10" y="470" width="1170" height="100" rx="10" class="lanebg"/><text x="22" y="492" class="lanettl">Platform services</text>
        <g id="edges">${ALL_EDGES.map(([a, b]) => `<path id="e-${a}-${b}" class="aedge" d="${edgePath(a, b)}"/>`).join('')}</g>
        <g id="packets"></g>
        <g class="anode" data-n="uc" tabindex="0"><rect x="${UC[0]}" y="${UC[1]}" width="${UC[2]}" height="${UC[3]}" rx="10" class="uc"/><text x="${UC[0] + UC[2] / 2}" y="${UC[1] + 19}" text-anchor="middle" class="lab" font-weight="600">Unity Catalog</text><text x="${UC[0] + UC[2] / 2}" y="${UC[1] + 35}" text-anchor="middle" class="lab-m">permissions · lineage · audit</text></g>
        ${Object.entries(N).map(([id, [x, y, t, s]]) => `<g class="anode" data-n="${id}" tabindex="0"><rect x="${x}" y="${y}" width="${W}" height="${H}" rx="10"/><text x="${x + W / 2}" y="${y + 24}" text-anchor="middle" class="lab" font-weight="600">${esc(t)}</text><text x="${x + W / 2}" y="${y + 42}" text-anchor="middle" class="lab-m">${esc(s)}</text></g>`).join('')}</svg>`;
      const svg = arch.querySelector('svg');
      const reduce = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
      let mode = 'batch';
      const seenModes = new Set(), seenNodes = new Set();
      modes.innerHTML = Object.entries(MODES).map(([k, m]) => `<button class="chip" data-m="${k}" aria-pressed="${k === mode}">${m.t}</button>`).join('');
      const setMode = (k) => {
        mode = k; seenModes.add(k);
        const m = MODES[k];
        modes.querySelectorAll('.chip').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.m === k)));
        svg.querySelectorAll('.anode').forEach((g) => { const on = m.nodes.includes(g.dataset.n); g.classList.toggle('on', on); g.classList.toggle('off', !on); g.classList.toggle('m1', k === 'm1' && on); });
        svg.querySelectorAll('.aedge').forEach((e) => e.classList.toggle('on', m.edges.some(([a, b]) => e.id === `e-${a}-${b}`)));
        const pk = svg.querySelector('#packets'); pk.innerHTML = '';
        if (!reduce) m.edges.forEach(([a, b], i) => {
          for (let r = 0; r < 2; r++) pk.insertAdjacentHTML('beforeend', `<circle r="5" class="packet"><animateMotion dur="2.4s" begin="${(i * 0.25 + r * 1.2).toFixed(2)}s" repeatCount="indefinite"><mpath href="#e-${a}-${b}"/></animateMotion></circle>`);
        });
        pathBox.innerHTML = `<span class="label">The path</span><h3 style="margin:4px 0 8px">${m.t}</h3><ol style="margin:0;padding-left:20px;display:grid;gap:4px">${m.steps.map((s) => `<li>${s}</li>`).join('')}</ol>`;
        check();
      };
      const pick = (id) => {
        seenNodes.add(id);
        svg.querySelectorAll('.anode').forEach((g) => g.classList.toggle('sel', g.dataset.n === id));
        const [what, pf, how, mod, alt] = INFO[id];
        const title = id === 'uc' ? 'Unity Catalog' : N[id][2];
        detail.innerHTML = `<span class="label">${id === 'uc' ? 'Governance' : { src: 'Source', ing: 'Ingest', sto: 'Storage', dbx: 'Azure Databricks', srv: 'Serve', use: 'Consumer', plt: 'Platform service' }[N[id][4]]}</span><h3 style="margin:4px 0 8px">${esc(title)}</h3>
          <dl class="kv" style="grid-template-columns:120px minmax(0,1fr)"><dt>What it is</dt><dd style="font-family:var(--body)">${esc(what)}</dd><dt>At PayFlow</dt><dd style="font-family:var(--body)">${esc(pf)}</dd><dt>How it connects</dt><dd style="font-family:var(--body)">${esc(how)}</dd><dt>In this course</dt><dd style="font-family:var(--body)">${esc(mod)}</dd><dt>Alternatives</dt><dd style="font-family:var(--body)">${esc(alt)}</dd></dl>`;
        check();
      };
      const check = () => { if (seenModes.size === Object.keys(MODES).length && seenNodes.size >= 6) M1.markDone('flow'); };
      modes.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => setMode(b.dataset.m)));
      svg.querySelectorAll('.anode').forEach((g) => { g.addEventListener('click', () => pick(g.dataset.n)); g.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick(g.dataset.n); } }); });
      setMode('batch');
      detail.innerHTML = '<span class="label">Details</span><h3 style="margin:4px 0 6px">Click any box</h3><p class="muted">Try all four paths and open at least six boxes to complete this experience. Orange dots show data moving.</p>';
    },
  });
})();
