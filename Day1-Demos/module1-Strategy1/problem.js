/* problem.js: Experience 5, PayFlow's problems connected to the concepts that solve them. */
(function () {
  'use strict';
  const CONCEPTS = [
    { id: 'spark', t: 'Spark cluster and partitions', d: 'Split the data, run tasks in parallel', go: 'concept' },
    { id: 'lake', t: 'Lakehouse', d: 'One open copy for BI, ML and streaming', go: 'concept' },
    { id: 'medal', t: 'Medallion layers', d: 'Bronze → Silver → Gold, traceable', go: 'concept' },
    { id: 'schema', t: 'DataFrames and schemas', d: 'Typed columns, inspect before you trust', go: 'write' },
    { id: 'stream', t: 'Batch vs streaming', d: 'Process on a schedule, or as it arrives', go: 'concept' },
    { id: 'sql', t: 'PySpark + Spark SQL', d: 'Two languages, one engine', go: 'codeflow' },
    { id: 'serverless', t: 'Serverless compute', d: 'Compute only while code runs', go: 'tool' },
  ];
  const PAINS = [
    { id: 'p1', t: 'Month-end processing takes 6 hours', s: 'The settlement job reads 40 GB on one server and finishes after the bank cut-off.', cause: 'One machine reads every row in sequence. Adding RAM does not help much.', c: 'spark', before: ['6 h', 'one server'], after: ['≈ 6 min', '8 workers in parallel'], where: 'Experience 2 → Spark cluster: slide the workers and watch the waves shrink.' },
    { id: 'p2', t: 'Finance and BI report different failure rates', s: 'Data is copied from the lake into a warehouse every night. Two copies drift apart.', cause: 'Two storage systems with two load processes give two versions of the truth.', c: 'lake', before: ['2 copies', '2 different numbers'], after: ['1 copy', 'Delta tables read by every tool'], where: 'Experience 2 → Lakehouse comparison table.' },
    { id: 'p3', t: 'Nobody can trace a wrong number to its source', s: 'The ops dashboard shows 19% failures for SBI, and nobody can prove where it came from.', cause: 'Raw files were overwritten after loading. There is no audit trail.', c: 'medal', before: ['Hours', 'of guessing'], after: ['1 query', 'Gold → Silver → Bronze → file line'], where: 'Experience 2 → Medallion: follow one payment through the layers.' },
    { id: 'p4', t: 'Loads break when a bank changes its file', s: 'A bank sent text in the amount column and the 3 am load crashed.', cause: 'Data was loaded without checking schema or types, so one bad value stopped everything.', c: 'schema', before: ['Crash', 'at 3 am'], after: ['2 rows flagged', 'the rest loaded'], where: 'Experience 7 → compare printSchema with and without inferSchema, then try mode FAILFAST.' },
    { id: 'p5', t: 'The fraud team hears about failures next morning', s: 'A spike of UPI failures at 7 pm was only spotted in the 9 am report.', cause: 'Everything runs as one nightly batch, even data that needs action within seconds.', c: 'stream', before: ['14 h', 'delay'], after: ['≈ 5 s', 'micro-batches'], where: 'Experience 2 → Batch vs streaming: watch the waiting payments pile up.' },
    { id: 'p6', t: 'Analysts write SQL, engineers write Python', s: 'The failure-rate KPI exists twice, in a SQL view and in a Python script, with different rounding.', cause: 'Separate tools for separate skills means the same logic is written twice.', c: 'sql', before: ['2 versions', 'of one KPI'], after: ['1 engine', 'same plan from either language'], where: 'Experience 4 → switch the code to “Same in SQL”.' },
    { id: 'p7', t: 'Servers are paid for all night, used for one hour', s: 'The reporting cluster runs 24 hours a day for a one-hour job.', cause: 'Fixed servers cost money whether or not they do work.', c: 'serverless', before: ['24 h', 'billed per day'], after: ['≈ 1 h', 'billed only while running'], where: 'Experience 1 → Compute: start the classic cluster and compare with serverless.' },
  ];

  M1.reg('problem', {
    n: 5, title: 'Problem → concepts', sub: 'Why each idea exists',
    init() {
      const board = document.getElementById('board'), detail = document.getElementById('pbDetail'), modes = document.getElementById('pbMode');
      let mode = 'show', sel = null; const solved = new Set();
      modes.innerHTML = '<button class="chip" data-m="show" aria-pressed="true">Show answers</button><button class="chip" data-m="guess" aria-pressed="false">Room guesses first</button>';
      modes.querySelectorAll('.chip').forEach((b) => b.addEventListener('click', () => { mode = b.dataset.m; modes.querySelectorAll('.chip').forEach((x) => x.setAttribute('aria-pressed', String(x === b))); sel = null; draw(); intro(); }));
      board.innerHTML = `<svg class="wires" aria-hidden="true"></svg>
        <div><span class="label">PayFlow problems</span><div class="pains" style="margin-top:6px">${PAINS.map((p) => `<button class="pain" data-p="${p.id}" aria-pressed="false"><b>${p.t}</b><span class="small muted">${p.s}</span></button>`).join('')}</div></div>
        <div class="mid"></div>
        <div><span class="label">Module 1 concepts</span><div class="concepts" style="margin-top:6px">${CONCEPTS.map((c) => `<button class="cpt" data-c="${c.id}"><b>${c.t}</b><span class="small muted">${c.d}</span></button>`).join('')}</div></div>`;
      const svg = board.querySelector('svg');
      const wire = (pid, cid, dim) => {
        const pb = board.querySelector(`[data-p="${pid}"]`).getBoundingClientRect(), cb = board.querySelector(`[data-c="${cid}"]`).getBoundingClientRect(), bb = board.getBoundingClientRect();
        const x1 = pb.right - bb.left, y1 = pb.top + pb.height / 2 - bb.top, x2 = cb.left - bb.left, y2 = cb.top + cb.height / 2 - bb.top, mx = (x1 + x2) / 2;
        return `<path class="${dim ? 'dim' : ''}" d="M${x1} ${y1} C${mx} ${y1} ${mx} ${y2} ${x2} ${y2}"/>`;
      };
      const draw = () => {
        board.querySelectorAll('.pain').forEach((b) => { b.setAttribute('aria-pressed', String(b.dataset.p === sel)); b.classList.toggle('solved', solved.has(b.dataset.p)); });
        const p = PAINS.find((x) => x.id === sel);
        board.querySelectorAll('.cpt').forEach((b) => b.classList.toggle('lit', !!p && (mode === 'show' || solved.has(p.id)) && b.dataset.c === p.c));
        svg.innerHTML = [...solved].filter((id) => id !== sel).map((id) => wire(id, PAINS.find((x) => x.id === id).c, true)).join('') +
          (p && (mode === 'show' || solved.has(p.id)) ? wire(p.id, p.c, false) : '');
        const w = svg.querySelector('path:not(.dim)');
        if (w && w.getTotalLength) { const L = w.getTotalLength(); w.style.strokeDasharray = L; w.style.strokeDashoffset = L; w.getBoundingClientRect(); w.style.transition = 'stroke-dashoffset .6s ease'; w.style.strokeDashoffset = 0; }
      };
      const show = (p) => {
        const c = CONCEPTS.find((x) => x.id === p.c);
        detail.innerHTML = `<div class="grid2 half"><div class="stack"><span class="label">Problem</span><h3>${p.t}</h3><p>${p.s}</p><p><b>Root cause:</b> ${p.cause}</p></div>
          <div class="stack"><span class="label">Concept that fixes it</span><h3 style="color:var(--spark)">${c.t}</h3>
          <div class="ba"><div class="b4"><span class="small">Before</span><b>${p.before[0]}</b><span class="small">${p.before[1]}</span></div><div class="af"><span class="small">After</span><b>${p.after[0]}</b><span class="small">${p.after[1]}</span></div></div>
          <p class="note small"><b>See it today:</b> ${p.where}</p><div><button class="btn ghost" data-go="${c.go}">Open that experience</button></div></div></div>`;
        detail.querySelector('[data-go]').addEventListener('click', (e) => M1.open && M1.open(e.target.dataset.go));
      };
      const intro = () => {
        detail.innerHTML = mode === 'show' ? '<h3>Click a problem</h3><p class="muted">Each of the seven problems is real for a payments company. Each one is the reason a Module 1 idea exists.</p>'
          : '<h3>Room guesses first</h3><p class="muted">Click a problem, ask the room which concept fixes it, then click that concept. Wrong answers shake.</p>';
      };
      const complete = (p) => { solved.add(p.id); draw(); show(p); if (solved.size === PAINS.length) { M1.markDone('problem'); M1.toast('All seven problems solved.'); } };
      board.querySelectorAll('.pain').forEach((b) => b.addEventListener('click', () => {
        sel = b.dataset.p; const p = PAINS.find((x) => x.id === sel);
        if (mode === 'show') complete(p);
        else { draw(); if (solved.has(p.id)) show(p); else detail.innerHTML = `<h3>${p.t}</h3><p>${p.s}</p><p class="say" style="margin-top:8px"><b>Room:</b> which concept on the right fixes this?</p>`; }
      }));
      board.querySelectorAll('.cpt').forEach((b) => b.addEventListener('click', () => {
        if (mode !== 'guess' || !sel) return;
        const p = PAINS.find((x) => x.id === sel);
        if (b.dataset.c === p.c) complete(p);
        else { b.classList.remove('wrong'); void b.offsetWidth; b.classList.add('wrong'); M1.toast('Not this one. Think about the root cause: ' + p.cause.split('.')[0].toLowerCase() + '.'); }
      }));
      window.addEventListener('resize', draw);
      this.redraw = draw;
      intro();
    },
    onShow() { if (this.redraw) setTimeout(this.redraw, 30); },
  });
})();
