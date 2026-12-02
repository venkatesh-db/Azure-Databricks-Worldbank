/* notebook.js: a notebook UI (cells, editor, outputs, Spark job bars, diagnose error) on top of PYSPARK.Session. */
(function (root) {
  'use strict';
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

  /* ---------- syntax colouring ---------- */
  const PY_KW = /^(from|import|as|def|return|if|else|elif|for|in|not|and|or|is|None|True|False|lambda|with|print|display)$/;
  const SQL_KW = /^(SELECT|FROM|WHERE|GROUP|BY|ORDER|HAVING|LIMIT|AS|AND|OR|NOT|IS|NULL|IN|LIKE|BETWEEN|CASE|WHEN|THEN|ELSE|END|DESC|ASC|DISTINCT|SHOW|TABLES|DESCRIBE|CREATE|REPLACE|TEMP|VIEW|COUNT|SUM|AVG|MIN|MAX|ROUND|UPPER|LOWER|TRIM)$/i;
  function highlight(code) {
    const lines = code.split('\n');
    const isSql = /^\s*%sql/.test(lines[0] || '');
    return lines.map((ln, idx) => {
      if (idx === 0 && /^\s*%\w+/.test(ln)) return '<span class="tok-mag">' + esc(ln) + '</span>';
      let out = '', i = 0;
      while (i < ln.length) {
        const rest = ln.slice(i);
        let m;
        if ((!isSql && rest[0] === '#') || (isSql && rest.startsWith('--'))) { out += '<span class="tok-com">' + esc(rest) + '</span>'; break; }
        if ((m = /^[fFrR]?("""|'''|"[^"]*"?|'[^']*'?)/.exec(rest))) { out += '<span class="tok-str">' + esc(m[0]) + '</span>'; i += m[0].length; continue; }
        if ((m = /^\d+(\.\d+)?/.exec(rest))) { out += '<span class="tok-num">' + m[0] + '</span>'; i += m[0].length; continue; }
        if ((m = /^[A-Za-z_]\w*/.exec(rest))) {
          const w = m[0], after = ln[i + w.length];
          if ((isSql ? SQL_KW : PY_KW).test(w)) out += '<span class="tok-kw">' + w + '</span>';
          else if (after === '(') out += '<span class="tok-fn">' + w + '</span>';
          else out += w;
          i += w.length; continue;
        }
        out += esc(rest[0]); i++;
      }
      return out;
    }).join('\n') + '\n';
  }

  /* ---------- error diagnosis (plain-language help, like the assistant's Diagnose error) ---------- */
  function diagnose(err) {
    const m = err.message || '';
    const T = [
      [/UNRESOLVED_COLUMN/, 'Spark cannot find a column with that name. Check the spelling against <code>df.columns</code> or <code>df.printSchema()</code>. If you see <code>_c0, _c1</code> instead of names, you read the CSV without <code>header=True</code>.'],
      [/CANNOT_CONVERT_COLUMN_INTO_BOOL/, 'Python <code>and</code>, <code>or</code>, <code>not</code> and chained comparisons do not work on columns. Use <code>&amp;</code>, <code>|</code>, <code>~</code> and wrap each condition in brackets: <code>df.filter((df.amount &gt; 0) &amp; (df.status == "FAILED"))</code>. Python evaluates <code>&amp;</code> before <code>&gt;</code>, which is why the brackets are needed.'],
      [/DATATYPE_MISMATCH\.BINARY_OP/, 'An <code>&amp;</code> or <code>|</code> joined something that is not a true/false condition. Usually a missing pair of brackets: write <code>(df.a &gt; 0) &amp; (df.b == "X")</code>.'],
      [/QUERY_ONLY_CORRUPT_RECORD_COLUMN/, 'Every line of this JSON file failed to parse, so Spark only has <code>_corrupt_record</code>. The file is one JSON array spread over many lines, but Spark reads JSON one record per line by default. Add <code>.option("multiLine", True)</code>.'],
      [/MALFORMED_RECORD_IN_PARSING/, 'FAILFAST stops at the first broken line, which is what you want in production to catch a bad file. To explore, use the default PERMISSIVE mode and count the damaged rows, or use DROPMALFORMED to skip them. Notice the error only appeared when you ran an action: reading is lazy.'],
      [/PATH_NOT_FOUND|FileNotFoundException/, 'That path does not exist. List the folder first with <code>display(dbutils.fs.ls("/Volumes/dbw_payflow_lab/landing/raw"))</code> and copy the exact file name. Paths are case-sensitive.'],
      [/TABLE_OR_VIEW_NOT_FOUND/, 'SQL can only see tables and views. Register your DataFrame first: <code>df.createOrReplaceTempView("payments")</code>, then query <code>payments</code>.'],
      [/MISSING_AGGREGATION/, 'Every column in SELECT must either be in GROUP BY or be wrapped in an aggregate such as COUNT, SUM or AVG.'],
      [/MISSING_GROUP_BY/, 'You used an aggregate (COUNT, SUM, ...) next to plain columns. Add <code>GROUP BY</code> for the plain columns.'],
      [/PARSE_SYNTAX_ERROR/, 'The SQL does not parse. Check commas between columns, single quotes around text (<code>\'FAILED\'</code>) and keyword order: SELECT, FROM, WHERE, GROUP BY, ORDER BY, LIMIT.'],
      [/UNRESOLVED_ROUTINE/, 'That function name is not known here. Check the spelling, or use one from the cheat sheet.'],
      [/FILTER_NOT_BOOLEAN/, 'A filter needs a true/false condition, for example <code>df.amount &gt; 0</code>, not just a column.'],
      [/name '(col|lit|sum|count|avg|upper|when)' is not defined/, 'Functions such as <code>col</code> live in <code>pyspark.sql.functions</code>. Add <code>from pyspark.sql.functions import col</code>, or <code>from pyspark.sql import functions as F</code> and write <code>F.col</code>.'],
      [/name 'F' is not defined/, 'Add <code>from pyspark.sql import functions as F</code> at the top of the cell.'],
      [/is not defined/, 'Python does not know that name yet. Run the cell that creates it first. Cells share variables, but only after they have run.'],
      [/has no attribute/, 'Method names are case-sensitive (<code>printSchema</code>, not <code>printschema</code>). If you meant a column, check <code>df.columns</code>.'],
      [/has no len\(\)/, 'A DataFrame is a plan, not a list in memory. Use <code>df.count()</code> to count rows.'],
      [/IndentationError|unexpected indent/, 'Python lines must start at the left edge unless they continue a bracket. Remove the leading spaces, or wrap a long chain in brackets.'],
      [/SyntaxError|never closed|unterminated/, 'Check that every bracket and quote is closed. Long method chains are easiest inside one pair of brackets, one method per line.'],
      [/Joins arrive/, 'Joining comes in Module 4. For now, query one DataFrame or view at a time.'],
    ];
    const hit = T.find(([re]) => re.test(m) || re.test(err.etype));
    return hit ? hit[1] : 'Read the first line of the error: it names the problem. Then check the cheat sheet for the right syntax.';
  }

  /* ---------- output rendering ---------- */
  function fmt(v, type) {
    if (v === null || v === undefined) return '<td class="null">null</td>';
    const num = typeof v === 'number';
    return `<td class="${num ? 'num' : ''}">${esc(root.PYSPARK.fmtCell(v, type))}</td>`;
  }
  function chartSvg(schema, rows) {
    const cat = schema.find((f) => f.type === 'string' || f.type === 'date' || f.type === 'int') || schema[0];
    const val = schema.find((f) => f !== cat && ['int', 'bigint', 'double'].includes(f.type));
    if (!cat || !val) return '<p class="muted small">A chart needs one label column and one number column.</p>';
    const data = rows.filter((r) => r[val.name] != null).slice(0, 24);
    const max = Math.max(...data.map((r) => Number(r[val.name])), 0) || 1;
    const W = 640, bh = 22, gap = 6, left = 120, H = data.length * (bh + gap) + 24;
    const bars = data.map((r, i) => {
      const w = Math.max(1, (Number(r[val.name]) / max) * (W - left - 70)), y = i * (bh + gap) + 4;
      return `<text x="${left - 8}" y="${y + 15}" text-anchor="end" class="lab-m">${esc(root.PYSPARK.fmtCell(r[cat.name], cat.type)).slice(0, 16)}</text>` +
        `<rect x="${left}" y="${y}" width="${w}" height="${bh}" rx="4" fill="var(--accent)"></rect>` +
        `<text x="${left + w + 6}" y="${y + 15}" class="lab">${esc(root.PYSPARK.fmtCell(r[val.name], val.type))}</text>`;
    }).join('');
    return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(val.name)} by ${esc(cat.name)}">${bars}<text x="${left}" y="${H - 4}" class="lab-m">${esc(val.name)} by ${esc(cat.name)}</text></svg>`;
  }
  function tableHtml(o, cap = 200) {
    const rows = o.rows.slice(0, cap);
    const head = o.schema.map((f) => `<th>${esc(f.name)}<small>${esc(root.PYSPARK.simpleType(f))}</small></th>`).join('');
    const body = rows.map((r) => '<tr>' + o.schema.map((f) => fmt(r[f.name], f.type)).join('') + '</tr>').join('');
    return `<div class="tw"><table class="t"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
  }
  function renderOutputs(host, res, extraMs) {
    const parts = [];
    for (const o of res.outputs) {
      if (o.type === 'jobs') {
        const st = o.jobs.reduce((s, j) => s + j.stages.length, 0), tk = o.jobs.reduce((s, j) => s + j.stages.reduce((a, b) => a + b.tasks, 0), 0);
        parts.push(`<details class="jobs"><summary>(${o.jobs.length}) Spark Job${o.jobs.length > 1 ? 's' : ''} · ${st} stage${st > 1 ? 's' : ''} · ${tk} task${tk > 1 ? 's' : ''}</summary>` +
          o.jobs.map((j) => `<div class="job"><b>Job ${j.id}</b> <span class="muted">${esc(j.action)}</span>` +
            j.stages.map((s) => `<div class="stage"><span>Stage ${s.id}: ${s.tasks}/${s.tasks} task${s.tasks > 1 ? 's' : ''}</span><span class="tb"><i></i></span><span class="muted small">done</span></div><div class="muted small" style="margin-left:2px">${esc(s.note)}</div>`).join('') + '</div>').join('') + '</details>');
      } else if (o.type === 'table') {
        const id = 't' + Math.random().toString(36).slice(2, 8);
        parts.push(`<div data-tbl="${id}"><div class="row" style="margin-bottom:6px"><button class="chip" aria-pressed="true" data-view="table">Table</button><button class="chip" aria-pressed="false" data-view="chart">Chart</button></div>` +
          `<div data-pane="table">${tableHtml(o)}</div><div data-pane="chart" hidden class="viz">${chartSvg(o.schema, o.rows)}</div>` +
          `<div class="o-meta" style="margin-top:6px"><span>${o.rows.length.toLocaleString('en-US')} row${o.rows.length === 1 ? '' : 's'}${o.rows.length > 200 ? ' · showing the first 200' : ''}</span></div></div>`);
      } else if (o.type === 'text') parts.push(`<div class="o-text">${esc(o.text)}</div>`);
      else if (o.type === 'stdout') parts.push(`<div class="o-text">${esc(o.text)}</div>`);
      else if (o.type === 'out') parts.push(`<div class="o-out">${esc(o.text)}</div>`);
      else if (o.type === 'dfinfo') parts.push(`<div class="o-info">▸ ${esc(o.text)}</div>`);
      else if (o.type === 'md') parts.push(`<div class="md">${mdHtml(o.text)}</div>`);
      else if (o.type === 'error') {
        parts.push(`<div class="o-err"><b>${esc(o.etype)}:</b> ${esc(o.message)}<div class="row" style="margin-top:8px"><button class="btn quiet" data-diag>Diagnose error</button></div><div class="o-tip" hidden>${diagnose(o)}</div></div>`);
      }
    }
    const secs = ((res.ms + extraMs) / 1000).toFixed(2);
    parts.push(`<div class="o-meta"><span>Command took ${secs} s</span><span>on serverless compute</span></div>`);
    host.innerHTML = parts.join('');
    host.querySelectorAll('[data-diag]').forEach((b) => b.addEventListener('click', () => { b.closest('.o-err').querySelector('.o-tip').hidden = false; b.remove(); }));
    host.querySelectorAll('details.jobs').forEach((d) => d.addEventListener('toggle', () => {
      if (d.open) d.querySelectorAll('.tb i').forEach((i, k) => setTimeout(() => { i.style.width = '100%'; }, 120 + k * 250));
    }));
    host.querySelectorAll('[data-tbl]').forEach((w) => w.querySelectorAll('[data-view]').forEach((b) => b.addEventListener('click', () => {
      w.querySelectorAll('[data-view]').forEach((x) => x.setAttribute('aria-pressed', String(x === b)));
      w.querySelectorAll('[data-pane]').forEach((p) => { p.hidden = p.dataset.pane !== b.dataset.view; });
    })));
  }
  function mdHtml(t) {
    return t.split('\n').map((l) => {
      let h = esc(l).replace(/\*\*(.+?)\*\*/g, '<b>$1</b>').replace(/`(.+?)`/g, '<code>$1</code>');
      if (/^###\s/.test(l)) return '<h3>' + h.replace(/^###\s/, '') + '</h3>';
      if (/^##?\s/.test(l)) return '<h3>' + h.replace(/^##?\s/, '') + '</h3>';
      if (/^[-*]\s/.test(l)) return '<div>• ' + h.slice(2) + '</div>';
      return h ? '<p>' + h + '</p>' : '';
    }).join('');
  }

  /* ---------- the notebook ---------- */
  class Notebook {
    constructor(host, opts) {
      this.host = host; this.opts = opts; this.session = opts.session; this.cells = [];
      this.state = 'off';
      host.innerHTML = `<div class="nb-head"><input class="nb-title" id="${opts.id}-title" value="${esc(opts.title || 'Untitled notebook')}" aria-label="Notebook title">` +
        `<div class="row"><span class="pill">Python</span><button class="conn" id="${opts.id}-conn"><i></i><span>Connect</span></button></div></div><div class="cells"></div>` +
        `<div class="addcell"><button class="btn quiet" data-add="python">+ Code</button><button class="btn quiet" data-add="sql">+ SQL</button><button class="btn quiet" data-add="md">+ Text</button></div>`;
      this.list = host.querySelector('.cells');
      this.conn = host.querySelector('.conn');
      this.conn.addEventListener('click', () => this.connect());
      host.querySelectorAll('[data-add]').forEach((b) => b.addEventListener('click', () => {
        const c = this.add(b.dataset.add === 'sql' ? '%sql\n' : b.dataset.add === 'md' ? '%md\n' : '');
        c.ta.focus();
      }));
      (opts.cells || ['']).forEach((code) => this.add(code));
    }
    connect() {
      if (this.state !== 'off') return Promise.resolve();
      this.state = 'wait';
      this.conn.className = 'conn wait'; this.conn.querySelector('span').textContent = 'Connecting to serverless…';
      if (this.opts.onConnect) this.opts.onConnect('wait');
      return new Promise((res) => setTimeout(() => {
        this.state = 'on'; this.conn.className = 'conn on'; this.conn.querySelector('span').textContent = 'Serverless';
        if (this.opts.onConnect) this.opts.onConnect('on');
        res();
      }, this.opts.fastConnect ? 700 : 1600));
    }
    add(code, after) {
      const el = document.createElement('div');
      el.className = 'cell';
      const id = this.opts.id + '-c' + (this.seq = (this.seq || 0) + 1);
      el.innerHTML = `<div class="ch"><button class="run" title="Run cell (Shift+Enter)">▶ Run</button><span class="lang"></span><span class="sp"></span><span class="cnt"></span><button data-up title="Move up">↑</button><button data-del title="Delete cell">✕</button></div>` +
        `<div class="ed"><div class="lnum"></div><pre aria-hidden="true"></pre><textarea id="${id}" spellcheck="false" autocapitalize="off" autocomplete="off" aria-label="Code cell"></textarea></div><div class="outs"></div>`;
      const cell = { el, ta: el.querySelector('textarea'), pre: el.querySelector('pre'), outs: el.querySelector('.outs'), lnum: el.querySelector('.lnum'), lang: el.querySelector('.lang'), cnt: el.querySelector('.cnt') };
      cell.ta.value = code;
      const sync = () => {
        cell.pre.innerHTML = highlight(cell.ta.value);
        const n = cell.ta.value.split('\n').length;
        cell.lnum.innerHTML = Array.from({ length: n }, (_, k) => '<div>' + (k + 1) + '</div>').join('');
        const mg = /^\s*%(\w+)/.exec(cell.ta.value);
        cell.lang.textContent = mg ? mg[1].toUpperCase() : 'PYTHON';
      };
      cell.sync = sync;
      cell.ta.addEventListener('input', sync);
      cell.ta.addEventListener('focus', () => { this.cells.forEach((c) => c.el.classList.remove('focus')); el.classList.add('focus'); });
      cell.ta.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' && (e.shiftKey || e.metaKey || e.ctrlKey)) {
          e.preventDefault();
          this.run(cell).then(() => {
            if (e.shiftKey) {
              const k = this.cells.indexOf(cell);
              const nx = this.cells[k + 1] || this.add('');
              nx.ta.focus();
            }
          });
        } else if (e.key === 'Tab') {
          e.preventDefault();
          const s = cell.ta.selectionStart;
          cell.ta.setRangeText('    ', s, cell.ta.selectionEnd, 'end'); sync();
        }
      });
      el.querySelector('.run').addEventListener('click', () => this.run(cell));
      el.querySelector('[data-del]').addEventListener('click', () => { if (this.cells.length > 1) { el.remove(); this.cells.splice(this.cells.indexOf(cell), 1); } });
      el.querySelector('[data-up]').addEventListener('click', () => {
        const k = this.cells.indexOf(cell); if (k < 1) return;
        this.list.insertBefore(el, this.cells[k - 1].el); this.cells.splice(k, 1); this.cells.splice(k - 1, 0, cell);
      });
      if (after) { this.list.insertBefore(el, after.el.nextSibling); this.cells.splice(this.cells.indexOf(after) + 1, 0, cell); }
      else { this.list.appendChild(el); this.cells.push(cell); }
      sync();
      return cell;
    }
    async run(cell) {
      const code = cell.ta.value;
      if (!code.trim()) return;
      const isMd = /^\s*%md/.test(code);
      const first = !isMd && this.state !== 'on';
      if (!isMd) cell.outs.innerHTML = `<div class="o-meta"><span class="status pend"><i></i>${first ? 'Waiting for compute…' : 'Running…'}</span></div>`;
      if (first) await this.connect();
      if (!isMd) await new Promise((r) => setTimeout(r, 180));
      const res = this.session.run(code);
      const jobs = res.outputs.filter((o) => o.type === 'jobs').reduce((s, o) => s + o.jobs.length, 0);
      if (jobs) await new Promise((r) => setTimeout(r, 120 * jobs));
      if (isMd) { cell.outs.innerHTML = `<div class="md">${mdHtml(res.outputs.find((o) => o.type === 'md').text)}</div>`; return res; }
      this.runCount = (this.runCount || 0) + 1;
      cell.cnt.textContent = '[' + this.runCount + ']';
      renderOutputs(cell.outs, res, 240 + jobs * 310 + (first ? 1600 : 0));
      if (this.opts.onRun) this.opts.onRun(res, cell);
      return res;
    }
    insert(code, runIt) {
      const last = this.cells[this.cells.length - 1];
      const c = last && !last.ta.value.trim() ? (last.ta.value = code, last.sync(), last) : this.add(code);
      c.el.scrollIntoView({ behavior: 'smooth', block: 'center' });
      if (runIt) this.run(c);
      return c;
    }
  }

  root.NB = { Notebook, highlight, renderOutputs, tableHtml, diagnose, esc };
})(window);
