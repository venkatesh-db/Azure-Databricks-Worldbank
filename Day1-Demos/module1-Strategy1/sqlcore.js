/* sqlcore.js: the expression engine shared by PySpark Columns and Spark SQL.
   Expressions are small ASTs. They are bound to a schema (so unknown columns fail like Spark does),
   typed (so printSchema is right) and evaluated with SQL three-valued NULL logic. */
(function (root) {
  'use strict';

  class PyErr extends Error { constructor(type, msg) { super(msg); this.pyType = type; } }
  const E = (t, m) => new PyErr(t, m);

  const AGG = new Set(['count', 'sum', 'avg', 'min', 'max', 'stddev', 'count_distinct']);
  const ALIAS_FN = { mean: 'avg', ucase: 'upper', lcase: 'lower', len: 'length', char_length: 'length', substr: 'substring' };
  const SCALAR = {
    upper: (a) => (a == null ? null : String(a).toUpperCase()),
    lower: (a) => (a == null ? null : String(a).toLowerCase()),
    trim: (a) => (a == null ? null : String(a).trim()),
    round: (a, n = 0) => (a == null ? null : Number(Math.round(Number(a + 'e' + n)) + 'e-' + n)),
    abs: (a) => (a == null ? null : Math.abs(a)),
    coalesce: (...a) => { const v = a.find((x) => x != null); return v === undefined ? null : v; },
    length: (a) => (a == null ? null : String(a).length),
    concat: (...a) => (a.some((v) => v == null) ? null : a.join('')),
    substring: (s, p, l) => (s == null ? null : String(s).substr(Math.max(0, p - 1), l == null ? undefined : l)),
    hour: (a) => (a == null ? null : Number(String(a).slice(11, 13))),
    to_date: (a) => (a == null ? null : String(a).slice(0, 10)),
    year: (a) => (a == null ? null : Number(String(a).slice(0, 4))),
    month: (a) => (a == null ? null : Number(String(a).slice(5, 7))),
    current_date: () => '2026-11-24',
  };
  const FN_TYPE = {
    upper: 'string', lower: 'string', trim: 'string', concat: 'string', substring: 'string', length: 'int',
    hour: 'int', year: 'int', month: 'int', to_date: 'date', current_date: 'date', count: 'bigint', count_distinct: 'bigint',
    avg: 'double', stddev: 'double', round: null, abs: null, coalesce: null, sum: null, min: null, max: null,
  };
  const isNum = (t) => t === 'int' || t === 'bigint' || t === 'double';

  /* ---------- helpers ---------- */
  const lev = (a, b) => {
    const d = Array.from({ length: a.length + 1 }, (_, i) => [i]);
    for (let j = 1; j <= b.length; j++) d[0][j] = j;
    for (let i = 1; i <= a.length; i++) for (let j = 1; j <= b.length; j++)
      d[i][j] = Math.min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
    return d[a.length][b.length];
  };
  function unresolved(name, fields) {
    const sug = fields.map((f) => f.name).sort((x, y) => lev(name.toLowerCase(), x.toLowerCase()) - lev(name.toLowerCase(), y.toLowerCase())).slice(0, 5);
    return E('AnalysisException', `[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name \`${name}\` cannot be resolved. Did you mean one of the following? [${sug.map((s) => '`' + s + '`').join(', ')}].`);
  }
  const numLike = (v) => typeof v === 'number' || (typeof v === 'string' && v.trim() !== '' && !isNaN(Number(v)));
  function eq(a, b) {
    if (typeof a === typeof b) return a === b;
    if (typeof a === 'number' && numLike(b)) return a === Number(b);
    if (typeof b === 'number' && numLike(a)) return b === Number(a);
    return String(a) === String(b);
  }
  function cmp(a, b) {
    if (typeof a === 'number' || typeof b === 'number') { const x = Number(a), y = Number(b); return x < y ? -1 : x > y ? 1 : 0; }
    const x = String(a), y = String(b); return x < y ? -1 : x > y ? 1 : 0;
  }
  function cast(v, t) {
    if (v == null) return null;
    t = String(t).toLowerCase();
    if (t === 'int' || t === 'integer' || t === 'bigint' || t === 'long') { const n = Number(v); return isNaN(n) ? null : Math.trunc(n); }
    if (t === 'double' || t === 'float' || t.startsWith('decimal')) { const n = Number(v); return isNaN(n) ? null : n; }
    if (t === 'string') return typeof v === 'boolean' ? String(v) : String(v);
    if (t === 'boolean') return v === true || String(v).toLowerCase() === 'true';
    if (t === 'date') return String(v).slice(0, 10);
    return v;
  }
  const normType = (t) => ({ integer: 'int', long: 'bigint', float: 'double' }[String(t).toLowerCase()] || String(t).toLowerCase());

  /* ---------- evaluation ---------- */
  function ev(n, r) {
    switch (n.t) {
      case 'col': {
        let v = r[n.name];
        for (const p of n.path || []) v = v == null ? null : v[p];
        return v === undefined ? null : v;
      }
      case 'lit': return n.v;
      case 'neg': { const v = ev(n.x, r); return v == null ? null : -Number(v); }
      case 'not': { const v = ev(n.x, r); return v == null ? null : !v; }
      case 'isnull': { const v = ev(n.x, r); return n.neg ? v != null : v == null; }
      case 'in': {
        const v = ev(n.x, r); if (v == null) return null;
        const hit = n.list.some((x) => eq(v, ev(x, r))); return n.neg ? !hit : hit;
      }
      case 'like': {
        const v = ev(n.x, r); if (v == null) return null;
        const re = new RegExp('^' + String(n.pat).replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/%/g, '.*').replace(/_/g, '.') + '$', 's');
        const hit = re.test(String(v)); return n.neg ? !hit : hit;
      }
      case 'between': {
        const v = ev(n.x, r), lo = ev(n.lo, r), hi = ev(n.hi, r);
        if (v == null || lo == null || hi == null) return null;
        const hit = cmp(v, lo) >= 0 && cmp(v, hi) <= 0; return n.neg ? !hit : hit;
      }
      case 'case': {
        for (const [c, v] of n.whens) if (ev(c, r) === true) return ev(v, r);
        return n.else ? ev(n.else, r) : null;
      }
      case 'cast': return cast(ev(n.x, r), n.type);
      case 'bin': return bin(n.op, () => ev(n.a, r), () => ev(n.b, r));
      case 'fn': {
        if (AGG.has(n.name)) throw E('AnalysisException', `[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.`);
        const f = SCALAR[n.name];
        return f(...n.args.map((a) => ev(a, r)));
      }
      default: throw E('AnalysisException', 'Unsupported expression');
    }
  }
  function bin(op, fa, fb) {
    if (op === 'AND') { const a = fa(); if (a === false) return false; const b = fb(); if (b === false) return false; return a == null || b == null ? null : true; }
    if (op === 'OR') { const a = fa(); if (a === true) return true; const b = fb(); if (b === true) return true; return a == null || b == null ? null : false; }
    const a = fa(), b = fb();
    if (a == null || b == null) return null;
    switch (op) {
      case '=': return eq(a, b);
      case '<>': return !eq(a, b);
      case '<': return cmp(a, b) < 0;
      case '<=': return cmp(a, b) <= 0;
      case '>': return cmp(a, b) > 0;
      case '>=': return cmp(a, b) >= 0;
      case '||': return String(a) + String(b);
      default: {
        if (!numLike(a) || !numLike(b)) return null;
        const x = Number(a), y = Number(b);
        if (op === '+') return x + y;
        if (op === '-') return x - y;
        if (op === '*') return x * y;
        if (op === '/') return y === 0 ? null : x / y;
        if (op === '%') return y === 0 ? null : x % y;
      }
    }
    return null;
  }
  function hasAgg(n) {
    if (!n || typeof n !== 'object') return false;
    if (n.t === 'fn' && AGG.has(n.name)) return true;
    return ['x', 'a', 'b', 'lo', 'hi', 'else'].some((k) => hasAgg(n[k])) || (n.args || []).some(hasAgg) ||
      (n.list || []).some(hasAgg) || (n.whens || []).some(([c, v]) => hasAgg(c) || hasAgg(v));
  }
  function aggValue(n, rows) {
    if (n.star) return rows.length;
    const vals = rows.map((r) => ev(n.args[0], r)).filter((v) => v != null);
    const key = (v) => (typeof v === 'object' ? JSON.stringify(v) : typeof v + ':' + v);
    switch (n.name) {
      case 'count': return n.distinct ? new Set(vals.map(key)).size : vals.length;
      case 'count_distinct': return new Set(vals.map(key)).size;
      case 'sum': return vals.length ? vals.reduce((s, v) => s + Number(v), 0) : null;
      case 'avg': return vals.length ? vals.reduce((s, v) => s + Number(v), 0) / vals.length : null;
      case 'min': return vals.length ? vals.reduce((m, v) => (cmp(v, m) < 0 ? v : m)) : null;
      case 'max': return vals.length ? vals.reduce((m, v) => (cmp(v, m) > 0 ? v : m)) : null;
      case 'stddev': {
        if (vals.length < 2) return null;
        const m = vals.reduce((s, v) => s + Number(v), 0) / vals.length;
        return Math.sqrt(vals.reduce((s, v) => s + (Number(v) - m) ** 2, 0) / (vals.length - 1));
      }
    }
    return null;
  }
  // Replace every aggregate inside n with its computed value for this group
  function fold(n, rows) {
    if (!n || typeof n !== 'object') return n;
    if (n.t === 'fn' && AGG.has(n.name)) return { t: 'lit', v: aggValue(n, rows) };
    const c = { ...n };
    for (const k of ['x', 'a', 'b', 'lo', 'hi', 'else']) if (c[k]) c[k] = fold(c[k], rows);
    if (c.args) c.args = c.args.map((a) => fold(a, rows));
    if (c.list) c.list = c.list.map((a) => fold(a, rows));
    if (c.whens) c.whens = c.whens.map(([w, v]) => [fold(w, rows), fold(v, rows)]);
    return c;
  }
  const evGroup = (n, rows, extra) => ev(fold(n, rows), Object.assign({}, rows[0] || {}, extra || {}));

  /* ---------- binding (resolve names against a schema) and typing ---------- */
  function bind(n, fields, ctx = {}) {
    if (!n || typeof n !== 'object') return n;
    if (n.t === 'col') {
      let parts = [n.name, ...(n.path || [])];
      if (parts.length > 1 && ctx.table && parts[0].toLowerCase() === ctx.table.toLowerCase() &&
        !fields.some((f) => f.name.toLowerCase() === parts[0].toLowerCase())) parts = parts.slice(1);
      const f = fields.find((x) => x.name.toLowerCase() === parts[0].toLowerCase());
      if (!f) {
        if (ctx.aliases && ctx.aliases.some((a) => a.toLowerCase() === parts[0].toLowerCase()) && parts.length === 1) {
          return { t: 'col', name: ctx.aliases.find((a) => a.toLowerCase() === parts[0].toLowerCase()), alias: true };
        }
        throw unresolved(parts.join('.'), fields);
      }
      let cur = f;
      const path = [];
      for (const p of parts.slice(1)) {
        const sub = (cur.fields || []).find((x) => x.name.toLowerCase() === p.toLowerCase());
        if (!sub) throw E('AnalysisException', `[FIELD_NOT_FOUND] No such struct field \`${p}\` in ${(cur.fields || []).map((x) => '`' + x.name + '`').join(', ') || cur.name}.`);
        path.push(sub.name); cur = sub;
      }
      return { t: 'col', name: f.name, path: path.length ? path : undefined, ftype: cur.type, ffields: cur.fields };
    }
    const c = { ...n };
    for (const k of ['x', 'a', 'b', 'lo', 'hi', 'else']) if (c[k]) c[k] = bind(c[k], fields, ctx);
    if (c.args) c.args = c.args.map((a) => bind(a, fields, ctx));
    if (c.list) c.list = c.list.map((a) => bind(a, fields, ctx));
    if (c.whens) c.whens = c.whens.map(([w, v]) => [bind(w, fields, ctx), bind(v, fields, ctx)]);
    if (c.t === 'fn' && !AGG.has(c.name) && !SCALAR[c.name]) {
      throw E('AnalysisException', `[UNRESOLVED_ROUTINE] Cannot resolve routine \`${c.name}\` on search path [\`system\`.\`builtin\`, \`system\`.\`session\`]. This simulator supports: ${[...AGG].filter((x) => x !== 'count_distinct').concat(Object.keys(SCALAR)).join(', ')}.`);
    }
    return c;
  }
  function typeOf(n) {
    switch (n.t) {
      case 'col': return n.ftype || 'string';
      case 'lit': return n.v === null ? 'void' : typeof n.v === 'string' ? 'string' : typeof n.v === 'boolean' ? 'boolean' : Number.isInteger(n.v) ? 'int' : 'double';
      case 'neg': return typeOf(n.x);
      case 'cast': return normType(n.type);
      case 'case': return typeOf(n.whens[0][1]);
      case 'bin': {
        if (['AND', 'OR', '=', '<>', '<', '<=', '>', '>='].includes(n.op)) return 'boolean';
        if (n.op === '||') return 'string';
        const a = typeOf(n.a), b = typeOf(n.b);
        if (n.op === '/' || a === 'double' || b === 'double' || a === 'string' || b === 'string') return 'double';
        return a === 'bigint' || b === 'bigint' ? 'bigint' : 'int';
      }
      case 'fn': {
        const t = FN_TYPE[n.name];
        if (t) return t;
        const a = n.args[0] ? typeOf(n.args[0]) : 'string';
        if (n.name === 'sum') return a === 'double' || a === 'string' ? 'double' : 'bigint';
        if (n.name === 'round') return a === 'string' ? 'double' : a;
        return a;
      }
      default: return 'boolean';
    }
  }
  function label(n) {
    switch (n.t) {
      case 'col': return n.path ? n.path[n.path.length - 1] : n.name;
      case 'lit': return n.v === null ? 'NULL' : String(n.v);
      case 'neg': return `(- ${label(n.x)})`;
      case 'not': return `(NOT ${label(n.x)})`;
      case 'isnull': return `(${label(n.x)} IS ${n.neg ? 'NOT ' : ''}NULL)`;
      case 'in': return `(${label(n.x)} ${n.neg ? 'NOT ' : ''}IN (${n.list.map(label).join(', ')}))`;
      case 'like': return `${label(n.x)} ${n.neg ? 'NOT ' : ''}LIKE ${n.pat}`;
      case 'between': return `((${label(n.x)} >= ${label(n.lo)}) AND (${label(n.x)} <= ${label(n.hi)}))`;
      case 'cast': return `CAST(${label(n.x)} AS ${normType(n.type).toUpperCase()})`;
      case 'case': return `CASE ${n.whens.map(([c, v]) => `WHEN ${label(c)} THEN ${label(v)}`).join(' ')}${n.else ? ' ELSE ' + label(n.else) : ''} END`;
      case 'bin': return `(${label(n.a)} ${n.op} ${label(n.b)})`;
      case 'fn': {
        const nm = n.name === 'count_distinct' ? 'count' : n.name;
        const inner = n.star ? '1' : (n.name === 'count_distinct' || n.distinct ? 'DISTINCT ' : '') + n.args.map(label).join(', ');
        return `${nm}(${inner})`;
      }
    }
    return '?';
  }

  /* ---------- SQL tokenizer + parser ---------- */
  const KW = new Set(('SELECT DISTINCT FROM WHERE GROUP BY HAVING ORDER LIMIT AS AND OR NOT IS NULL TRUE FALSE IN LIKE BETWEEN ' +
    'CASE WHEN THEN ELSE END ASC DESC CAST NULLS FIRST LAST JOIN ON SHOW TABLES DESCRIBE DESC TABLE CREATE REPLACE TEMP TEMPORARY VIEW USE CATALOG SCHEMA').split(' '));
  function sqlTokens(s) {
    const out = []; let i = 0;
    while (i < s.length) {
      const c = s[i];
      if (/\s/.test(c)) { i++; continue; }
      if (c === '-' && s[i + 1] === '-') { while (i < s.length && s[i] !== '\n') i++; continue; }
      if (c === "'" || c === '"') {
        let j = i + 1, v = '';
        while (j < s.length && s[j] !== c) { if (s[j] === '\\') { v += s[j + 1]; j += 2; continue; } v += s[j++]; }
        if (j >= s.length) throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error: unclosed string literal starting with ${c}${v.slice(0, 12)}`);
        out.push({ t: 'str', v }); i = j + 1; continue;
      }
      if (c === '`') { const j = s.indexOf('`', i + 1); out.push({ t: 'id', v: s.slice(i + 1, j) }); i = j + 1; continue; }
      const num = /^\d+(\.\d+)?([eE][-+]?\d+)?/.exec(s.slice(i));
      if (num) { out.push({ t: 'num', v: Number(num[0]) }); i += num[0].length; continue; }
      const w = /^[A-Za-z_][\w$]*/.exec(s.slice(i));
      if (w) { const up = w[0].toUpperCase(); out.push(KW.has(up) ? { t: 'kw', v: up, raw: w[0] } : { t: 'id', v: w[0] }); i += w[0].length; continue; }
      const op = ['<=', '>=', '<>', '!=', '==', '||'].find((o) => s.startsWith(o, i)) || '=<>+-*/%(),.;:'.includes(c) && c;
      if (!op) throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near '${c}'.`);
      out.push({ t: 'op', v: op }); i += op.length;
    }
    out.push({ t: 'eof', v: '' });
    return out;
  }
  class SqlParser {
    constructor(text) { this.tk = sqlTokens(text); this.i = 0; }
    peek(o = 0) { return this.tk[this.i + o]; }
    next() { return this.tk[this.i++]; }
    is(v, o = 0) { const t = this.peek(o); return (t.t === 'kw' || t.t === 'op') && t.v === v; }
    accept(v) { if (this.is(v)) { this.i++; return true; } return false; }
    expect(v) {
      if (!this.accept(v)) { const t = this.peek(); throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near ${t.t === 'eof' ? 'end of input' : "'" + (t.raw || t.v) + "'"}. Expected ${v}.`); }
    }
    ident() {
      const t = this.next();
      if (t.t === 'id') return t.v;
      if (t.t === 'kw') return t.raw || t.v;
      throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near ${t.t === 'eof' ? 'end of input' : "'" + t.v + "'"}.`);
    }
    expr() { return this.or(); }
    or() { let a = this.and(); while (this.accept('OR')) a = { t: 'bin', op: 'OR', a, b: this.and() }; return a; }
    and() { let a = this.not(); while (this.accept('AND')) a = { t: 'bin', op: 'AND', a, b: this.not() }; return a; }
    not() { if (this.accept('NOT')) return { t: 'not', x: this.not() }; return this.cmp(); }
    cmp() {
      const a = this.add();
      const t = this.peek();
      if (t.t === 'op' && ['=', '==', '!=', '<>', '<', '<=', '>', '>='].includes(t.v)) {
        this.i++; const op = t.v === '==' ? '=' : t.v === '!=' ? '<>' : t.v;
        return { t: 'bin', op, a, b: this.add() };
      }
      if (this.accept('IS')) { const neg = this.accept('NOT'); this.expect('NULL'); return { t: 'isnull', x: a, neg }; }
      const neg = this.is('NOT') && ['IN', 'LIKE', 'BETWEEN'].some((k) => this.is(k, 1)) ? (this.i++, true) : false;
      if (this.accept('IN')) {
        this.expect('('); const list = [this.expr()]; while (this.accept(',')) list.push(this.expr()); this.expect(')');
        return { t: 'in', x: a, list, neg };
      }
      if (this.accept('LIKE')) { const p = this.next(); return { t: 'like', x: a, pat: p.v, neg }; }
      if (this.accept('BETWEEN')) { const lo = this.add(); this.expect('AND'); return { t: 'between', x: a, lo, hi: this.add(), neg }; }
      return a;
    }
    add() {
      let a = this.mul();
      for (;;) { const t = this.peek(); if (t.t === 'op' && ['+', '-', '||'].includes(t.v)) { this.i++; a = { t: 'bin', op: t.v, a, b: this.mul() }; } else return a; }
    }
    mul() {
      let a = this.unary();
      for (;;) { const t = this.peek(); if (t.t === 'op' && ['*', '/', '%'].includes(t.v)) { this.i++; a = { t: 'bin', op: t.v, a, b: this.unary() }; } else return a; }
    }
    unary() { if (this.accept('-')) return { t: 'neg', x: this.unary() }; this.accept('+'); return this.primary(); }
    primary() {
      const t = this.next();
      if (t.t === 'num') return { t: 'lit', v: t.v };
      if (t.t === 'str') return { t: 'lit', v: t.v };
      if (t.t === 'kw' && t.v === 'NULL') return { t: 'lit', v: null };
      if (t.t === 'kw' && (t.v === 'TRUE' || t.v === 'FALSE')) return { t: 'lit', v: t.v === 'TRUE' };
      if (t.t === 'op' && t.v === '(') { const e = this.expr(); this.expect(')'); return e; }
      if (t.t === 'op' && t.v === '*') return { t: 'star' };
      if (t.t === 'kw' && t.v === 'CASE') {
        const whens = []; let els = null;
        while (this.accept('WHEN')) { const c = this.expr(); this.expect('THEN'); whens.push([c, this.expr()]); }
        if (this.accept('ELSE')) els = this.expr();
        this.expect('END');
        return { t: 'case', whens, else: els };
      }
      if (t.t === 'kw' && t.v === 'CAST') { this.expect('('); const x = this.expr(); this.expect('AS'); const ty = this.ident(); this.expect(')'); return { t: 'cast', x, type: ty }; }
      if (t.t === 'id' || (t.t === 'kw' && ['FIRST', 'LAST', 'TABLE', 'SCHEMA'].includes(t.v))) {
        const name = t.t === 'id' ? t.v : t.raw;
        if (this.is('(')) {
          this.i++;
          let fname = name.toLowerCase(); fname = ALIAS_FN[fname] || fname;
          if (this.accept(')')) return { t: 'fn', name: fname, args: [] };
          if (this.is('*') && fname === 'count') { this.i++; this.expect(')'); return { t: 'fn', name: 'count', args: [], star: true }; }
          const distinct = this.accept('DISTINCT');
          const args = [this.expr()]; while (this.accept(',')) args.push(this.expr());
          this.expect(')');
          return { t: 'fn', name: fname, args, distinct };
        }
        const path = [];
        while (this.is('.')) { this.i++; path.push(this.ident()); }
        return { t: 'col', name, path: path.length ? path : undefined };
      }
      throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near ${t.t === 'eof' ? 'end of input' : "'" + (t.raw || t.v) + "'"}.`);
    }
    tableName() { const parts = [this.ident()]; while (this.is('.')) { this.i++; parts.push(this.ident()); } return parts.join('.'); }
    select() {
      this.expect('SELECT');
      const q = { distinct: this.accept('DISTINCT'), items: [], groupBy: [], orderBy: [] };
      do {
        if (this.is('*')) { this.i++; q.items.push({ star: true }); continue; }
        const e = this.expr();
        let alias = null;
        if (this.accept('AS')) alias = this.ident();
        else if (this.peek().t === 'id') alias = this.next().v;
        q.items.push({ expr: e, alias });
      } while (this.accept(','));
      if (this.accept('FROM')) {
        q.from = { name: this.tableName() };
        if (this.accept('AS')) q.from.alias = this.ident(); else if (this.peek().t === 'id') q.from.alias = this.next().v;
        if (this.is('JOIN') || ((this.is('LEFT') || this.is('INNER')) && this.is('JOIN', 1)))
          throw E('AnalysisException', 'Joins arrive in Module 4 (Silver layer). For Module 1, query one view at a time.');
      }
      if (this.accept('WHERE')) q.where = this.expr();
      if (this.accept('GROUP')) { this.expect('BY'); do q.groupBy.push(this.expr()); while (this.accept(',')); }
      if (this.accept('HAVING')) q.having = this.expr();
      if (this.accept('ORDER')) {
        this.expect('BY');
        do { const e = this.expr(); const desc = this.accept('DESC') ? true : (this.accept('ASC'), false); if (this.accept('NULLS')) { this.accept('FIRST') || this.accept('LAST'); } q.orderBy.push({ expr: e, desc }); } while (this.accept(','));
      }
      if (this.accept('LIMIT')) { const n = this.next(); q.limit = n.v; }
      this.accept(';');
      if (this.peek().t !== 'eof') { const t = this.peek(); throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near '${t.raw || t.v}'.`); }
      return q;
    }
  }
  function parseStatement(text) {
    const p = new SqlParser(text);
    if (p.is('SELECT')) return { kind: 'select', q: p.select() };
    if (p.accept('SHOW')) { p.expect('TABLES'); return { kind: 'show_tables' }; }
    if (p.accept('DESCRIBE') || p.accept('DESC')) { p.accept('TABLE'); return { kind: 'describe', name: p.tableName() }; }
    if (p.accept('CREATE')) {
      if (p.accept('OR')) p.expect('REPLACE');
      if (!(p.accept('TEMP') || p.accept('TEMPORARY'))) throw E('AnalysisException', 'Saving tables is Module 2 (Bronze layer). In Module 1 use CREATE OR REPLACE TEMP VIEW name AS SELECT ...');
      p.expect('VIEW'); const name = p.ident(); p.expect('AS');
      return { kind: 'create_view', name, q: p.select() };
    }
    if (p.accept('USE')) return { kind: 'use', text };
    const t = p.peek();
    throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near '${t.raw || t.v}'. Module 1 supports SELECT, SHOW TABLES, DESCRIBE and CREATE TEMP VIEW.`);
  }
  const parseExpr = (text) => {
    const p = new SqlParser(text); const e = p.expr();
    if (p.peek().t !== 'eof') throw E('ParseException', `[PARSE_SYNTAX_ERROR] Syntax error at or near '${p.peek().raw || p.peek().v}'.`);
    return e;
  };

  /* ---------- query execution over {rows, schema} ---------- */
  function sortRows(pairs, specs, valueOf) {
    return pairs.slice().sort((x, y) => {
      for (let k = 0; k < specs.length; k++) {
        const a = valueOf(x, k), b = valueOf(y, k), d = specs[k].desc;
        if (a == null && b == null) continue;
        if (a == null) return d ? 1 : -1;
        if (b == null) return d ? -1 : 1;
        const c = cmp(a, b);
        if (c) return d ? -c : c;
      }
      return 0;
    });
  }
  function dedupe(rows) {
    const seen = new Set();
    return rows.filter((r) => { const k = JSON.stringify(r); if (seen.has(k)) return false; seen.add(k); return true; });
  }
  // items: [{expr, alias}] (unbound). Returns {rows, schema, shuffle}
  function runSelect(q, src) {
    const fields = src.schema;
    const ctx = { table: q.from && (q.from.alias || q.from.name.split('.').pop()) };
    const items = [];
    for (const it of q.items) {
      if (it.star) fields.forEach((f) => items.push({ expr: { t: 'col', name: f.name }, alias: f.name }));
      else items.push(it);
    }
    const bound = items.map((it) => ({ expr: bind(it.expr, fields, ctx), alias: it.alias }));
    const names = bound.map((it) => it.alias || label(it.expr));
    let rows = src.rows;
    if (q.where) {
      const w = bind(q.where, fields, ctx);
      if (hasAgg(w)) throw E('AnalysisException', '[INVALID_WHERE_CONDITION] Aggregate functions are not allowed in WHERE. Use HAVING after GROUP BY.');
      rows = rows.filter((r) => ev(w, r) === true);
    }
    const grouped = (q.groupBy && q.groupBy.length) || bound.some((it) => hasAgg(it.expr)) || q.having;
    let pairs;
    if (grouped) {
      const keys = (q.groupBy || []).map((g) => {
        if (g.t === 'col' && !g.path && !fields.some((f) => f.name.toLowerCase() === g.name.toLowerCase())) {
          const k = names.findIndex((nm) => nm.toLowerCase() === g.name.toLowerCase());
          if (k >= 0) return bound[k].expr;
        }
        if (g.t === 'lit' && Number.isInteger(g.v) && g.v >= 1 && g.v <= bound.length) return bound[g.v - 1].expr;
        return bind(g, fields, ctx);
      });
      bound.forEach((it, k) => {
        if (!hasAgg(it.expr) && !keys.some((g) => JSON.stringify(g) === JSON.stringify(it.expr)) && it.expr.t !== 'lit') {
          throw E('AnalysisException', `[MISSING_AGGREGATION] The non-aggregating expression \`${names[k]}\` is based on columns which are not participating in the GROUP BY clause. Add it to GROUP BY, or wrap it in an aggregate such as first() or count().`);
        }
      });
      const groups = new Map();
      for (const r of rows) {
        const k = JSON.stringify(keys.map((g) => ev(g, r)));
        if (!groups.has(k)) groups.set(k, []);
        groups.get(k).push(r);
      }
      if (!keys.length && !groups.size) groups.set('[]', []);
      pairs = [];
      const hv = q.having && bind(q.having, fields, { ...ctx, aliases: names });
      for (const g of groups.values()) {
        const o = {};
        bound.forEach((it, k) => { o[names[k]] = evGroup(it.expr, g); });
        if (hv && evGroup(hv, g, o) !== true) continue;
        pairs.push({ o, g });
      }
    } else {
      pairs = rows.map((r) => {
        const o = {};
        bound.forEach((it, k) => { o[names[k]] = ev(it.expr, r); });
        return { o, r };
      });
    }
    if (q.distinct) {
      const seen = new Set();
      pairs = pairs.filter((p) => { const k = JSON.stringify(p.o); if (seen.has(k)) return false; seen.add(k); return true; });
    }
    if (q.orderBy && q.orderBy.length) {
      const specs = q.orderBy.map((s) => {
        const e = s.expr;
        if (e.t === 'col' && !e.path) {
          const k = names.findIndex((nm) => nm.toLowerCase() === e.name.toLowerCase());
          if (k >= 0) return { out: names[k], desc: s.desc };
        }
        if (e.t === 'lit' && Number.isInteger(e.v)) return { out: names[e.v - 1], desc: s.desc };
        return { expr: bind(e, fields, ctx), desc: s.desc };
      });
      pairs = sortRows(pairs, specs, (p, k) => (specs[k].out != null ? p.o[specs[k].out]
        : p.g ? evGroup(specs[k].expr, p.g) : ev(specs[k].expr, p.r)));
    }
    if (q.limit != null) pairs = pairs.slice(0, q.limit);
    const schema = bound.map((it, k) => {
      const f = { name: names[k], type: typeOf(it.expr) };
      if (it.expr.t === 'col' && it.expr.ffields) f.fields = it.expr.ffields;
      return f;
    });
    return { rows: pairs.map((p) => p.o), schema, shuffle: !!(grouped || q.distinct || (q.orderBy && q.orderBy.length)) };
  }

  root.SQLCORE = { PyErr, E, AGG, SCALAR, ALIAS_FN, ev, bin, hasAgg, fold, evGroup, bind, typeOf, label, parseStatement, parseExpr, runSelect, sortRows, dedupe, cast, normType, isNum, cmp, eq, unresolved };
})(typeof window !== 'undefined' ? window : globalThis);
