/* pyspark.js: a teaching simulator of a Databricks notebook session (PySpark, Spark SQL, %fs, dbutils).
   It parses a Python subset, runs DataFrame operations on the PayFlow landing files and reports
   Spark jobs, schemas and errors the way a real serverless notebook does. */
(function (root) {
  'use strict';
  const S = root.SQLCORE;
  const { E } = S;

  /* ======================= Python tokenizer ======================= */
  const PY_OPS = ['**', '//', '==', '!=', '<=', '>=', '+', '-', '*', '/', '%', '&', '|', '~', '<', '>', '=', '(', ')', '[', ']', '{', '}', ',', '.', ':'];
  const BLOCK_KW = new Set(['if', 'for', 'while', 'def', 'class', 'with', 'try', 'elif', 'else', 'except', 'finally', 'lambda', 'return', 'yield']);
  function tokenize(src) {
    const toks = []; let i = 0, depth = 0, line = 1, lineStart = true;
    const push = (type, value) => toks.push({ type, value, line });
    while (i < src.length) {
      const c = src[i];
      if (lineStart && depth === 0) {
        let j = i; while (src[j] === ' ' || src[j] === '\t') j++;
        lineStart = false;
        if (j > i && src[j] && src[j] !== '\n' && src[j] !== '#' && src[j] !== '\r') throw E('IndentationError', `unexpected indent (line ${line})`);
        i = j; continue;
      }
      if (c === '\n') { line++; if (depth === 0) { push('NL', '\n'); lineStart = true; } i++; continue; }
      if (c === ' ' || c === '\t' || c === '\r') { i++; continue; }
      if (c === '\\' && src[i + 1] === '\n') { i += 2; line++; continue; }
      if (c === '#') { while (i < src.length && src[i] !== '\n') i++; continue; }
      const pm = /^([fFrRbB]{1,2})?("""|'''|"|')/.exec(src.slice(i, i + 6));
      if (pm) {
        const prefix = (pm[1] || '').toLowerCase(), q = pm[2];
        let j = i + pm[0].length, s = '';
        while (j < src.length && src.slice(j, j + q.length) !== q) {
          if (src[j] === '\\' && !prefix.includes('r')) { const n = src[j + 1]; s += n === 'n' ? '\n' : n === 't' ? '\t' : n; j += 2; continue; }
          if (src[j] === '\n') { if (q.length === 1) throw E('SyntaxError', `unterminated string literal (detected at line ${line})`); line++; }
          s += src[j]; j++;
        }
        if (j >= src.length) throw E('SyntaxError', `unterminated string literal (detected at line ${line})`);
        push(prefix.includes('f') ? 'FSTR' : 'STR', s); i = j + q.length; continue;
      }
      const num = /^(\d[\d_]*\.?\d*([eE][-+]?\d+)?|\.\d+)/.exec(src.slice(i));
      if (num) { push('NUM', num[0].replace(/_/g, '')); i += num[0].length; continue; }
      const nm = /^[A-Za-z_]\w*/.exec(src.slice(i));
      if (nm) { push('NAME', nm[0]); i += nm[0].length; continue; }
      const op = PY_OPS.find((o) => src.startsWith(o, i));
      if (!op) throw E('SyntaxError', `invalid character '${c}' (line ${line})`);
      if ('([{'.includes(op)) depth++;
      if (')]}'.includes(op)) depth = Math.max(0, depth - 1);
      push('OP', op); i += op.length;
    }
    if (depth > 0) throw E('SyntaxError', "'(' was never closed");
    push('NL', '\n'); push('EOF', '');
    return toks;
  }

  /* ======================= Python parser ======================= */
  class Parser {
    constructor(toks) { this.t = toks; this.i = 0; }
    peek(o = 0) { return this.t[this.i + o]; }
    next() { return this.t[this.i++]; }
    isOp(v, o = 0) { const t = this.peek(o); return t.type === 'OP' && t.value === v; }
    isName(v, o = 0) { const t = this.peek(o); return t.type === 'NAME' && t.value === v; }
    acceptOp(v) { if (this.isOp(v)) { this.i++; return true; } return false; }
    expectOp(v) {
      if (!this.acceptOp(v)) { const t = this.peek(); throw E('SyntaxError', `invalid syntax: expected '${v}' but found ${t.type === 'NL' || t.type === 'EOF' ? 'end of line' : "'" + t.value + "'"} (line ${t.line})`); }
    }
    statements() {
      const out = [];
      while (this.peek().type !== 'EOF') {
        if (this.peek().type === 'NL') { this.i++; continue; }
        out.push(this.statement());
      }
      return out;
    }
    statement() {
      const t = this.peek();
      if (t.type === 'NAME' && (t.value === 'import' || t.value === 'from')) return this.importStmt();
      if (t.type === 'NAME' && t.value === 'pass') { this.i++; this.endStmt(); return { k: 'pass' }; }
      if (t.type === 'NAME' && BLOCK_KW.has(t.value)) {
        throw E('NotSupported', `'${t.value}' blocks are not part of this practice notebook. Write one DataFrame statement per line instead (line ${t.line}).`);
      }
      if (t.type === 'NAME' && this.isOp('=', 1)) {
        this.i += 2; const value = this.expr(); this.endStmt();
        return { k: 'assign', name: t.value, value, line: t.line };
      }
      const e = this.expr(); this.endStmt();
      return { k: 'expr', e, line: t.line };
    }
    endStmt() {
      const t = this.peek();
      if (t.type !== 'NL' && t.type !== 'EOF') throw E('SyntaxError', `invalid syntax near '${t.value}' (line ${t.line})`);
      if (t.type === 'NL') this.i++;
    }
    importStmt() {
      const parts = [];
      while (this.peek().type !== 'NL' && this.peek().type !== 'EOF') parts.push(this.next().value);
      this.endStmt();
      return { k: 'import', text: parts.join(' ').replace(/ \. /g, '.').replace(/ ,/g, ',') };
    }
    expr() { return this.orTest(); }
    orTest() { let a = this.andTest(); while (this.isName('or')) { this.i++; a = { k: 'bool', op: 'or', a, b: this.andTest() }; } return a; }
    andTest() { let a = this.notTest(); while (this.isName('and')) { this.i++; a = { k: 'bool', op: 'and', a, b: this.notTest() }; } return a; }
    notTest() { if (this.isName('not')) { this.i++; return { k: 'not', x: this.notTest() }; } return this.comparison(); }
    comparison() {
      const xs = [this.bitor()], ops = [];
      for (;;) {
        const t = this.peek();
        if (t.type === 'OP' && ['==', '!=', '<', '>', '<=', '>='].includes(t.value)) { this.i++; ops.push(t.value); xs.push(this.bitor()); continue; }
        if (this.isName('in')) { this.i++; ops.push('in'); xs.push(this.bitor()); continue; }
        if (this.isName('not') && this.isName('in', 1)) { this.i += 2; ops.push('not in'); xs.push(this.bitor()); continue; }
        if (this.isName('is')) { this.i++; const neg = this.isName('not') ? (this.i++, true) : false; ops.push(neg ? 'is not' : 'is'); xs.push(this.bitor()); continue; }
        break;
      }
      return ops.length ? { k: 'cmp', ops, xs } : xs[0];
    }
    bitor() { let a = this.bitand(); while (this.isOp('|')) { this.i++; a = { k: 'bin', op: '|', a, b: this.bitand() }; } return a; }
    bitand() { let a = this.arith(); while (this.isOp('&')) { this.i++; a = { k: 'bin', op: '&', a, b: this.arith() }; } return a; }
    arith() { let a = this.term(); while (this.isOp('+') || this.isOp('-')) { const op = this.next().value; a = { k: 'bin', op, a, b: this.term() }; } return a; }
    term() { let a = this.factor(); while (['*', '/', '//', '%'].some((o) => this.isOp(o))) { const op = this.next().value; a = { k: 'bin', op, a, b: this.factor() }; } return a; }
    factor() {
      if (this.isOp('-') || this.isOp('+') || this.isOp('~')) { const op = this.next().value; return { k: 'unop', op, x: this.factor() }; }
      const a = this.postfix();
      if (this.isOp('**')) { this.i++; return { k: 'bin', op: '**', a, b: this.factor() }; }
      return a;
    }
    postfix() {
      let e = this.atom();
      for (;;) {
        if (this.isOp('.')) {
          this.i++; const n = this.next();
          if (n.type !== 'NAME') throw E('SyntaxError', `invalid syntax after '.' (line ${n.line})`);
          e = { k: 'attr', obj: e, name: n.value, line: n.line };
        } else if (this.isOp('(')) {
          this.i++; const args = [], kwargs = {};
          while (!this.isOp(')')) {
            if (this.peek().type === 'NAME' && this.isOp('=', 1)) { const n = this.next().value; this.i++; kwargs[n] = this.expr(); }
            else if (this.isOp('*')) { this.i++; args.push({ k: 'star', x: this.expr() }); }
            else args.push(this.expr());
            if (!this.acceptOp(',')) break;
          }
          this.expectOp(')');
          e = { k: 'call', fn: e, args, kwargs };
        } else if (this.isOp('[')) {
          this.i++;
          let idx = null, hi = null, slice = false;
          if (!this.isOp(':')) idx = this.expr();
          if (this.acceptOp(':')) { slice = true; if (!this.isOp(']')) hi = this.expr(); }
          this.expectOp(']');
          e = slice ? { k: 'slice', obj: e, lo: idx, hi } : { k: 'index', obj: e, idx };
        } else return e;
      }
    }
    atom() {
      const t = this.next();
      if (t.type === 'NUM') return { k: 'num', v: Number(t.value), float: /[.eE]/.test(t.value) };
      if (t.type === 'STR' || t.type === 'FSTR') {
        const parts = [t];
        while (this.peek().type === 'STR' || this.peek().type === 'FSTR') parts.push(this.next());
        if (parts.every((p) => p.type === 'STR')) return { k: 'str', v: parts.map((p) => p.value).join('') };
        return { k: 'fstr', parts: parts.map((p) => (p.type === 'STR' ? { lit: p.value } : { f: p.value })) };
      }
      if (t.type === 'NAME') {
        if (t.value === 'True' || t.value === 'False') return { k: 'const', v: t.value === 'True' };
        if (t.value === 'None') return { k: 'const', v: null };
        return { k: 'name', id: t.value, line: t.line };
      }
      if (t.type === 'OP' && t.value === '(') {
        if (this.acceptOp(')')) return { k: 'tuple', items: [] };
        const first = this.expr();
        if (this.acceptOp(')')) return first;
        const items = [first];
        while (this.acceptOp(',')) { if (this.isOp(')')) break; items.push(this.expr()); }
        this.expectOp(')');
        return { k: 'tuple', items };
      }
      if (t.type === 'OP' && t.value === '[') {
        const items = [];
        while (!this.isOp(']')) { items.push(this.expr()); if (!this.acceptOp(',')) break; }
        this.expectOp(']');
        return { k: 'list', items };
      }
      if (t.type === 'OP' && t.value === '{') {
        const pairs = [];
        while (!this.isOp('}')) { const key = this.expr(); this.expectOp(':'); pairs.push([key, this.expr()]); if (!this.acceptOp(',')) break; }
        this.expectOp('}');
        return { k: 'dict', pairs };
      }
      throw E('SyntaxError', `invalid syntax near ${t.type === 'NL' || t.type === 'EOF' ? 'end of line' : "'" + t.value + "'"} (line ${t.line})`);
    }
  }

  /* ======================= Python values ======================= */
  class Tuple { constructor(items) { this.items = items; } }
  class PyFloat { constructor(v) { this.v = v; } }
  class Fn { constructor(name, call) { this.name = name; this.call = call; } }
  class NS { constructor(name, attrs) { this.name = name; this.attrs = attrs; } }
  class Row { constructor(obj) { this.obj = obj; } }
  class FileInfo { constructor(o) { Object.assign(this, o); } }
  class Col {
    constructor(ast, opts = {}) { this.ast = ast; this.alias = opts.alias || null; this.dir = opts.dir || null; }
    with(o) { return new Col(o.ast || this.ast, { alias: 'alias' in o ? o.alias : this.alias, dir: 'dir' in o ? o.dir : this.dir }); }
  }
  const num = (v) => (v instanceof PyFloat ? v.v : v);

  function pyRepr(v) {
    v = num(v);
    if (v === null || v === undefined) return 'None';
    if (v === true) return 'True';
    if (v === false) return 'False';
    if (typeof v === 'number') return Number.isInteger(v) ? String(v) : String(v);
    if (typeof v === 'string') return "'" + v.replace(/\\/g, '\\\\').replace(/'/g, "\\'").replace(/\n/g, '\\n') + "'";
    if (Array.isArray(v)) return '[' + v.map(pyRepr).join(', ') + ']';
    if (v instanceof Tuple) return '(' + v.items.map(pyRepr).join(', ') + (v.items.length === 1 ? ',' : '') + ')';
    if (v instanceof DF) return 'DataFrame[' + v.schema.map((f) => `${f.name}: ${simpleType(f)}`).join(', ') + ']';
    if (v instanceof Row) return 'Row(' + Object.entries(v.obj).map(([k, x]) => `${k}=${x && typeof x === 'object' && !Array.isArray(x) ? 'Row(' + Object.entries(x).map(([a, b]) => a + '=' + pyRepr(b)).join(', ') + ')' : pyRepr(x)}`).join(', ') + ')';
    if (v instanceof FileInfo) return `FileInfo(path='${v.path}', name='${v.name}', size=${v.size}, modificationTime=${v.modificationTime})`;
    if (v instanceof Col) return `Column<'${v.alias ? S.label(v.ast) + ' AS ' + v.alias : S.label(v.ast)}'>`;
    if (v instanceof Grouped) return `GroupedData[grouping expressions: [${v.keys.map((k) => S.label(k.ast)).join(', ')}], value: [${v.df.schema.map((f) => f.name + ': ' + simpleType(f)).join(', ')}], type: GroupBy]`;
    if (v instanceof Fn) return `<function ${v.name}>`;
    if (v instanceof NS) return `<${v.name}>`;
    if (typeof v === 'object') return '{' + Object.entries(v).map(([k, x]) => pyRepr(k) + ': ' + pyRepr(x)).join(', ') + '}';
    return String(v);
  }
  const pyStr = (v) => (typeof v === 'string' ? v : v instanceof PyFloat ? (Number.isInteger(v.v) ? v.v + '.0' : String(v.v)) : pyRepr(v));
  function fmtSpec(v, spec) {
    v = num(v);
    if (!spec) return pyStr(v);
    const m = /^(,)?(?:\.(\d+)([f%]))?$/.exec(spec);
    if (!m || typeof v !== 'number') return pyStr(v);
    let n = v, suf = '';
    if (m[3] === '%') { n = v * 100; suf = '%'; }
    const dec = m[2] != null ? Number(m[2]) : undefined;
    const s = m[1] ? n.toLocaleString('en-US', { minimumFractionDigits: dec, maximumFractionDigits: dec ?? 20 }) : dec != null ? n.toFixed(dec) : String(n);
    return s + suf;
  }

  /* ======================= Schema helpers ======================= */
  function simpleType(f) {
    if (f.type === 'struct') return 'struct<' + f.fields.map((x) => x.name + ':' + simpleType(x)).join(',') + '>';
    return f.type;
  }
  const TREE_TYPE = { int: 'integer', bigint: 'long' };
  function printSchema(schema) {
    const out = ['root'];
    const walk = (fields, pre) => fields.forEach((f) => {
      out.push(`${pre}|-- ${f.name}: ${f.type === 'struct' ? 'struct' : TREE_TYPE[f.type] || f.type} (nullable = true)`);
      if (f.type === 'struct') walk(f.fields, pre + '|    ');
    });
    walk(schema, ' ');
    return out.join('\n');
  }
  function dfLine(name, df) {
    const shown = df.schema.slice(0, 2).map((f) => `${f.name}: ${simpleType(f)}`).join(', ');
    const more = df.schema.length > 2 ? ` ... ${df.schema.length - 2} more field${df.schema.length - 2 > 1 ? 's' : ''}` : '';
    return `${name}: pyspark.sql.connect.dataframe.DataFrame = [${shown}${more}]`;
  }
  function parseDDL(ddl) {
    return ddl.split(',').map((p) => p.trim()).filter(Boolean).map((p) => {
      const m = /^`?(\w+)`?\s+(\w+)/.exec(p);
      if (!m) throw E('ParseException', `[PARSE_SYNTAX_ERROR] Could not read the schema definition near '${p}'. Use "name TYPE, name TYPE".`);
      return { name: m[1], type: S.normType(m[2]) };
    });
  }
  function fmtCell(v, type) {
    if (v === null || v === undefined) return 'NULL';
    if (typeof v === 'boolean') return String(v);
    if (typeof v === 'number') return type === 'double' && Number.isInteger(v) ? v + '.0' : String(v);
    if (typeof v === 'object') return '{' + Object.values(v).map((x) => fmtCell(x)).join(', ') + '}';
    return String(v);
  }

  /* ======================= File readers ======================= */
  function splitCsv(line, sep) {
    const out = []; let cur = '', q = false;
    for (let i = 0; i < line.length; i++) {
      const c = line[i];
      if (q) { if (c === '"' && line[i + 1] === '"') { cur += '"'; i++; } else if (c === '"') q = false; else cur += c; }
      else if (c === '"') q = true; else if (c === sep) { out.push(cur); cur = ''; } else cur += c;
    }
    out.push(cur);
    return out;
  }
  function inferType(vals) {
    const nn = vals.filter((v) => v != null);
    if (!nn.length) return 'string';
    if (nn.every((v) => /^-?\d+$/.test(v))) return nn.every((v) => Math.abs(Number(v)) < 2147483648) ? 'int' : 'bigint';
    if (nn.every((v) => /^-?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?$/.test(v))) return 'double';
    if (nn.every((v) => /^(true|false)$/i.test(v))) return 'boolean';
    if (nn.every((v) => /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?/.test(v))) return 'timestamp';
    if (nn.every((v) => /^\d{4}-\d{2}-\d{2}$/.test(v))) return 'date';
    return 'string';
  }
  const convert = (v, t) => (v == null ? null : t === 'string' || t === 'timestamp' || t === 'date' ? v : S.cast(v, t));
  function readCsv(text, o) {
    const sep = o.sep || o.delimiter || ',';
    const header = String(o.header).toLowerCase() === 'true';
    const infer = String(o.inferschema).toLowerCase() === 'true';
    const mode = String(o.mode || 'PERMISSIVE').toUpperCase();
    const nullValue = o.nullvalue != null ? o.nullvalue : '';
    const lines = text.split('\n').filter((l) => l.length);
    const first = splitCsv(lines[0], sep);
    let names = header ? first.map((h) => h.trim()) : first.map((_, k) => '_c' + k);
    const body = header ? lines.slice(1) : lines;
    let given = o.__schema;
    if (given) names = given.map((f) => f.name);
    const corrupt = o.columnnameofcorruptrecord;
    const raw = []; const malformed = [];
    for (const l of body) {
      const parts = splitCsv(l, sep);
      const bad = parts.length !== names.length;
      if (bad) { malformed.push(l); if (mode === 'DROPMALFORMED') continue; }
      const r = {};
      names.forEach((n, k) => { const v = parts[k]; r[n] = v === undefined || v === nullValue ? null : v; });
      if (corrupt) r[corrupt] = bad ? l : null;
      raw.push(r);
    }
    let schema = given || names.map((n) => ({ name: n, type: infer ? inferType(raw.map((r) => r[n])) : 'string' }));
    if (corrupt && !schema.some((f) => f.name === corrupt)) schema = schema.concat([{ name: corrupt, type: 'string' }]);
    const rows = raw.map((r) => { const o2 = {}; schema.forEach((f) => { o2[f.name] = f.name === corrupt ? r[f.name] : convert(r[f.name], f.type); }); return o2; });
    return { rows, schema, malformed, mode };
  }
  function jsonType(v) {
    if (v === null || v === undefined) return null;
    if (typeof v === 'boolean') return { type: 'boolean' };
    if (typeof v === 'number') return { type: Number.isInteger(v) ? 'bigint' : 'double' };
    if (typeof v === 'string') return { type: 'string' };
    if (Array.isArray(v)) return { type: 'string' };
    return { type: 'struct', obj: v };
  }
  function jsonSchema(objs) {
    const keys = [...new Set(objs.flatMap((o) => Object.keys(o)))].sort();
    return keys.map((k) => {
      const vals = objs.map((o) => o[k]).filter((v) => v != null);
      const t = vals.length ? jsonType(vals[0]) : { type: 'string' };
      if (t.type === 'struct') return { name: k, type: 'struct', fields: jsonSchema(vals) };
      if (t.type === 'bigint' && vals.some((v) => !Number.isInteger(v))) return { name: k, type: 'double' };
      return { name: k, type: t.type };
    });
  }
  function readJson(text, o) {
    const multi = String(o.multiline).toLowerCase() === 'true';
    let objs = [], corrupt = [];
    if (multi) {
      try { const v = JSON.parse(text); objs = Array.isArray(v) ? v : [v]; } catch (e) { corrupt.push(text.slice(0, 200)); }
    } else {
      for (const l of text.split('\n')) {
        if (!l.trim()) continue;
        try { const v = JSON.parse(l); if (v && typeof v === 'object' && !Array.isArray(v)) objs.push(v); else corrupt.push(l); }
        catch (e) { corrupt.push(l); }
      }
    }
    let schema = jsonSchema(objs);
    const rows = objs.map((ob) => { const r = {}; schema.forEach((f) => { r[f.name] = ob[f.name] === undefined ? null : ob[f.name]; }); return r; });
    if (corrupt.length) {
      schema = schema.concat([{ name: '_corrupt_record', type: 'string' }]).sort((a, b) => (a.name < b.name ? -1 : 1));
      rows.forEach((r) => { r._corrupt_record = null; });
      corrupt.forEach((l) => { const r = {}; schema.forEach((f) => { r[f.name] = null; }); r._corrupt_record = l; rows.push(r); });
    }
    return { rows, schema, onlyCorrupt: !objs.length && corrupt.length > 0 };
  }

  /* ======================= DataFrame ======================= */
  class DF {
    constructor(rows, schema, meta) {
      this.rows = rows; this.schema = schema;
      this.meta = Object.assign({ ops: [], shuffles: 0, partitions: 1, source: null }, meta || {});
    }
    derive(res, op, extra) {
      return new DF(res.rows, res.schema, Object.assign({}, this.meta, { ops: this.meta.ops.concat([op]), shuffles: this.meta.shuffles + (res.shuffle ? 1 : 0) }, extra || {}));
    }
  }
  class Grouped { constructor(df, keys) { this.df = df; this.keys = keys; } }

  const colRef = (name) => {
    const parts = String(name).split('.');
    return { t: 'col', name: parts[0], path: parts.length > 1 ? parts.slice(1) : undefined };
  };
  const litAst = (v) => ({ t: 'lit', v: num(v) === undefined ? null : num(v) });
  function toCol(v, mode = 'name') {
    if (v instanceof Col) return v;
    if (typeof v === 'string') return mode === 'expr' ? new Col(S.parseExpr(v)) : new Col(colRef(v));
    if (v === null || typeof v === 'number' || typeof v === 'boolean' || v instanceof PyFloat) return new Col(litAst(v));
    throw E('PySparkTypeError', `[NOT_COLUMN_OR_STR] Argument \`col\` should be a Column or str, got ${v && v.constructor ? v.constructor.name : typeof v}.`);
  }
  function checkBool(n) {
    if (!n || typeof n !== 'object') return;
    if (n.t === 'bin' && (n.op === 'AND' || n.op === 'OR')) {
      for (const side of [n.a, n.b]) {
        const ty = S.typeOf(side);
        if (ty !== 'boolean' && ty !== 'void') {
          throw E('AnalysisException', `[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve "${S.label(n)}" due to data type mismatch: the left and right operands of the binary operator have incompatible types ("${S.typeOf(n.a).toUpperCase()}" and "${S.typeOf(n.b).toUpperCase()}").`);
        }
      }
    }
    for (const k of ['x', 'a', 'b']) if (n[k]) checkBool(n[k]);
  }
  const flat = (args) => args.flatMap((a) => (Array.isArray(a) ? a : a instanceof Tuple ? a.items : [a]));
  const itemOf = (c) => ({ expr: c.ast, alias: c.alias });

  function dfMethod(df, name, sess) {
    const M = {
      filter: (args) => {
        const c = toCol(args[0], 'expr');
        const b = S.bind(c.ast, df.schema);
        checkBool(b);
        if (S.typeOf(b) !== 'boolean') throw E('AnalysisException', `[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] Cannot resolve "${S.label(b)}": filter expression must be BOOLEAN, but it is "${S.typeOf(b).toUpperCase()}".`);
        return df.derive({ rows: df.rows.filter((r) => S.ev(b, r) === true), schema: df.schema }, 'filter ' + S.label(b));
      },
      select: (args) => {
        const items = [];
        for (const a of flat(args)) {
          if (a === '*') df.schema.forEach((f) => items.push({ expr: { t: 'col', name: f.name }, alias: f.name }));
          else items.push(itemOf(toCol(a)));
        }
        const res = S.runSelect({ items, groupBy: [], orderBy: [] }, { rows: df.rows, schema: df.schema });
        return df.derive(res, 'select ' + res.schema.map((f) => f.name).join(', '));
      },
      selectExpr: (args) => {
        const items = flat(args).map((s) => {
          const m = /^(.*?)\s+(?:as\s+)?`?(\w+)`?\s*$/i.exec(s);
          const tryParse = (t) => { try { return S.parseExpr(t); } catch (e) { return null; } };
          const whole = tryParse(s);
          if (whole) return { expr: whole, alias: null };
          if (m && tryParse(m[1])) return { expr: S.parseExpr(m[1]), alias: m[2] };
          return { expr: S.parseExpr(s), alias: null };
        });
        const res = S.runSelect({ items, groupBy: [], orderBy: [] }, { rows: df.rows, schema: df.schema });
        return df.derive(res, 'selectExpr ' + res.schema.map((f) => f.name).join(', '));
      },
      withColumn: (args) => {
        const [nm, c] = args;
        if (!(c instanceof Col)) throw E('PySparkTypeError', '[NOT_COLUMN] Argument `col` should be a Column. Wrap plain values in lit(...).');
        const items = []; let replaced = false;
        df.schema.forEach((f) => {
          if (f.name.toLowerCase() === String(nm).toLowerCase()) { items.push({ expr: c.ast, alias: nm }); replaced = true; }
          else items.push({ expr: { t: 'col', name: f.name }, alias: f.name });
        });
        if (!replaced) items.push({ expr: c.ast, alias: nm });
        return df.derive(S.runSelect({ items, groupBy: [], orderBy: [] }, df), `withColumn ${nm} = ${S.label(c.ast)}`);
      },
      withColumnRenamed: (args) => {
        const [a, b] = args;
        const schema = df.schema.map((f) => (f.name === a ? { ...f, name: b } : f));
        const rows = df.rows.map((r) => { const o = {}; Object.keys(r).forEach((k) => { o[k === a ? b : k] = r[k]; }); return o; });
        return df.derive({ rows, schema }, `rename ${a} -> ${b}`);
      },
      drop: (args) => {
        const names = flat(args).map((a) => (a instanceof Col ? S.label(a.ast) : String(a)).toLowerCase());
        const keep = df.schema.filter((f) => !names.includes(f.name.toLowerCase()));
        return df.derive({ rows: df.rows.map((r) => { const o = {}; keep.forEach((f) => { o[f.name] = r[f.name]; }); return o; }), schema: keep }, 'drop ' + names.join(', '));
      },
      groupBy: (args) => new Grouped(df, flat(args).map((a) => toCol(a))),
      agg: (args, kw) => groupedMethod(new Grouped(df, []), 'agg', sess).call(args, kw),
      orderBy: (args, kw) => {
        const cols = flat(args).map((a) => toCol(a));
        let asc = kw.ascending;
        const specs = cols.map((c, k) => {
          let desc = c.dir === 'desc';
          if (asc !== undefined) { const v = Array.isArray(asc) ? asc[k] : asc; desc = v === false || v === 0; }
          return { expr: S.bind(c.ast, df.schema), desc };
        });
        const pairs = S.sortRows(df.rows.map((r) => ({ r })), specs, (p, k) => S.ev(specs[k].expr, p.r));
        return df.derive({ rows: pairs.map((p) => p.r), schema: df.schema, shuffle: true }, 'orderBy ' + specs.map((s) => S.label(s.expr) + (s.desc ? ' DESC' : '')).join(', '));
      },
      limit: (args) => df.derive({ rows: df.rows.slice(0, num(args[0])), schema: df.schema }, 'limit ' + num(args[0])),
      distinct: () => df.derive({ rows: S.dedupe(df.rows), schema: df.schema, shuffle: true }, 'distinct'),
      dropDuplicates: (args) => {
        const subset = args[0] ? flat([args[0]]).map(String) : df.schema.map((f) => f.name);
        subset.forEach((s) => S.bind(colRef(s), df.schema));
        const seen = new Set();
        const rows = df.rows.filter((r) => { const k = JSON.stringify(subset.map((s) => r[s])); if (seen.has(k)) return false; seen.add(k); return true; });
        return df.derive({ rows, schema: df.schema, shuffle: true }, 'dropDuplicates ' + subset.join(', '));
      },
      dropna: (args, kw) => {
        const subset = kw.subset ? flat([kw.subset]).map(String) : df.schema.map((f) => f.name);
        const how = kw.how || args[0] || 'any';
        const rows = df.rows.filter((r) => (how === 'all' ? !subset.every((s) => r[s] == null) : !subset.some((s) => r[s] == null)));
        return df.derive({ rows, schema: df.schema }, 'dropna ' + subset.join(', '));
      },
      fillna: (args, kw) => {
        const val = num(args[0]);
        const subset = kw.subset || args[1] ? flat([kw.subset || args[1]]).map(String) : df.schema.map((f) => f.name);
        const ok = (f) => subset.includes(f.name) && ((typeof val === 'number' && S.isNum(f.type)) || (typeof val === 'string' && f.type === 'string'));
        const rows = df.rows.map((r) => { const o = { ...r }; df.schema.forEach((f) => { if (ok(f) && o[f.name] == null) o[f.name] = val; }); return o; });
        return df.derive({ rows, schema: df.schema }, 'fillna ' + pyRepr(val));
      },
      join: (args, kw) => {
        const other = args[0]; const on = flat([args[1] !== undefined ? args[1] : kw.on]).map(String); const how = String(args[2] || kw.how || 'inner').toLowerCase();
        if (!(other instanceof DF)) throw E('PySparkTypeError', 'join needs another DataFrame as the first argument.');
        on.forEach((c) => { S.bind(colRef(c), df.schema); S.bind(colRef(c), other.schema); });
        const idx = new Map();
        other.rows.forEach((r) => { const k = JSON.stringify(on.map((c) => r[c])); if (!idx.has(k)) idx.set(k, []); idx.get(k).push(r); });
        const extra = other.schema.filter((f) => !on.includes(f.name));
        const rows = [];
        df.rows.forEach((l) => {
          const m = idx.get(JSON.stringify(on.map((c) => l[c])));
          if (m) m.forEach((r) => { const o = { ...l }; extra.forEach((f) => { o[f.name] = r[f.name]; }); rows.push(o); });
          else if (how === 'left' || how === 'left_outer') { const o = { ...l }; extra.forEach((f) => { o[f.name] = null; }); rows.push(o); }
        });
        return df.derive({ rows, schema: df.schema.concat(extra), shuffle: true }, `join ${how} on ${on.join(', ')}`);
      },
      union: (args) => df.derive({ rows: df.rows.concat(args[0].rows), schema: df.schema }, 'union'),
      describe: (args) => {
        const cols = flat(args).length ? flat(args).map(String) : df.schema.filter((f) => f.type !== 'struct').map((f) => f.name);
        const fs = cols.map((c) => df.schema.find((f) => f.name === c) || (() => { throw S.unresolved(c, df.schema); })());
        const stat = (f, s) => {
          const vals = df.rows.map((r) => r[f.name]).filter((v) => v != null);
          const n = S.isNum(f.type);
          if (s === 'count') return String(vals.length);
          if (s === 'mean') return n && vals.length ? String(vals.reduce((a, b) => a + b, 0) / vals.length) : null;
          if (s === 'stddev') {
            if (!n || vals.length < 2) return null;
            const m = vals.reduce((a, b) => a + b, 0) / vals.length;
            return String(Math.sqrt(vals.reduce((a, b) => a + (b - m) ** 2, 0) / (vals.length - 1)));
          }
          if (!vals.length) return null;
          const sorted = vals.slice().sort(S.cmp);
          return fmtCell(s === 'min' ? sorted[0] : sorted[sorted.length - 1], f.type);
        };
        const rows = ['count', 'mean', 'stddev', 'min', 'max'].map((s) => { const o = { summary: s }; fs.forEach((f) => { o[f.name] = stat(f, s); }); return o; });
        return df.derive({ rows, schema: [{ name: 'summary', type: 'string' }].concat(fs.map((f) => ({ name: f.name, type: 'string' }))), shuffle: true }, 'describe');
      },
      count: () => sess.action(df, 'count', () => df.rows.length),
      show: (args, kw) => sess.action(df, 'show', () => {
        const n = num(args[0] !== undefined ? args[0] : kw.n !== undefined ? kw.n : 20);
        const tr = args[1] !== undefined ? args[1] : kw.truncate !== undefined ? kw.truncate : true;
        sess.emit({ type: 'text', text: showTable(df, n, tr) });
        return null;
      }),
      collect: () => sess.action(df, 'collect', () => df.rows.map((r) => new Row(r))),
      first: () => sess.action(df, 'first', () => (df.rows[0] ? new Row(df.rows[0]) : null)),
      head: (args) => sess.action(df, 'head', () => (args[0] === undefined ? (df.rows[0] ? new Row(df.rows[0]) : null) : df.rows.slice(0, num(args[0])).map((r) => new Row(r)))),
      take: (args) => sess.action(df, 'take', () => df.rows.slice(0, num(args[0])).map((r) => new Row(r))),
      printSchema: () => { sess.emit({ type: 'text', text: printSchema(df.schema) }); sess.event({ type: 'schema', df }); return null; },
      createOrReplaceTempView: (args) => { sess.views[String(args[0]).toLowerCase()] = { name: String(args[0]), df }; sess.event({ type: 'view', name: String(args[0]), df }); return null; },
      cache: () => df, persist: () => df, unpersist: () => df,
    };
    M.where = M.filter; M.sort = M.orderBy; M.groupby = M.groupBy; M.drop_duplicates = M.dropDuplicates;
    M.createTempView = M.createOrReplaceTempView; M.unionByName = M.union; M.summary = M.describe;
    return M[name] ? new Fn('DataFrame.' + name, M[name]) : undefined;
  }
  function groupedMethod(g, name) {
    const { df } = g;
    const run = (aggItems, op) => {
      const keyItems = g.keys.map(itemOf);
      const res = S.runSelect({ items: keyItems.concat(aggItems), groupBy: g.keys.map((k) => k.ast), orderBy: [] }, df);
      return df.derive(res, op + (g.keys.length ? ' by ' + g.keys.map((k) => S.label(k.ast)).join(', ') : ''));
    };
    const simple = (fn) => (args) => {
      const cols = flat(args).length ? flat(args).map(String) : df.schema.filter((f) => S.isNum(f.type)).map((f) => f.name);
      return run(cols.map((c) => ({ expr: { t: 'fn', name: fn, args: [colRef(c)] }, alias: null })), fn);
    };
    const M = {
      count: () => run([{ expr: { t: 'fn', name: 'count', args: [], star: true }, alias: 'count' }], 'groupBy count'),
      agg: (args) => {
        let items = [];
        if (args.length === 1 && args[0] && typeof args[0] === 'object' && !(args[0] instanceof Col) && !Array.isArray(args[0])) {
          items = Object.entries(args[0]).map(([c, f]) => ({ expr: { t: 'fn', name: S.ALIAS_FN[f] || f, args: c === '*' ? [] : [colRef(c)], star: c === '*' }, alias: null }));
        } else items = flat(args).map((a) => itemOf(toCol(a)));
        return run(items, 'agg ' + items.map((it) => it.alias || S.label(it.expr)).join(', '));
      },
      sum: simple('sum'), avg: simple('avg'), mean: simple('avg'), min: simple('min'), max: simple('max'),
    };
    return M[name] ? new Fn('GroupedData.' + name, M[name]) : undefined;
  }
  function showTable(df, n, truncate) {
    const cols = df.schema;
    const rows = df.rows.slice(0, n);
    const tr = truncate === true ? 20 : truncate === false ? 0 : num(truncate);
    const cut = (s) => (tr > 0 && s.length > tr ? (tr < 4 ? s.slice(0, tr) : s.slice(0, tr - 3) + '...') : s);
    const cells = rows.map((r) => cols.map((f) => cut(fmtCell(r[f.name], f.type))));
    const w = cols.map((f, k) => Math.max(3, f.name.length, ...cells.map((c) => c[k].length)));
    const pad = (s, k) => (tr > 0 ? s.padStart(w[k]) : s.padEnd(w[k]));
    const sep = '+' + w.map((x) => '-'.repeat(x)).join('+') + '+';
    const lines = [sep, '|' + cols.map((f, k) => pad(f.name, k)).join('|') + '|', sep];
    cells.forEach((c) => lines.push('|' + c.map((s, k) => pad(s, k)).join('|') + '|'));
    lines.push(sep);
    if (df.rows.length > n) lines.push(`only showing top ${n} row${n === 1 ? '' : 's'}`);
    return lines.join('\n');
  }

  /* ======================= functions module (F) ======================= */
  function makeF() {
    const c1 = (name, sqlName) => new Fn(name, (args) => new Col({ t: 'fn', name: sqlName || name, args: [toCol(args[0]).ast] }));
    const F = {
      col: new Fn('col', (args) => new Col(colRef(args[0]))),
      column: new Fn('column', (args) => new Col(colRef(args[0]))),
      lit: new Fn('lit', (args) => new Col(litAst(args[0]))),
      expr: new Fn('expr', (args) => new Col(S.parseExpr(args[0]))),
      count: new Fn('count', (args) => (args[0] === '*' || (args[0] instanceof Col && args[0].ast.t === 'lit') ? new Col({ t: 'fn', name: 'count', args: [], star: true }) : new Col({ t: 'fn', name: 'count', args: [toCol(args[0]).ast] }))),
      countDistinct: new Fn('countDistinct', (args) => new Col({ t: 'fn', name: 'count_distinct', args: [toCol(args[0]).ast] })),
      count_distinct: new Fn('count_distinct', (args) => new Col({ t: 'fn', name: 'count_distinct', args: [toCol(args[0]).ast] })),
      sum: c1('sum'), avg: c1('avg'), mean: c1('mean', 'avg'), min: c1('min'), max: c1('max'), stddev: c1('stddev'),
      upper: c1('upper'), lower: c1('lower'), trim: c1('trim'), length: c1('length'), abs: c1('abs'),
      hour: c1('hour'), year: c1('year'), month: c1('month'), to_date: c1('to_date'),
      round: new Fn('round', (args) => new Col({ t: 'fn', name: 'round', args: [toCol(args[0]).ast, litAst(args[1] === undefined ? 0 : args[1])] })),
      coalesce: new Fn('coalesce', (args) => new Col({ t: 'fn', name: 'coalesce', args: flat(args).map((a) => toCol(a).ast) })),
      concat: new Fn('concat', (args) => new Col({ t: 'fn', name: 'concat', args: flat(args).map((a) => toCol(a).ast) })),
      when: new Fn('when', (args) => new Col({ t: 'case', whens: [[toCol(args[0]).ast, valueCol(args[1]).ast]], else: null })),
      desc: new Fn('desc', (args) => toCol(args[0]).with({ dir: 'desc' })),
      asc: new Fn('asc', (args) => toCol(args[0]).with({ dir: 'asc' })),
      current_date: new Fn('current_date', () => new Col({ t: 'fn', name: 'current_date', args: [] })),
    };
    return F;
  }
  const valueCol = (v) => (v instanceof Col ? v : new Col(litAst(v)));
  function colMethod(c, name) {
    const M = {
      alias: (a) => c.with({ alias: String(a[0]) }), name: (a) => c.with({ alias: String(a[0]) }),
      desc: () => c.with({ dir: 'desc' }), asc: () => c.with({ dir: 'asc' }),
      isNull: () => new Col({ t: 'isnull', x: c.ast }), isNotNull: () => new Col({ t: 'isnull', x: c.ast, neg: true }),
      isin: (a) => new Col({ t: 'in', x: c.ast, list: flat(a).map((v) => valueCol(v).ast) }),
      contains: (a) => new Col({ t: 'like', x: c.ast, pat: '%' + a[0] + '%' }),
      startswith: (a) => new Col({ t: 'like', x: c.ast, pat: a[0] + '%' }),
      endswith: (a) => new Col({ t: 'like', x: c.ast, pat: '%' + a[0] }),
      like: (a) => new Col({ t: 'like', x: c.ast, pat: a[0] }),
      between: (a) => new Col({ t: 'between', x: c.ast, lo: valueCol(a[0]).ast, hi: valueCol(a[1]).ast }),
      cast: (a) => new Col({ t: 'cast', x: c.ast, type: String(a[0]) }), astype: (a) => new Col({ t: 'cast', x: c.ast, type: String(a[0]) }),
      when: (a) => { if (c.ast.t !== 'case') throw E('PySparkValueError', 'when() can only be applied on a Column previously generated by when()'); return new Col({ ...c.ast, whens: c.ast.whens.concat([[toCol(a[0]).ast, valueCol(a[1]).ast]]) }); },
      otherwise: (a) => { if (c.ast.t !== 'case') throw E('PySparkValueError', 'otherwise() can only be applied on a Column previously generated by when()'); return new Col({ ...c.ast, else: valueCol(a[0]).ast }); },
    };
    return M[name] ? new Fn('Column.' + name, M[name]) : undefined;
  }

  /* ======================= Session ======================= */
  function normPath(p) { let s = String(p).replace(/^dbfs:/, '').replace(/\/+$/, ''); if (!s.startsWith('/')) s = '/' + s; return s; }

  class Session {
    constructor(files, onEvent) {
      this.files = files; this.onEvent = onEvent || (() => {});
      this.views = {}; this.jobId = 0; this.outN = 0; this.connected = false;
      this.F = makeF();
      this.globals = this.makeGlobals();
      this.env = {};
    }
    event(e) { try { this.onEvent(e); } catch (x) { /* mission checks never break a run */ } }
    emit(o) { this.outputs.push(o); }
    jobsFor(df, action) {
      const stages = [];
      for (let s = 0; s <= df.meta.shuffles; s++) stages.push({ id: 0, tasks: s === 0 ? df.meta.partitions : 1, note: s === 0 ? 'Scan ' + (df.meta.source ? df.meta.source.name : 'data') : 'After shuffle (AQE coalesced 200 to 1 partition)' });
      if (action === 'count' && df.meta.shuffles === 0) stages.push({ tasks: 1, note: 'Final count' });
      stages.forEach((s) => { s.id = this.stageSeq = (this.stageSeq || 0) + 1; });
      return { id: this.jobId++, action, stages };
    }
    action(df, kind, fn) {
      if (df.meta.failfast) throw E('SparkException', df.meta.failfast);
      if (df.meta.onlyCorrupt && kind !== 'count') {
        throw E('AnalysisException', '[UNSUPPORTED_FEATURE.QUERY_ONLY_CORRUPT_RECORD_COLUMN] Queries from raw JSON/CSV/XML files are disallowed when the referenced columns only include the internal corrupt record column (named `_corrupt_record` by default).');
      }
      this.jobs.push(this.jobsFor(df, kind));
      const v = fn();
      this.event({ type: 'action', action: kind, df, value: v });
      return v;
    }
    makeGlobals() {
      const sess = this;
      const reader = (opts) => new NS('DataFrameReader', {
        option: new Fn('option', (a) => reader({ ...opts, [String(a[0]).toLowerCase()]: a[1] })),
        options: new Fn('options', (a, kw) => { const o = { ...opts }; Object.entries(kw).forEach(([k, v]) => { o[k.toLowerCase()] = v; }); return reader(o); }),
        format: new Fn('format', (a) => reader({ ...opts, __format: String(a[0]).toLowerCase() })),
        schema: new Fn('schema', (a) => reader({ ...opts, __schema: typeof a[0] === 'string' ? parseDDL(a[0]) : a[0] })),
        csv: new Fn('csv', (a, kw) => sess.read('csv', a[0], { ...opts, ...lowerKeys(kw) })),
        json: new Fn('json', (a, kw) => sess.read('json', a[0], { ...opts, ...lowerKeys(kw) })),
        load: new Fn('load', (a, kw) => sess.read(opts.__format || 'parquet', a[0], { ...opts, ...lowerKeys(kw) })),
        table: new Fn('table', (a) => sess.table(a[0])),
      });
      const lowerKeys = (kw) => { const o = {}; Object.entries(kw).forEach(([k, v]) => { o[k.toLowerCase()] = v; }); return o; };
      const spark = new NS('SparkSession', {
        version: '3.5.0',
        sql: new Fn('sql', (a) => sess.sql(String(a[0]))),
        table: new Fn('table', (a) => sess.table(a[0])),
      });
      Object.defineProperty(spark.attrs, 'read', { get: () => reader({}) });
      const dbutils = new NS('dbutils', {
        fs: new NS('dbutils.fs', {
          ls: new Fn('ls', (a) => sess.ls(a[0])),
          head: new Fn('head', (a) => sess.head(a[0], a[1])),
          help: new Fn('help', () => { sess.emit({ type: 'stdout', text: 'dbutils.fs: ls(path), head(path, maxBytes)' }); return null; }),
        }),
      });
      const display = new Fn('display', (a) => {
        const v = a[0];
        if (v instanceof DF) {
          sess.action(v, 'display', () => null);
          sess.emit({ type: 'table', schema: v.schema, rows: v.rows });
        } else if (Array.isArray(v) && v.length && v[0] instanceof FileInfo) {
          sess.emit({ type: 'table', schema: ['path', 'name', 'size', 'modificationTime'].map((n) => ({ name: n, type: n === 'size' || n === 'modificationTime' ? 'bigint' : 'string' })), rows: v.map((f) => ({ ...f })) });
        } else sess.emit({ type: 'stdout', text: pyStr(v) });
        return null;
      });
      const print = new Fn('print', (a, kw) => { sess.emit({ type: 'stdout', text: a.map(pyStr).join(kw.sep != null ? kw.sep : ' ') }); return null; });
      const builtins = {
        spark, dbutils, display, print,
        len: new Fn('len', (a) => { const v = a[0]; if (Array.isArray(v)) return v.length; if (typeof v === 'string') return v.length; if (v instanceof Tuple) return v.items.length; if (v instanceof DF) throw E('TypeError', "object of type 'DataFrame' has no len(). Use df.count() to count rows."); throw E('TypeError', `object of type '${typeof v}' has no len()`); }),
        str: new Fn('str', (a) => pyStr(a[0])),
        int: new Fn('int', (a) => Math.trunc(Number(num(a[0])))),
        float: new Fn('float', (a) => new PyFloat(Number(num(a[0])))),
        round: new Fn('round', (a) => { const n = a[1] === undefined ? 0 : num(a[1]); const v = Number(Math.round(Number(num(a[0]) + 'e' + n)) + 'e-' + n); return n ? new PyFloat(v) : v; }),
        list: new Fn('list', (a) => (Array.isArray(a[0]) ? a[0].slice() : a[0] instanceof Tuple ? a[0].items.slice() : [])),
        sorted: new Fn('sorted', (a) => a[0].slice().sort(S.cmp)),
        sum: new Fn('sum', (a) => a[0].reduce((s, v) => s + num(v), 0)),
        max: new Fn('max', (a) => (a.length > 1 ? a : a[0]).map(num).reduce((m, v) => (v > m ? v : m))),
        min: new Fn('min', (a) => (a.length > 1 ? a : a[0]).map(num).reduce((m, v) => (v < m ? v : m))),
        range: new Fn('range', (a) => { const [s, e] = a.length > 1 ? [num(a[0]), num(a[1])] : [0, num(a[0])]; return Array.from({ length: Math.max(0, e - s) }, (_, k) => s + k); }),
        type: new Fn('type', (a) => `<class '${a[0] instanceof DF ? 'pyspark.sql.connect.dataframe.DataFrame' : a[0] instanceof Col ? 'pyspark.sql.connect.column.Column' : typeof a[0] === 'number' ? 'int' : typeof a[0] === 'string' ? 'str' : 'object'}'>`),
      };
      return builtins;
    }
    /* ---------- file system ---------- */
    ls(p) {
      const path = normPath(p);
      this.event({ type: 'ls', path });
      const files = Object.keys(this.files);
      const kids = new Map();
      files.forEach((f) => {
        if (f === path) kids.set(f, { file: f });
        else if (f.startsWith(path + '/')) {
          const rest = f.slice(path.length + 1); const first = rest.split('/')[0];
          kids.set(first, rest.includes('/') ? { dir: path + '/' + first } : { file: f });
        }
      });
      if (!kids.size) throw E('ExecutionError', `java.io.FileNotFoundException: No such file or directory: dbfs:${path}`);
      return [...kids.entries()].map(([n, v]) => (v.dir
        ? new FileInfo({ path: 'dbfs:' + v.dir + '/', name: n + '/', size: 0, modificationTime: 0 })
        : new FileInfo({ path: 'dbfs:' + v.file, name: v.file.split('/').pop(), size: this.files[v.file].text.length, modificationTime: this.files[v.file].mtime })));
    }
    head(p, maxBytes) {
      const path = normPath(p);
      const f = this.files[path];
      if (!f) throw E('ExecutionError', `java.io.FileNotFoundException: No such file or directory: dbfs:${path}`);
      this.event({ type: 'head', path });
      const n = maxBytes === undefined ? 65536 : num(maxBytes);
      const out = f.text.slice(0, n);
      return (f.text.length > n ? `[Truncated to first ${n} bytes]\n` : '') + out;
    }
    read(format, p, opts) {
      const path = normPath(p);
      const f = this.files[path];
      if (!f) {
        if (Object.keys(this.files).some((k) => k.startsWith(path + '/'))) throw E('AnalysisException', `[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for ${format.toUpperCase()}. Point the reader at a file such as ${path}/payments.csv.`);
        throw E('AnalysisException', `[PATH_NOT_FOUND] Path does not exist: dbfs:${path}.`);
      }
      const name = path.split('/').pop();
      if (format === 'parquet' || format === 'delta') throw E('SparkException', `[CANNOT_READ_FILE_FOOTER] Could not read footer for file: dbfs:${path}. The file is not ${format}. Use .format("csv") or .format("json").`);
      let df;
      if (format === 'csv') {
        const res = readCsv(f.text, opts);
        df = new DF(res.rows, res.schema, { source: { name, path, format }, ops: ['read csv ' + name] });
        if (res.mode === 'FAILFAST' && res.malformed.length) {
          df.meta.failfast = `[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: [${res.malformed[0]}]. Parse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.`;
        }
        df.meta.malformed = res.malformed.length;
        if (String(opts.inferschema).toLowerCase() === 'true') this.jobs.push({ id: this.jobId++, action: 'infer schema', stages: [{ id: (this.stageSeq = (this.stageSeq || 0) + 1), tasks: 1, note: 'Scan ' + name + ' to infer column types' }] });
        else if (String(opts.header).toLowerCase() === 'true') this.jobs.push({ id: this.jobId++, action: 'read header', stages: [{ id: (this.stageSeq = (this.stageSeq || 0) + 1), tasks: 1, note: 'Read the first line of ' + name }] });
      } else if (format === 'json') {
        const res = readJson(f.text, opts);
        df = new DF(res.rows, res.schema, { source: { name, path, format }, ops: ['read json ' + name], onlyCorrupt: res.onlyCorrupt });
        this.jobs.push({ id: this.jobId++, action: 'infer schema', stages: [{ id: (this.stageSeq = (this.stageSeq || 0) + 1), tasks: 1, note: 'Scan ' + name + ' to infer the JSON schema' }] });
      } else throw E('AnalysisException', `[UNSUPPORTED_DATASOURCE] Data source "${format}" is not supported in this practice notebook. Use csv or json.`);
      this.event({ type: 'read', format, path, name, opts, df });
      return df;
    }
    table(name) {
      const v = this.views[String(name).toLowerCase()];
      if (v) return v.df;
      throw E('AnalysisException', `[TABLE_OR_VIEW_NOT_FOUND] The table or view \`${name}\` cannot be found. Create it first with df.createOrReplaceTempView("${String(name).split('.').pop()}"). Saved tables arrive in Module 2 (Bronze layer).`);
    }
    /* ---------- Spark SQL ---------- */
    sql(text) {
      const stmts = text.split(/;\s*(?:\n|$)/).map((s) => s.trim()).filter(Boolean);
      let last = null;
      for (const s of stmts) last = this.sqlOne(s);
      return last;
    }
    sqlOne(text) {
      const st = S.parseStatement(text);
      if (st.kind === 'show_tables') {
        const rows = Object.values(this.views).map((v) => ({ namespace: '', tableName: v.name, isTemporary: true }));
        return new DF(rows, [{ name: 'namespace', type: 'string' }, { name: 'tableName', type: 'string' }, { name: 'isTemporary', type: 'boolean' }], { ops: ['SHOW TABLES'] });
      }
      if (st.kind === 'describe') {
        const df = this.table(st.name);
        return new DF(df.schema.map((f) => ({ col_name: f.name, data_type: simpleType(f), comment: null })), [{ name: 'col_name', type: 'string' }, { name: 'data_type', type: 'string' }, { name: 'comment', type: 'string' }], { ops: ['DESCRIBE ' + st.name] });
      }
      if (st.kind === 'use') return new DF([], [], { ops: [] });
      const q = st.q;
      if (!q.from) {
        const res = S.runSelect(q, { rows: [{}], schema: [] });
        return new DF(res.rows, res.schema, { ops: ['sql ' + text] });
      }
      const src = this.table(q.from.name);
      const res = S.runSelect(q, src);
      const df = new DF(res.rows, res.schema, { ...src.meta, ops: src.meta.ops.concat(['sql ' + text.replace(/\s+/g, ' ')]), shuffles: src.meta.shuffles + (res.shuffle ? 1 : 0), onlyCorrupt: false });
      if (st.kind === 'create_view') { this.views[st.name.toLowerCase()] = { name: st.name, df }; this.event({ type: 'view', name: st.name, df }); return null; }
      this.event({ type: 'sql', text, df });
      return df;
    }
    /* ---------- Python evaluation ---------- */
    lookup(id) {
      if (Object.prototype.hasOwnProperty.call(this.env, id)) return this.env[id];
      if (Object.prototype.hasOwnProperty.call(this.globals, id)) return this.globals[id];
      if (['col', 'lit', 'sum', 'count', 'avg', 'upper', 'when'].includes(id)) {
        throw E('NameError', `name '${id}' is not defined. Import it first: from pyspark.sql.functions import ${id}`);
      }
      if (id === 'F') throw E('NameError', "name 'F' is not defined. Add: from pyspark.sql import functions as F");
      throw E('NameError', `name '${id}' is not defined`);
    }
    doImport(text) {
      let m;
      if ((m = /^from pyspark\.sql import (.+)$/.exec(text))) {
        m[1].split(',').map((s) => s.trim()).forEach((s) => { const [a, , b] = s.split(/\s+/); if (a === 'functions') this.env[b || a] = new NS('pyspark.sql.functions', this.F); });
        return;
      }
      if ((m = /^import pyspark\.sql\.functions as (\w+)$/.exec(text))) { this.env[m[1]] = new NS('pyspark.sql.functions', this.F); return; }
      if ((m = /^from pyspark\.sql\.functions import (.+)$/.exec(text))) {
        if (m[1].trim() === '*') { Object.assign(this.env, this.F); return; }
        m[1].replace(/[()]/g, '').split(',').map((s) => s.trim()).filter(Boolean).forEach((s) => {
          const [a, , b] = s.split(/\s+/);
          if (!this.F[a]) throw E('ImportError', `cannot import name '${a}' from 'pyspark.sql.functions' (this simulator supports: ${Object.keys(this.F).join(', ')})`);
          this.env[b || a] = this.F[a];
        });
      }
      // any other import (pyspark.sql.types, etc.) is accepted silently
    }
    getattr(obj, name) {
      if (obj instanceof DF) {
        if (name === 'columns') return obj.schema.map((f) => f.name);
        if (name === 'dtypes') return obj.schema.map((f) => new Tuple([f.name, simpleType(f)]));
        if (name === 'schema') return new NS('StructType', {});
        if (name === 'rdd') return new NS('RDD', { getNumPartitions: new Fn('getNumPartitions', () => obj.meta.partitions) });
        if (name === 'na') return new NS('DataFrameNaFunctions', { drop: dfMethod(obj, 'dropna', this), fill: dfMethod(obj, 'fillna', this) });
        if (name === 'write') throw E('NotSupported', 'Writing Delta tables starts in Module 2 (Bronze layer). In Module 1 we read and inspect.');
        const m = dfMethod(obj, name, this);
        if (m) return m;
        const f = obj.schema.find((x) => x.name === name);
        if (f) return new Col({ t: 'col', name: f.name });
        throw E('AttributeError', `'DataFrame' object has no attribute '${name}'`);
      }
      if (obj instanceof Grouped) { const m = groupedMethod(obj, name); if (m) return m; throw E('AttributeError', `'GroupedData' object has no attribute '${name}'`); }
      if (obj instanceof Col) { const m = colMethod(obj, name); if (m) return m; throw E('AttributeError', `'Column' object has no attribute '${name}'`); }
      if (obj instanceof NS) { if (name in obj.attrs) return obj.attrs[name]; throw E('AttributeError', `'${obj.name}' object has no attribute '${name}'`); }
      if (obj instanceof Row) { if (name in obj.obj) return obj.obj[name]; throw E('AttributeError', name); }
      if (obj instanceof FileInfo) { if (name in obj) return obj[name]; throw E('AttributeError', `'FileInfo' object has no attribute '${name}'`); }
      if (typeof obj === 'string') {
        const sm = { upper: () => obj.toUpperCase(), lower: () => obj.toLowerCase(), strip: () => obj.trim(), split: (a) => obj.split(a[0] === undefined ? /\s+/ : a[0]), replace: (a) => obj.split(a[0]).join(a[1]), startswith: (a) => obj.startsWith(a[0]), endswith: (a) => obj.endsWith(a[0]) };
        if (sm[name]) return new Fn('str.' + name, sm[name]);
      }
      throw E('AttributeError', `'${obj === null ? 'NoneType' : Array.isArray(obj) ? 'list' : typeof obj}' object has no attribute '${name}'`);
    }
    evalNode(n) {
      switch (n.k) {
        case 'num': return n.float ? new PyFloat(n.v) : n.v;
        case 'str': return n.v;
        case 'const': return n.v;
        case 'fstr': return n.parts.map((p) => (p.lit != null ? p.lit : this.fstr(p.f))).join('');
        case 'name': return this.lookup(n.id);
        case 'list': return n.items.map((x) => this.evalNode(x));
        case 'tuple': return new Tuple(n.items.map((x) => this.evalNode(x)));
        case 'dict': { const o = {}; n.pairs.forEach(([k, v]) => { o[this.evalNode(k)] = this.evalNode(v); }); return o; }
        case 'attr': return this.getattr(this.evalNode(n.obj), n.name);
        case 'index': {
          const o = this.evalNode(n.obj), i = this.evalNode(n.idx);
          if (o instanceof DF) {
            if (typeof i === 'string') { S.bind(colRef(i), o.schema); return new Col(colRef(i)); }
            if (i instanceof Col) return dfMethod(o, 'filter', this).call([i], {});
          }
          if (o instanceof Row) { if (typeof i === 'number') return Object.values(o.obj)[i]; return o.obj[i]; }
          if (Array.isArray(o)) { const k = num(i) < 0 ? o.length + num(i) : num(i); if (k >= o.length || k < 0) throw E('IndexError', 'list index out of range'); return o[k]; }
          if (o instanceof Tuple) return o.items[num(i)];
          if (o && typeof o === 'object') { if (i in o) return o[i]; throw E('KeyError', pyRepr(i)); }
          throw E('TypeError', 'object is not subscriptable');
        }
        case 'slice': {
          const o = this.evalNode(n.obj);
          const lo = n.lo ? num(this.evalNode(n.lo)) : undefined, hi = n.hi ? num(this.evalNode(n.hi)) : undefined;
          if (Array.isArray(o) || typeof o === 'string') return o.slice(lo, hi);
          if (o instanceof Tuple) return new Tuple(o.items.slice(lo, hi));
          throw E('TypeError', 'object is not subscriptable');
        }
        case 'call': {
          const fn = this.evalNode(n.fn);
          const args = []; n.args.forEach((a) => { if (a.k === 'star') { const v = this.evalNode(a.x); args.push(...(Array.isArray(v) ? v : v.items)); } else args.push(this.evalNode(a)); });
          const kw = {}; Object.entries(n.kwargs).forEach(([k, v]) => { kw[k] = this.evalNode(v); });
          if (!(fn instanceof Fn)) {
            if (fn instanceof Col) throw E('PySparkTypeError', `[NOT_CALLABLE] Argument \`${S.label(fn.ast)}\` should be a callable. Did you mean df.${n.fn.name}? It is a column, not a method.`);
            throw E('TypeError', `'${fn === null ? 'NoneType' : typeof fn}' object is not callable`);
          }
          return fn.call(args, kw);
        }
        case 'unop': {
          const v = this.evalNode(n.x);
          if (v instanceof Col) return new Col(n.op === '~' ? { t: 'not', x: v.ast } : n.op === '-' ? { t: 'neg', x: v.ast } : v.ast);
          if (n.op === '-') return v instanceof PyFloat ? new PyFloat(-v.v) : -v;
          if (n.op === '~') return ~v;
          return v;
        }
        case 'bin': {
          const a = this.evalNode(n.a), b = this.evalNode(n.b);
          if (a instanceof Col || b instanceof Col) {
            const op = { '&': 'AND', '|': 'OR', '//': '/', '**': '*' }[n.op] || n.op;
            return new Col({ t: 'bin', op, a: valueCol(a).ast, b: valueCol(b).ast });
          }
          if (a instanceof DF || b instanceof DF) throw E('TypeError', `unsupported operand type(s) for ${n.op}: 'DataFrame'`);
          const x = num(a), y = num(b);
          const fl = a instanceof PyFloat || b instanceof PyFloat || n.op === '/';
          let r;
          switch (n.op) {
            case '+': if (typeof x === 'string' || typeof y === 'string') { if (typeof x !== typeof y) throw E('TypeError', 'can only concatenate str (not "' + (typeof y === 'string' ? 'int' : 'str') + '") to str'); return x + y; } if (Array.isArray(x)) return x.concat(y); r = x + y; break;
            case '-': r = x - y; break;
            case '*': if (typeof x === 'string') return x.repeat(y); r = x * y; break;
            case '/': if (y === 0) throw E('ZeroDivisionError', 'division by zero'); r = x / y; break;
            case '//': r = Math.floor(x / y); return r;
            case '%': r = ((x % y) + y) % y; break;
            case '**': r = x ** y; break;
            case '&': return x & y;
            case '|': return x | y;
          }
          return fl ? new PyFloat(r) : r;
        }
        case 'cmp': {
          const xs = n.xs.map((x) => this.evalNode(x));
          if (xs.some((x) => x instanceof Col)) {
            if (n.ops.length > 1) throw E('PySparkValueError', "[CANNOT_CONVERT_COLUMN_INTO_BOOL] Cannot convert column into bool: please use '&' for 'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.");
            const op = { '==': '=', '!=': '<>' }[n.ops[0]] || n.ops[0];
            if (op === 'in' || op === 'not in' || op === 'is' || op === 'is not') throw E('PySparkValueError', `Use .isin(...) or .isNull() on a Column instead of Python '${op}'.`);
            return new Col({ t: 'bin', op, a: valueCol(xs[0]).ast, b: valueCol(xs[1]).ast });
          }
          for (let k = 0; k < n.ops.length; k++) {
            const a = num(xs[k]), b = num(xs[k + 1]), op = n.ops[k];
            let ok;
            if (op === '==') ok = a === b; else if (op === '!=') ok = a !== b; else if (op === '<') ok = a < b; else if (op === '>') ok = a > b;
            else if (op === '<=') ok = a <= b; else if (op === '>=') ok = a >= b; else if (op === 'is') ok = a === b; else if (op === 'is not') ok = a !== b;
            else if (op === 'in' || op === 'not in') { const has = Array.isArray(b) ? b.map(num).includes(a) : typeof b === 'string' ? b.includes(a) : b && typeof b === 'object' ? a in b : false; ok = op === 'in' ? has : !has; }
            if (!ok) return false;
          }
          return true;
        }
        case 'bool': {
          const a = this.evalNode(n.a);
          if (a instanceof Col) throw E('PySparkValueError', "[CANNOT_CONVERT_COLUMN_INTO_BOOL] Cannot convert column into bool: please use '&' for 'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.");
          const truthy = (v) => !(v === null || v === false || num(v) === 0 || v === '' || (Array.isArray(v) && !v.length));
          if (n.op === 'and') return truthy(a) ? this.evalNode(n.b) : a;
          return truthy(a) ? a : this.evalNode(n.b);
        }
        case 'not': {
          const v = this.evalNode(n.x);
          if (v instanceof Col) throw E('PySparkValueError', "[CANNOT_CONVERT_COLUMN_INTO_BOOL] Cannot convert column into bool: please use '&' for 'and', '|' for 'or', '~' for 'not' when building DataFrame boolean expressions.");
          return !(v === null || v === false || num(v) === 0 || v === '');
        }
      }
      throw E('SyntaxError', 'invalid syntax');
    }
    fstr(src) {
      let out = '', i = 0;
      while (i < src.length) {
        if (src[i] === '{' && src[i + 1] === '{') { out += '{'; i += 2; continue; }
        if (src[i] === '}' && src[i + 1] === '}') { out += '}'; i += 2; continue; }
        if (src[i] === '{') {
          let j = i + 1, depth = 1;
          while (j < src.length && depth) { if (src[j] === '{') depth++; else if (src[j] === '}') depth--; if (depth) j++; }
          const inner = src.slice(i + 1, j);
          const m = /^(.*?)(?:!r)?(?::([^:]*))?$/.exec(inner);
          const p = new Parser(tokenize(m[1]));
          const v = this.evalNode(p.expr());
          out += /!r/.test(inner) ? pyRepr(v) : fmtSpec(v, m[2]);
          i = j + 1; continue;
        }
        out += src[i++];
      }
      return out;
    }
    /* ---------- cell execution ---------- */
    run(cell) {
      this.outputs = []; this.jobs = [];
      const t0 = Date.now();
      const firstLine = cell.split('\n')[0].trim();
      const magic = /^%(\w+)/.exec(firstLine);
      const body = magic ? cell.split('\n').slice(1).join('\n') : cell;
      let error = null, lang = magic ? magic[1].toLowerCase() : 'python';
      try {
        if (lang === 'sql') this.runSql(body);
        else if (lang === 'fs') this.runFs(firstLine.replace(/^%fs\s*/, '') || body.trim());
        else if (lang === 'md') this.emit({ type: 'md', text: body });
        else if (lang === 'python' || lang === 'py') this.runPython(body);
        else throw E('NotSupported', `%${lang} is not available in this practice notebook. Use Python, %sql, %fs or %md.`);
      } catch (e) {
        error = e instanceof S.PyErr ? { etype: e.pyType, message: e.message } : { etype: 'InternalError', message: String(e && e.message || e) };
        this.emit({ type: 'error', ...error });
        this.event({ type: 'error', ...error });
      }
      if (this.jobs.length) this.outputs.unshift({ type: 'jobs', jobs: this.jobs });
      return { outputs: this.outputs, error, lang, ms: Date.now() - t0 };
    }
    runSql(body) {
      const df = this.sql(body);
      if (df) {
        if (df.rows.length || df.schema.length) {
          this.action(df, 'display', () => null);
          this.emit({ type: 'table', schema: df.schema, rows: df.rows });
          this.env._sqldf = df;
        }
      } else this.emit({ type: 'stdout', text: 'OK' });
    }
    runFs(cmd) {
      const m = /^(ls|head)\s+(\S+)(?:\s+(\d+))?/.exec(cmd);
      if (!m) throw E('NotSupported', 'Use %fs ls <path> or %fs head <path>.');
      if (m[1] === 'ls') {
        const list = this.ls(m[2]);
        this.emit({ type: 'table', schema: ['path', 'name', 'size', 'modificationTime'].map((n) => ({ name: n, type: n === 'size' || n === 'modificationTime' ? 'bigint' : 'string' })), rows: list.map((f) => ({ ...f })) });
      } else this.emit({ type: 'text', text: this.head(m[2], m[3] ? Number(m[3]) : 1200) });
    }
    runPython(body) {
      const stmts = new Parser(tokenize(body)).statements();
      stmts.forEach((st, k) => {
        if (st.k === 'pass') return;
        if (st.k === 'import') { this.doImport(st.text); return; }
        if (st.k === 'assign') {
          const v = this.evalNode(st.value);
          this.env[st.name] = v;
          if (v instanceof DF) this.emit({ type: 'dfinfo', text: dfLine(st.name, v) });
          return;
        }
        const v = this.evalNode(st.e);
        if (k === stmts.length - 1 && v !== null && v !== undefined) {
          const isCall = st.e.k === 'call';
          if (!(isCall && v === null)) {
            this.outN++;
            this.emit({ type: 'out', text: (v instanceof DF ? 'Out[' + this.outN + ']: ' : 'Out[' + this.outN + ']: ') + pyRepr(v) });
          }
        }
      });
    }
  }

  root.PYSPARK = { Session, tokenize, Parser, printSchema, showTable, fmtCell, simpleType, DF };
})(typeof window !== 'undefined' ? window : globalThis);
