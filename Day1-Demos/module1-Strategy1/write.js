/* write.js: Experience 7, the participant notebook with self-checking missions. */
(function () {
  'use strict';
  const { esc } = M1;
  const RAW = '/Volumes/dbw_payflow_lab/landing/raw';
  const CHEAT = [
    ['List files', `display(dbutils.fs.ls("${RAW}"))`],
    ['Peek at raw text', `print(dbutils.fs.head("${RAW}/payments.csv", 400))`],
    ['Read a CSV', `df = (spark.read\n      .option("header", True)\n      .option("inferSchema", True)\n      .csv("${RAW}/payments.csv"))`],
    ['Read JSON Lines', `merchants = spark.read.json("${RAW}/merchants.json")`],
    ['Read one JSON array', `customers = spark.read.option("multiLine", True).json("${RAW}/customers.json")`],
    ['Inspect', 'df.printSchema()\ndf.count()'],
    ['Look at rows', 'display(df)'],
    ['Filter', 'df.filter((df.status == "FAILED") & (df.amount > 1000)).count()'],
    ['Group and count', 'from pyspark.sql import functions as F\ndf.groupBy("bank_code").count().orderBy(F.desc("count")).show()'],
    ['Distinct values', 'df.select("status").distinct().show()'],
    ['Find nulls', 'df.filter(F.col("amount").isNull()).count()'],
    ['Profile a column', 'df.describe("amount", "processing_ms").show()'],
    ['SQL on a DataFrame', 'df.createOrReplaceTempView("payments")'],
    ['SQL cell', "%sql\nSELECT bank_code, COUNT(*) AS failures\nFROM payments\nWHERE status = 'FAILED'\nGROUP BY bank_code\nORDER BY failures DESC"],
  ];

  M1.reg('write', {
    n: 7, title: 'Write and run', sub: 'Your own notebook',
    init() {
      const flags = {};
      let nb;
      const isPay = (df) => df && df.meta && df.meta.source && df.meta.source.name === 'payments.csv';
      const ops = (df) => (df && df.meta ? df.meta.ops.join(' | ') : '');
      const onEvent = (e) => {
        if (e.type === 'ls' && e.path.startsWith('/Volumes/dbw_payflow_lab/landing')) m.complete('ls', '5 files: payments.csv, merchants.json, customers.json, refunds.csv, bank_response_codes.csv');
        if (e.type === 'head' && /payments\.csv$/.test(e.path)) m.complete('peek', 'Raw text: commas, empty values, no types');
        if (e.type === 'schema' && isPay(e.df)) {
          const amt = e.df.schema.find((f) => f.name === 'amount');
          if (amt && amt.type === 'string') flags.strSchema = true;
          if (amt && amt.type === 'double') flags.dblSchema = true;
          if (flags.strSchema && flags.dblSchema) m.complete('schema', 'amount: string without inferSchema, double with it');
        }
        if (e.type === 'read' && e.name === 'merchants.json') flags.merch = true;
        if (e.type === 'read' && e.name === 'customers.json' && e.df.rows.length === 300 && !e.df.meta.onlyCorrupt) flags.cust = true;
        if (flags.merch && flags.cust) m.complete('json', 'merchants: nested address struct · customers: 300 rows with multiLine');
        if (e.type === 'action' && isPay(e.df) && e.df.schema.some((f) => f.name === 'txn_id') && !/filter|groupBy|agg|sql/.test(ops(e.df))) m.complete('read', `${e.df.rows.length.toLocaleString('en-US')} rows read from payments.csv`);
        if (e.type === 'action' && isPay(e.df)) {
          const o = ops(e.df);
          if (/IS NULL/.test(o) && /amount/.test(o)) flags.nulls = (e.action === 'count' ? e.value : e.df.rows.length);
          if (/by txn_id/.test(o) && /count > 1|\(count > 1\)/.test(o)) flags.dups = (e.action === 'count' ? e.value : e.df.rows.length);
          if (/dropDuplicates/.test(o)) flags.dups = flags.dups || 'removed';
          if (flags.nulls != null && flags.dups != null) m.complete('quality', `Missing amounts: ${flags.nulls} · duplicate txn_ids: ${flags.dups}`);
          if (/FAILED/i.test(o) && /by bank_code/.test(o) && !/^sql|\| sql/.test(o) && e.df.schema.some((f) => f.name === 'bank_code')) {
            const cnt = e.df.schema.find((f) => f.name !== 'bank_code' && ['bigint', 'int'].includes(f.type));
            if (cnt) {
              const top = e.df.rows.slice().sort((a, b) => b[cnt.name] - a[cnt.name])[0];
              m.complete('answer', `Answer for the ops head: ${top.bank_code} with ${top[cnt.name]} failed payments`);
            }
          }
        }
        if (e.type === 'sql' && /group\s+by\s+bank_code/i.test(e.text) && /failed/i.test(e.text)) m.complete('sql', 'Same answer from a SQL query');
      };
      const m = M1.Missions(document.getElementById('nbMissions'), document.getElementById('nbScore'), 'write', [
        { id: 'ls', title: 'List what landed today', text: 'Show the files in the raw landing volume.', hint: 'Use <code>dbutils.fs.ls(path)</code> inside <code>display(...)</code>, or a <code>%fs ls</code> cell.', code: CHEAT[0][1] },
        { id: 'peek', title: 'Peek at the raw text', text: 'Look at the first few hundred bytes of payments.csv before Spark touches it.', hint: '<code>print(dbutils.fs.head(path, 400))</code>', code: CHEAT[1][1] },
        { id: 'read', title: 'Read payments.csv into a DataFrame', text: 'Use the header row for column names, then look at the rows.', hint: 'Without <code>header</code> the columns are called <code>_c0</code>, <code>_c1</code>… Then run <code>display(df)</code> or <code>df.count()</code>.', code: `df = spark.read.option("header", True).csv("${RAW}/payments.csv")\ndisplay(df)` },
        { id: 'schema', title: 'Compare two schemas', text: 'Print the schema without inferSchema, then with it. What type is amount each time?', hint: 'Read the file twice: once with only <code>header</code>, once with <code>.option("inferSchema", True)</code>. Call <code>.printSchema()</code> on each.', code: `raw = spark.read.option("header", True).csv("${RAW}/payments.csv")\nraw.printSchema()\ndf = spark.read.option("header", True).option("inferSchema", True).csv("${RAW}/payments.csv")\ndf.printSchema()` },
        { id: 'json', title: 'Read both JSON files', text: 'merchants.json has one object per line. customers.json is one big array. Get 300 customers.', hint: 'Try <code>spark.read.json(...)</code> on customers.json first and read the error. Then add <code>.option("multiLine", True)</code>.', code: `merchants = spark.read.json("${RAW}/merchants.json")\nmerchants.printSchema()\ncustomers = spark.read.option("multiLine", True).json("${RAW}/customers.json")\ncustomers.count()` },
        { id: 'quality', title: 'Find the data-quality problems', text: 'Count payments with no amount, and txn_ids that appear more than once.', hint: '<code>df.filter(F.col("amount").isNull()).count()</code> and <code>df.groupBy("txn_id").count().filter("count &gt; 1").count()</code>', code: 'from pyspark.sql import functions as F\nprint("Missing amount:", df.filter(F.col("amount").isNull()).count())\nprint("Duplicate txn_ids:", df.groupBy("txn_id").count().filter("count > 1").count())' },
        { id: 'answer', title: 'Answer the ops head (PySpark)', text: 'Which bank has the most FAILED payments today?', hint: 'Filter on status, group by bank_code, count, sort descending. Then look at the status values: are there other spellings of failed?', code: 'from pyspark.sql import functions as F\n(df.filter(df.status == "FAILED")\n   .groupBy("bank_code").count()\n   .orderBy(F.desc("count"))\n   .show())' },
        { id: 'sql', title: 'Get the same answer in SQL', text: 'Register the DataFrame as a view and write the query in a %sql cell.', hint: '<code>df.createOrReplaceTempView("payments")</code>, then a new cell starting with <code>%sql</code>.', code: [CHEAT[12][1], CHEAT[13][1]] },
      ], { insert: (code) => [].concat(code).forEach((c) => nb.insert(c)) });
      nb = new NB.Notebook(document.getElementById('nb'), {
        id: 'nb7', title: 'payflow_module1_practice', session: new PYSPARK.Session(PAYFLOW.files, onEvent),
        cells: ['%md\n### PayFlow · Module 1 practice\nGoal: **which bank is failing most today?** Work through the missions on the right. Use **Insert code** if you get stuck, but try typing it first.',
          `# Mission 1: what landed in the lake today?\ndisplay(dbutils.fs.ls("${RAW}"))`, ''],
      });
      // Render the markdown cell straight away so the notebook opens in a working state
      nb.cells[0].el.querySelector('.ed').hidden = true;
      nb.run(nb.cells[0]);
      nb.cells[0].el.addEventListener('dblclick', () => { nb.cells[0].el.querySelector('.ed').hidden = false; });
      document.getElementById('cheat').innerHTML = CHEAT.map(([t, c], i) => `<div style="margin-bottom:8px"><div class="row" style="justify-content:space-between"><b>${t}</b><button class="btn quiet" data-ins="${i}" style="font-size:.74rem;padding:2px 8px">Insert</button></div><code class="o-text" style="display:block;white-space:pre-wrap;overflow-wrap:anywhere;margin-top:3px">${esc(c)}</code></div>`).join('');
      document.querySelectorAll('[data-ins]').forEach((b) => b.addEventListener('click', () => nb.insert(CHEAT[+b.dataset.ins][1])));
      M1.tryCode = (code) => { M1.open('write'); setTimeout(() => nb.insert(code), 60); };
    },
  });
})();
