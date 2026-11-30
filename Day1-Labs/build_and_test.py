import json, os, sys, shutil, ast, traceback, io, contextlib, re
sys.path.insert(0, os.path.dirname(__file__))
from cells import NOTEBOOKS

OUT = "/Users/venkatesh/WorldBank-DataAnalytics/Day1-Labs/notebooks"

def to_ipynb(cells):
    nb_cells = []
    for kind, src in cells:
        if kind == "md":
            nb_cells.append({"cell_type": "markdown", "metadata": {}, "source": src.splitlines(True)})
        else:
            text = ("%sql\n" + src) if kind == "sql" else src
            nb_cells.append({"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [],
                             "source": text.splitlines(True)})
    return {"cells": nb_cells, "nbformat": 4, "nbformat_minor": 0,
            "metadata": {"application/vnd.databricks.v1+notebook": {"language": "python"},
                         "language_info": {"name": "python"}}}

def build():
    os.makedirs(OUT, exist_ok=True)
    for name, cells in NOTEBOOKS.items():
        for kind, src in cells:
            if kind == "py":
                ast.parse(src)
        with open(f"{OUT}/{name}.ipynb", "w") as f:
            json.dump(to_ipynb(cells), f, indent=1)
    print("built", len(NOTEBOOKS), "notebooks ->", OUT)

# ---------------- local test harness (open-source Spark, no Delta) ----------------
def test():
    from pyspark.sql import SparkSession
    base = "/private/tmp/claude-501/-Users-venkatesh-GenAI-Boeing/fc31b2a5-fb01-4445-95a6-1142786720a5/scratchpad/day1nb/local"
    shutil.rmtree(base, ignore_errors=True); os.makedirs(base)
    spark = (SparkSession.builder.master("local[2]").appName("day1test")
             .config("spark.sql.warehouse.dir", f"{base}/warehouse")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    vol = f"{base}/Volumes/dbw_payflow_lab/landing"

    class FS:
        def put(self, p, t, overwrite=False):
            os.makedirs(os.path.dirname(p), exist_ok=True); open(p, "w").write(t)
        def ls(self, p):
            class E:  # minimal FileInfo
                def __init__(s, path): s.path, s.size, s.name = path, os.path.getsize(path), os.path.basename(path)
            return [E(os.path.join(p, x)) for x in sorted(os.listdir(p))]
        def head(self, p, n=65536): return open(p).read()[:n]
        def rm(self, p, recurse=False):
            if not os.path.exists(p): raise FileNotFoundError(p)
            shutil.rmtree(p) if os.path.isdir(p) else os.remove(p)
        def mkdirs(self, p): os.makedirs(p, exist_ok=True)
    class DBU: fs = FS()

    def display(x):
        if hasattr(x, "show"): x.show(40, truncate=60)
        else: print(x)

    def localize(src):
        return src.replace("/Volumes/dbw_payflow_lab", f"{base}/Volumes/dbw_payflow_lab")

    g = {"spark": spark, "dbutils": DBU(), "display": display}
    report = []
    for name, cells in NOTEBOOKS.items():
        for i, (kind, src) in enumerate(cells):
            if kind == "md":
                continue
            src = localize(src)
            if kind == "py":
                src = src.replace('spark.sql(f"USE CATALOG {CATALOG}")', 'None')
                src = src.replace('RAW = f"{BASE}', 'RAW = f"{BASE}')
                src = src.replace('RAW = f"/Volumes/', f'RAW = f"{base}/Volumes/').replace('CHECKPOINTS = f"/Volumes/', f'CHECKPOINTS = f"{base}/Volumes/')
            buf = io.StringIO()
            try:
                with contextlib.redirect_stdout(buf):
                    if kind == "py":
                        exec(src, g)
                    else:
                        for stmt in [s.strip() for s in src.split(";") if s.strip()]:
                            if stmt.upper().startswith("CREATE VOLUME"):
                                os.makedirs(f"{vol}/{stmt.split('landing.')[1].split()[0]}", exist_ok=True); continue
                            spark.sql(stmt).show(40, truncate=60)
                status = "OK"
            except Exception as e:
                status = "ERR " + str(e).splitlines()[0][:200]
            report.append((name, i, kind, status, buf.getvalue()))
    spark.stop()
    return report

if __name__ == "__main__":
    build()
    if "--test" in sys.argv:
        rep = test()
        for name, i, kind, status, out in rep:
            print(f"--- {name} cell {i} [{kind}] {status}")
            if "-v" in sys.argv or not status.startswith("OK"):
                print(out[-2500:])
