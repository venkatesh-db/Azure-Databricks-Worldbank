import json, os, sys, shutil, ast, io, contextlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cells_day2 import NOTEBOOKS

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "notebooks")

def to_ipynb(cells):
    sql_nb = any(k == "sqlnb" for k, _ in cells)
    out = []
    for kind, src in cells:
        if kind == "md":
            text = ("%md\n" + src) if sql_nb else src
            out.append({"cell_type": "markdown" if not sql_nb else "code", "metadata": {}, "source": text.splitlines(True),
                        **({} if not sql_nb else {"execution_count": None, "outputs": []})})
        else:
            text = ("%sql\n" + src) if kind == "sql" else src
            out.append({"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": text.splitlines(True)})
    lang = "sql" if sql_nb else "python"
    return {"cells": out, "nbformat": 4, "nbformat_minor": 0,
            "metadata": {"application/vnd.databricks.v1+notebook": {"language": lang}, "language_info": {"name": lang}}}

def build():
    os.makedirs(OUT, exist_ok=True)
    for name, cells in NOTEBOOKS.items():
        for kind, src in cells:
            if kind == "py":
                ast.parse(src)
        with open(f"{OUT}/{name}.ipynb", "w") as f:
            json.dump(to_ipynb(cells), f, indent=1)
    print("built", len(NOTEBOOKS), "notebooks ->", OUT)

def test(names):
    from pyspark.sql import SparkSession
    base = "/private/tmp/claude-501/-Users-venkatesh-GenAI-Boeing/fc31b2a5-fb01-4445-95a6-1142786720a5/scratchpad/day2local"
    shutil.rmtree(base, ignore_errors=True); os.makedirs(base)
    spark = (SparkSession.builder.master("local[4]").config("spark.sql.warehouse.dir", f"{base}/wh")
             .config("spark.ui.enabled", "false").config("spark.driver.memory", "3g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    def display(x):
        x.show(30, truncate=70) if hasattr(x, "show") else print(x)
    g = {"spark": spark, "display": display}
    rep = []
    for name in names:
        for i, (kind, src) in enumerate(NOTEBOOKS[name]):
            if kind == "md":
                continue
            buf = io.StringIO()
            try:
                with contextlib.redirect_stdout(buf):
                    if kind == "py":
                        exec(src.replace('spark.sql(f"USE CATALOG {CATALOG}")', "None").replace("ROWS = 10_000_000", "ROWS = 200_000"), g)
                    else:
                        for st in [s.strip() for s in src.split(";") if s.strip() and not s.strip().startswith("--")]:
                            spark.sql(st).show(30, truncate=70)
                status = "OK"
            except Exception as e:
                status = "ERR " + str(e).splitlines()[0][:220]
            rep.append((name, i, kind, status, buf.getvalue()))
    spark.stop()
    return rep

if __name__ == "__main__":
    build()
    if len(sys.argv) > 1:
        for name, i, kind, status, out in test(sys.argv[1].split(",")):
            print(f"--- {name} cell {i} [{kind}] {status}")
            if "-v" in sys.argv:
                print(out[-3000:])
