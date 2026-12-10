"""Measurements used to justify the technical choices (report section 3).

B1  storage format : read raw CSV vs cleaned Parquet from S3 (DuckDB)
B2  engine         : same "pair bias" computation with DuckDB, pandas, Polars and PySpark (if installed)
B3  scale          : DuckDB vs pandas on the data replicated x1, x10, x100 (preview of the 100x question)

Each measure = median of REPEAT runs (wall clock, time.perf_counter). Results -> processed/benchmark.json
Usage: python src/benchmark.py [--no-spark]
"""
import json
import os
import platform
import statistics
import sys
import time

import pandas as pd

import config as C

REPEAT = int(os.environ.get("REPEAT", 5))


def timeit(fn, repeat=REPEAT):
    times = []
    for _ in range(repeat):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return round(statistics.median(times), 4)


BIAS_SQL = """
WITH e AS (SELECT from_country, to_country, points - avg(points) OVER
           (PARTITION BY edition, jt, to_country) AS excess FROM {t})
SELECT from_country, to_country, count(*) n, avg(excess) bias FROM e GROUP BY ALL HAVING count(*) >= 10
"""


def bias_pandas(df):
    df = df.assign(excess=df.points - df.groupby(["edition", "jt", "to_country"], observed=True).points.transform("mean"))
    g = df.groupby(["from_country", "to_country"], observed=True).excess.agg(["count", "mean"])
    return g[g["count"] >= 10]


def bias_polars(df):
    import polars as pl
    return (df.with_columns((pl.col("points") - pl.col("points").mean()
                             .over(["edition", "jt", "to_country"])).alias("excess"))
              .group_by(["from_country", "to_country"])
              .agg(pl.len().alias("n"), pl.col("excess").mean().alias("bias"))
              .filter(pl.col("n") >= 10))


def main():
    res = {"python": sys.version.split()[0], "machine": platform.machine(),
           "cpus": os.cpu_count(), "repeat": REPEAT, "data_root": C.DATA_ROOT}
    con = C.duckdb_connect()

    # B1 -----------------------------------------------------------------------------
    res["B1_read_seconds"] = {
        "duckdb_csv_raw": timeit(lambda: con.execute(
            f"SELECT count(*), sum(points) FROM read_csv('{C.RAW_VOTES}', nullstr='NA')").fetchall()),
        "duckdb_parquet_clean": timeit(lambda: con.execute(
            f"SELECT count(*), sum(points) FROM read_parquet('{C.CLEAN_VOTES}')").fetchall()),
    }
    print("B1", res["B1_read_seconds"], flush=True)

    # B2 -----------------------------------------------------------------------------
    con.execute(f"CREATE OR REPLACE TABLE v AS SELECT * FROM read_parquet('{C.CLEAN_VOTES}')")
    pdf = con.execute("SELECT * FROM v").df()
    import polars as pl
    pldf = pl.from_pandas(pdf)
    b2 = {
        "duckdb": timeit(lambda: con.execute(BIAS_SQL.format(t="v")).fetchall()),
        "pandas": timeit(lambda: bias_pandas(pdf)),
        "polars": timeit(lambda: bias_polars(pldf)),
    }
    if "--no-spark" not in sys.argv:
        try:
            from pyspark.sql import SparkSession
            t = time.perf_counter()
            spark = (SparkSession.builder.master("local[*]").appName("bench")
                     .config("spark.ui.enabled", "false").getOrCreate())
            b2["spark_session_startup"] = round(time.perf_counter() - t, 3)
            sdf = spark.createDataFrame(pdf).cache()
            sdf.count()
            sdf.createOrReplaceTempView("v")
            spark_sql = BIAS_SQL.replace("GROUP BY ALL", "GROUP BY from_country, to_country")
            b2["spark_local"] = timeit(lambda: spark.sql(spark_sql.format(t="v")).collect())
            spark.stop()
        except Exception as exc:  # pyspark absent or no Java
            b2["spark_local"] = f"not available: {type(exc).__name__}"
    res["B2_bias_compute_seconds"] = b2
    print("B2", b2, flush=True)

    # B3 -----------------------------------------------------------------------------
    # only the 5 needed columns, and text as pandas categories: x100 = 5.5M rows must fit in the 2 GB pod
    cols = ["edition", "jt", "from_country", "to_country", "points"]
    base = pdf[cols].astype({c: "category" for c in cols[:4]})
    base["edition"] = base["edition"].cat.codes.astype("int64")
    n_ed = int(base["edition"].max()) + 1
    b3 = {}
    for k in (1, 10, 100):
        con.execute(f"""CREATE OR REPLACE TABLE vk AS SELECT edition || '_' || r AS edition,
            jt, from_country, to_country, points FROM v, range({k}) t(r)""")
        rows = con.execute("SELECT count(*) FROM vk").fetchone()[0]
        d = {"rows": rows, "duckdb": timeit(lambda: con.execute(BIAS_SQL.format(t="vk")).fetchall(), 3)}
        # same data replicated k times in pandas: copy r gets edition ids shifted by r * n_ed
        big = pd.concat([base.assign(edition=base["edition"] + r * n_ed) for r in range(k)], ignore_index=True)
        d["pandas_memory_mb"] = round(float(big.memory_usage(deep=True).sum()) / 1e6, 1)
        d["pandas"] = timeit(lambda: bias_pandas(big), 3)
        del big
        b3[f"x{k}"] = d
        print("B3", k, d, flush=True)
    res["B3_scale_seconds"] = b3

    C.write_text(f"{C.PROCESSED}/benchmark.json", json.dumps(res, indent=2))
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
