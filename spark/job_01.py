from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
INDICATORS = ROOT / "data" / "clean" / "indicators"
SQLITE = ROOT / "data" / "serving" / "observatorio.sqlite"
OUTPUT = ROOT / "data" / "serving" / "spark" / "cobertura_decada"
EVENT_LOGS = ROOT / "logs" / "spark-events"

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def build_spark() -> SparkSession:
    EVENT_LOGS.mkdir(parents=True, exist_ok=True)
    return (
        SparkSession.builder
        .appName("job01")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", EVENT_LOGS.as_uri())
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def cobertura_rdd(df) -> dict[tuple[str, int], int]:
    pares = (
        df.select("indicator_id", "year", "value").rdd
        .filter(lambda r: r["value"] is not None)
        .map(lambda r: ((r["indicator_id"], (r["year"] // 10) * 10), 1))
    )
    return dict(pares.reduceByKey(lambda a, b: a + b).collect())


def cobertura_dataframe(df):
    return (
        df.filter(F.col("value").isNotNull())
        .withColumn("decada", (F.floor(F.col("year") / 10) * 10).cast("int"))
        .groupBy("indicator_id", "decada")
        .agg(
            F.count("*").alias("filas"),
            F.countDistinct("iso3").alias("paises"),
            F.min("year").alias("primer_anio"),
            F.max("year").alias("ultimo_anio"),
        )
        .orderBy("indicator_id", "decada")
    )


def cobertura_sql(spark: SparkSession, df):
    df.createOrReplaceTempView("indicators")
    return spark.sql(
        """
        SELECT indicator_id,
               CAST(FLOOR(year / 10) * 10 AS INT) AS decada,
               COUNT(*)                          AS filas,
               COUNT(DISTINCT iso3)              AS paises,
               MIN(year)                         AS primer_anio,
               MAX(year)                         AS ultimo_anio
        FROM indicators
        WHERE value IS NOT NULL
        GROUP BY indicator_id, CAST(FLOOR(year / 10) * 10 AS INT)
        ORDER BY indicator_id, decada
        """
    )


def cobertura_sqlite() -> dict[tuple[str, int], tuple[int, int, int, int]]:
    if not SQLITE.is_file():
        raise SystemExit(f"Falta {SQLITE}: ejecutad antes python -m src.pipeline")
    with sqlite3.connect(SQLITE) as conn:
        filas = conn.execute(
            """
            SELECT indicator_id, (year / 10) * 10 AS decada,
                   COUNT(*), COUNT(DISTINCT iso3), MIN(year), MAX(year)
            FROM indicators
            WHERE value IS NOT NULL
            GROUP BY indicator_id, decada
            """
        ).fetchall()
    return {(ind, int(dec)): tuple(int(x) for x in resto) for ind, dec, *resto in filas}


def _como_dict(sdf) -> dict[tuple[str, int], tuple[int, int, int, int]]:
    return {
        (r["indicator_id"], int(r["decada"])): (
            int(r["filas"]), int(r["paises"]), int(r["primer_anio"]), int(r["ultimo_anio"])
        )
        for r in sdf.collect()
    }


def _diferencias(nombre: str, a: dict, b: dict) -> list[str]:
    return [
        f"{nombre}: {clave} → {a.get(clave)} != {b.get(clave)}"
        for clave in sorted(set(a) | set(b))
        if a.get(clave) != b.get(clave)
    ]


def main() -> int:
    if not INDICATORS.is_dir():
        print(f"Falta {INDICATORS}: ejecutad antes python -m src.pipeline", file=sys.stderr)
        return 1

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"[job01] Spark {spark.version} · master={spark.sparkContext.master}")
    print(f"[job01] event log → {EVENT_LOGS} (app id {spark.sparkContext.applicationId})")
    try:
        df = spark.read.parquet(str(INDICATORS))
        print(f"[job01] particiones al leer: {df.rdd.getNumPartitions()}")
        df.printSchema()

        rdd = cobertura_rdd(df)
        dataframe = cobertura_dataframe(df)
        sql = cobertura_sql(spark, df)

        print("[job01] plan físico (versión DataFrame):")
        dataframe.explain(mode="formatted")

        df_dict = _como_dict(dataframe)
        sql_dict = _como_dict(sql)
        sqlite_dict = cobertura_sqlite()
        df_filas = {clave: valores[0] for clave, valores in df_dict.items()}

        errores = (
            _diferencias("RDD vs DataFrame", rdd, df_filas)
            + _diferencias("DataFrame vs SQL", df_dict, sql_dict)
            + _diferencias("DataFrame vs SQLite", df_dict, sqlite_dict)
        )

        dataframe.write.mode("overwrite").parquet(str(OUTPUT))
        print(f"[job01] cobertura → {OUTPUT} ({len(df_dict)} filas indicador × década)")
        dataframe.show(100, truncate=False)

        if errores:
            print("[job01] ERROR: las versiones no coinciden:", file=sys.stderr)
            for linea in errores[:20]:
                print(f"  {linea}", file=sys.stderr)
            return 1
        print(f"[job01] OK: RDD == DataFrame == SQL == SQLite "
              f"({len(df_dict)} claves, {sum(rdd.values())} filas con valor)")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
