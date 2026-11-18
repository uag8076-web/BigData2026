"""Load: data/clean/ → data/serving/observatorio.sqlite (+ opcional Parquet).

Lee la zona limpia en Parquet (countries.parquet, languages.parquet y el
dataset Hive indicators/indicator_id=<id>/). Si una tabla solo existe en CSV
(Práctica 1), usa el CSV. No recalcula el criterio de país: copia el limpio.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from .paths import CLEAN, SERVING, ensure_dirs

DB_PATH = SERVING / "observatorio.sqlite"
TABLES = ("countries", "languages", "indicators", "join_orphans", "excluded_entities")


def _read_clean(name: str) -> pd.DataFrame | None:
    """Tabla limpia: Parquet si existe; si no, CSV; si no, None."""
    parquet_file = CLEAN / f"{name}.parquet"
    parquet_dir = CLEAN / name  # dataset Hive (indicators/indicator_id=…/)
    if parquet_file.is_file():
        return pd.read_parquet(parquet_file)
    if parquet_dir.is_dir() and any(parquet_dir.rglob("*.parquet")):
        df = pd.read_parquet(parquet_dir)
        # La columna de partición vuelve como categoría: a texto para SQLite
        for col in df.columns:
            if isinstance(df[col].dtype, pd.CategoricalDtype):
                df[col] = df[col].astype(str)
        return df
    csv_path = CLEAN / f"{name}.csv"
    if csv_path.is_file():
        return pd.read_csv(csv_path)
    return None


def run_load(write_parquet: bool = False) -> Path:
    ensure_dirs()
    if DB_PATH.exists():
        DB_PATH.unlink()

    conn = sqlite3.connect(DB_PATH)
    try:
        for name in TABLES:
            df = _read_clean(name)
            if df is None:
                print(f"[load] omitido (no está en clean/): {name}")
                continue
            df.to_sql(name, conn, index=False, if_exists="replace")
            print(f"[load] {name}: {len(df)} filas → sqlite")
            if write_parquet:
                pq = SERVING / f"{name}.parquet"
                try:
                    df.to_parquet(pq, index=False)
                    print(f"[load] {name} → {pq}")
                except ImportError:
                    print("[load] Parquet omitido: instalad pyarrow (pip install pyarrow)")
                    write_parquet = False
        if "indicators" in {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}:
            conn.execute(
                "CREATE INDEX IF NOT EXISTS ix_ind ON indicators (iso3, indicator_id, year)"
            )
    finally:
        conn.close()

    print(f"[load] base → {DB_PATH}")
    return DB_PATH


if __name__ == "__main__":
    run_load()
