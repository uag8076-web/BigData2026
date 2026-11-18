"""Orquestación: raw → clean → serving → cards.

Uso (desde la raíz del repo):

    python -m src.pipeline
    python -m src.pipeline --skip-extract   # reusa data/raw/ (depuración)
    python -m src.pipeline --parquet        # además, Parquet en data/serving/
    python -m src.pipeline --force          # re-descarga aunque raw/ esté bien
"""

from __future__ import annotations

import argparse

from .build_cards import run_build_cards
from .extract import run_extract
from .load import run_load
from .transform import run_transform


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="ETL observatorio país")
    parser.add_argument(
        "--skip-extract",
        action="store_true",
        help="No descargar; transformar desde data/raw/ existente",
    )
    parser.add_argument(
        "--parquet",
        action="store_true",
        help="Además del SQLite, escribir Parquet en data/serving/",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-descarga forzada explícita (rompe la idempotencia a propósito)",
    )
    args = parser.parse_args(argv)

    if args.skip_extract:
        print("[pipeline] extract omitido (--skip-extract)")
    elif args.force:
        run_extract(force=True)
    else:
        run_extract()  # idempotente: reutiliza lo que ya está bien en raw/

    run_transform()
    run_load(write_parquet=args.parquet)
    run_build_cards()
    print("[pipeline] listo.")


if __name__ == "__main__":
    main()
