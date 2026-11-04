"""Transform: data/raw/ → data/clean/ (Parquet tipado).
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import pandas as pd

from .config import Config, Source, load_config
from .paths import CLEAN, RAW, ensure_dirs

INDICATOR_COLUMNS = [
    "iso3",
    "indicator_id",
    "indicator_label",
    "year",
    "value",
    "unit",
    "source_id",
]
INDICATOR_KEY = ["iso3", "indicator_id", "year", "source_id"]
INDICATORS_DIR = CLEAN / "indicators"
# Salidas CSV de la Práctica 1 que ya no forman parte del contrato de clean/
LEGACY_CSV = ("countries.csv", "languages.csv", "indicators.csv",
              "custom_raw_index.csv")


class TransformError(RuntimeError):
    """El limpio no cumple el contrato: se para, no se escribe a medias."""


def _read_json(path: Path) -> Any:
    if not path.exists():
        raise TransformError(f"Falta {path} en raw/: ejecutad antes el extract")
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def _read_worldbank_pages(source: Source) -> list[dict]:
    """Une los registros de todas las páginas guardadas en raw/<id>/."""
    pages = sorted((RAW / source.id).glob("page_*.json"))
    if not pages:
        raise TransformError(
            f"Falta raw/{source.id}/page_*.json: ejecutad antes el extract"
        )
    records: list[dict] = []
    for page in pages:
        records.extend(_read_json(page)[1] or [])
    return records


@dataclass
class Universe:
    """Criterio de país: qué códigos de cada fuente son un país aceptado."""

    equivalences: dict[str, dict[str, str]]
    profile_iso3: set[str] = field(default_factory=set)  # canónicos del perfil
    iso2_to_iso3: dict[str, str] = field(default_factory=dict)
    accepted: set[str] = field(default_factory=set)
    wb_aggregates: set[str] = field(default_factory=set)
    excluded: list[dict] = field(default_factory=list)

    def resolve(self, source_id: str, code: str | None) -> str | None:
        """Código de una fuente → iso3 canónico (o None si no es del perfil)."""
        if not code:
            return None
        equiv = self.equivalences.get(source_id, {})
        if code in equiv:
            return equiv[code]
        if code in self.profile_iso3:
            return code
        return self.iso2_to_iso3.get(code)

    def wb_reason(self, code: str, iso3: str | None) -> str:
        """Motivo de exclusión de un código del World Bank."""
        if code in self.wb_aggregates:
            return "World Bank: agregado (region = Aggregates)"
        if iso3 is None:
            return "World Bank: no está en el perfil de países"
        return "World Bank: no aceptado por el criterio (territorio o dependencia)"

    def exclude(self, source_id: str, code: str, name: str, reason: str) -> None:
        self.excluded.append(
            {"source_id": source_id, "code": code, "name": name, "reason": reason}
        )

    def excluded_frame(self) -> pd.DataFrame:
        """Una fila por entidad y motivo, con las fuentes donde aparece."""
        df = pd.DataFrame(
            self.excluded, columns=["source_id", "code", "name", "reason"]
        ).drop_duplicates()
        if df.empty:
            return pd.DataFrame(columns=["code", "name", "reason", "sources"])
        # El mismo código puede llegar con nombres algo distintos según la fuente
        return (
            df.groupby(["code", "reason"], as_index=False)
            .agg(name=("name", "first"),
                 sources=("source_id", lambda s: ";".join(sorted(set(s)))))
            [["code", "name", "reason", "sources"]]
            .sort_values(["reason", "code"])
        )


@dataclass
class Context:
    cfg: Config
    universe: Universe


Transformer = Callable[[Source, Context], dict[str, pd.DataFrame]]


# --- 2 + 3 · Perfil: criterio de país, aplanado e idiomas ---------------------

def transform_countries_profile(source: Source, ctx: Context) -> dict[str, pd.DataFrame]:
    payload = _read_json(RAW / f"{source.id}.json")
    uni = ctx.universe
    crit = ctx.cfg.country_criteria
    equiv = ctx.cfg.code_equivalences.get(source.id, {})

    # Primero el mapa de códigos de TODO el perfil (también territorios),
    # para poder decir luego por qué se descarta cada entidad de otras fuentes.
    for item in payload:
        iso3 = equiv.get(item["cca3"], item["cca3"])
        uni.profile_iso3.add(iso3)
        if item.get("cca2"):
            uni.iso2_to_iso3[item["cca2"]] = iso3

    countries_rows, language_rows = [], []
    for item in payload:
        iso3 = equiv.get(item["cca3"], item["cca3"])
        name = item.get("name") or {}
        independent = item.get("independent")
        accepted = iso3 in crit.include_iso3 or (
            independent is True or not crit.require_independent
        )
        if not accepted:
            uni.exclude(
                source.id, iso3, name.get("common", ""),
                f"perfil: independent={independent} (territorio o dependencia)",
            )
            continue

        uni.accepted.add(iso3)
        countries_rows.append(
            {
                "iso3": iso3,
                "iso2": item.get("cca2"),
                "name_common": name.get("common"),
                "name_official": name.get("official"),
                "region": item.get("region"),
                "subregion": item.get("subregion"),
                "independent": independent,
            }
        )
        for code, lang_name in (item.get("languages") or {}).items():
            language_rows.append(
                {"iso3": iso3, "language_code": code, "language_name": lang_name}
            )

    return {
        "countries": pd.DataFrame(countries_rows),
        "languages": pd.DataFrame(
            language_rows, columns=["iso3", "language_code", "language_name"]
        ),
    }


def transform_worldbank_catalog(source: Source, ctx: Context) -> dict[str, pd.DataFrame]:
    """Catálogo WB: marca agregados y añade región WB y nivel de renta."""
    uni = ctx.universe
    rows = []
    for rec in _read_worldbank_pages(source):
        code, name = rec["id"], rec["name"]
        region = (rec.get("region") or {}).get("value", "").strip()
        if region == "Aggregates":
            uni.wb_aggregates.add(code)
            uni.exclude(source.id, code, name,
                        "World Bank: agregado (region = Aggregates)")
            continue
        iso3 = uni.resolve(source.id, code)
        if iso3 not in uni.accepted:
            uni.exclude(source.id, code, name, uni.wb_reason(code, iso3))
        else:
            rows.append(
                {
                    "iso3": iso3,
                    "wb_region": region,
                    "income_level": (rec.get("incomeLevel") or {}).get("value"),
                }
            )
    return {"_wb_catalog": pd.DataFrame(rows, columns=["iso3", "wb_region", "income_level"])}


# --- 3 · Indicadores al esquema común ---------------------------------------

def transform_worldbank_indicator(source: Source, ctx: Context) -> dict[str, pd.DataFrame]:
    uni = ctx.universe
    meta = source.meta or {}
    rows = []
    for rec in _read_worldbank_pages(source):
        country = rec.get("country") or {}
        code = rec.get("countryiso3code") or ""
        if not code:
            uni.exclude(source.id, country.get("id", ""), country.get("value", ""),
                        "World Bank: grupo de renta sin código ISO3")
            continue
        iso3 = uni.resolve(source.id, code)
        if iso3 not in uni.accepted:
            uni.exclude(source.id, code, country.get("value", ""),
                        uni.wb_reason(code, iso3))
            continue
        rows.append(
            {
                "iso3": iso3,
                "indicator_id": meta.get("indicator_id", source.id),
                "indicator_label": meta.get(
                    "indicator_label", (rec.get("indicator") or {}).get("value")
                ),
                "year": rec.get("date"),  # llega como texto: se tipa en el paso 4
                "value": rec.get("value"),  # None → nulo explícito, nunca 0
                "unit": meta.get("unit"),
                "source_id": source.id,
            }
        )
    return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}


def transform_eurostat_demo_pjan(source: Source, ctx: Context) -> dict[str, pd.DataFrame]:
    """JSON-stat de Eurostat (todos los geo, toda la serie) → esquema común."""
    uni = ctx.universe
    meta = source.meta or {}
    payload = _read_json(RAW / f"{source.id}.json")

    dims, sizes = payload["id"], payload["size"]
    # Posición de cada código dentro de su dimensión
    labels = {
        d: {pos: code for code, pos in payload["dimension"][d]["category"]["index"].items()}
        for d in dims
    }
    names = payload["dimension"]["geo"]["category"]["label"]
    # Paso (stride) de cada dimensión en el índice plano de JSON-stat
    strides, acc = {}, 1
    for d, size in zip(reversed(dims), reversed(sizes)):
        strides[d] = acc
        acc *= size

    geo_iso3: dict[str, str | None] = {}
    for code in labels["geo"].values():
        iso3 = uni.resolve(source.id, code)
        if iso3 is None:
            uni.exclude(source.id, code, names.get(code, ""),
                        "Eurostat: agregado o variante sin equivalencia de país")
        elif iso3 not in uni.accepted:
            uni.exclude(source.id, code, names.get(code, ""),
                        "Eurostat: no aceptado por el criterio de país")
            iso3 = None
        geo_iso3[code] = iso3

    rows = []
    for flat, value in (payload.get("value") or {}).items():
        flat = int(flat)
        pos = {d: (flat // strides[d]) % size for d, size in zip(dims, sizes)}
        iso3 = geo_iso3[labels["geo"][pos["geo"]]]
        if iso3 is None:
            continue
        rows.append(
            {
                "iso3": iso3,
                "indicator_id": meta.get("indicator_id", "demo_pjan"),
                "indicator_label": meta.get("indicator_label", payload.get("label")),
                "year": labels["time"][pos["time"]],
                "value": value,
                "unit": meta.get("unit", "persons"),
                "source_id": source.id,
            }
        )
    return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}


TRANSFORMERS: dict[str, Transformer] = {
    "countries_profile": transform_countries_profile,
    "worldbank_catalog": transform_worldbank_catalog,
    "worldbank_indicator": transform_worldbank_indicator,
    "eurostat_demo_pjan": transform_eurostat_demo_pjan,
}


# --- 4 · Tipar y validar ----------------------------------------------------

def _type_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df[INDICATOR_COLUMNS].copy()
    # errors="raise": un año que no sea número es un error, no un NaN silencioso
    df["year"] = pd.to_numeric(df["year"], errors="raise").astype("int64")
    df["value"] = pd.to_numeric(df["value"], errors="raise").astype("float64")
    for col in ("iso3", "indicator_id", "indicator_label", "unit", "source_id"):
        df[col] = df[col].astype("string")

    dup = df.duplicated(INDICATOR_KEY, keep=False)
    if dup.any():
        sample = df.loc[dup, INDICATOR_KEY].head(5).to_string(index=False)
        raise TransformError(
            f"Clave {INDICATOR_KEY} duplicada en {int(dup.sum())} filas:\n{sample}"
        )
    return df.sort_values(INDICATOR_KEY, ignore_index=True)


# --- 5 · Huérfanos por fuente e indicador -----------------------------------

def _orphans(countries: pd.DataFrame, indicators: pd.DataFrame,
             cfg: Config) -> pd.DataFrame:
    with_value = indicators[indicators["value"].notna()]
    have = set(zip(with_value["iso3"], with_value["source_id"], with_value["indicator_id"]))
    any_row = set(zip(indicators["iso3"], indicators["source_id"], indicators["indicator_id"]))

    rows = []
    for source in cfg.sources:
        if source.role != "indicator":
            continue
        ind_id = (source.meta or {}).get("indicator_id", source.id)
        for iso3 in sorted(countries["iso3"]):
            key = (iso3, source.id, ind_id)
            if key in have:
                continue
            rows.append(
                {
                    "iso3": iso3,
                    "source_id": source.id,
                    "indicator_id": ind_id,
                    "reason": "solo nulos" if key in any_row else "sin filas",
                }
            )
    return pd.DataFrame(rows, columns=["iso3", "source_id", "indicator_id", "reason"])


# --- Escritura de clean/ ------------------------------------------------------

def _write_clean(countries: pd.DataFrame, languages: pd.DataFrame,
                 indicators: pd.DataFrame, excluded: pd.DataFrame,
                 orphans: pd.DataFrame) -> None:
    for name in LEGACY_CSV:
        (CLEAN / name).unlink(missing_ok=True)

    countries.to_parquet(CLEAN / "countries.parquet", index=False)
    languages.to_parquet(CLEAN / "languages.parquet", index=False)

    # Hive por indicator_id: se borra el árbol anterior para no mezclar runs
    if INDICATORS_DIR.exists():
        shutil.rmtree(INDICATORS_DIR)
    indicators.to_parquet(INDICATORS_DIR, index=False, partition_cols=["indicator_id"])

    excluded.to_csv(CLEAN / "excluded_entities.csv", index=False)
    orphans.to_csv(CLEAN / "join_orphans.csv", index=False)


def run_transform(cfg: Config | None = None) -> dict[str, pd.DataFrame]:
    cfg = cfg or load_config()
    ensure_dirs()
    ctx = Context(cfg=cfg, universe=Universe(equivalences=cfg.code_equivalences))

    # El perfil define el universo: se procesa primero; luego catálogo e indicadores
    order = {"profile": 0, "catalog": 1}
    buckets: dict[str, list[pd.DataFrame]] = {}
    for source in sorted(cfg.sources, key=lambda s: order.get(s.role, 2)):
        name = source.transformer
        if name not in TRANSFORMERS:
            raise KeyError(
                f"Transformer '{name}' no registrado. Disponibles: {sorted(TRANSFORMERS)}"
            )
        print(f"[transform] {source.id} → {name}")
        for table, df in TRANSFORMERS[name](source, ctx).items():
            buckets.setdefault(table, []).append(df)

    if "countries" not in buckets:
        raise TransformError("Ninguna fuente con role: profile → no hay universo de países")

    countries = pd.concat(buckets["countries"], ignore_index=True)
    if "_wb_catalog" in buckets:
        countries = countries.merge(
            pd.concat(buckets["_wb_catalog"], ignore_index=True), on="iso3", how="left"
        )
    countries = countries.sort_values("iso3", ignore_index=True)
    if countries["iso3"].duplicated().any():
        raise TransformError("iso3 duplicado en countries: revisad code_equivalences")

    languages = pd.concat(buckets["languages"], ignore_index=True)
    indicators = _type_indicators(pd.concat(buckets.get("indicators", []), ignore_index=True))
    excluded = ctx.universe.excluded_frame()
    orphans = _orphans(countries, indicators, cfg)

    _write_clean(countries, languages, indicators, excluded, orphans)

    print(f"[transform] countries: {len(countries)} países aceptados → countries.parquet")
    print(f"[transform] languages: {len(languages)} filas → languages.parquet")
    print(f"[transform] indicators: {len(indicators)} filas "
          f"({int(indicators['value'].isna().sum())} con valor nulo) → indicators/")
    for ind_id, n in indicators.groupby("indicator_id").size().items():
        print(f"[transform]   indicator_id={ind_id}: {n} filas")
    print(f"[transform] excluidas: {len(excluded)} entidades → excluded_entities.csv")
    print(f"[transform] huérfanos (país × fuente sin dato): {len(orphans)} → join_orphans.csv")

    return {
        "countries": countries,
        "languages": languages,
        "indicators": indicators,
        "excluded_entities": excluded,
        "join_orphans": orphans,
    }


if __name__ == "__main__":
    run_transform()
