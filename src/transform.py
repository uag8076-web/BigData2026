"""Transform: data/raw/ → data/clean/ (Parquet tipado).

No descarga nada y no escribe el SQLite: solo convierte bruto en limpio.
Flujo (figura 2 del enunciado de la Práctica 2):

  1. Leer cada fuente desde raw/ (sin volver a la red)
  2. Criterio de país: aceptar / descartar entidades; equivalencias de códigos
     (en sources.yaml: country_criteria y code_equivalences)
  3. Dar forma: aplanar perfil · explotar idiomas · normalizar indicadores
  4. Tipar y validar: year entero, value real o nulo, clave única
  5. Huérfanos en join_orphans.csv por (iso3, source_id, indicator_id):
     país aceptado sin ningún dato en esa fuente e indicador

Sale (data/clean/):
  countries.parquet · languages.parquet · indicators/indicator_id=<id>/*.parquet
  excluded_entities.csv (source_id, source_code, name, reason) · join_orphans.csv
  (+ los CSV de la Práctica 1, para inspección rápida y compatibilidad)

Para una fuente nueva: implementad una función y registradla en TRANSFORMERS
con el mismo nombre que `transformer:` en sources.yaml.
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
EXCLUDED_COLUMNS = ["source_id", "source_code", "name", "reason"]
ORPHAN_COLUMNS = ["iso3", "source_id", "indicator_id", "reason"]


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
        raise TransformError(f"Falta raw/{source.id}/page_*.json: ejecutad antes el extract")
    records: list[dict] = []
    for page in pages:
        records.extend(_read_json(page)[1] or [])
    return records


# --- 2 · Criterio de país -----------------------------------------------------

@dataclass
class Universe:
    """Qué códigos de cada fuente son un país aceptado, y por qué se descarta el resto."""

    equivalences: dict[str, dict[str, str]] = field(default_factory=dict)
    profile_iso3: set[str] = field(default_factory=set)  # canónicos del perfil
    iso2_to_iso3: dict[str, str] = field(default_factory=dict)
    accepted: set[str] = field(default_factory=set)
    wb_aggregates: set[str] = field(default_factory=set)
    excluded: list[dict] = field(default_factory=list)

    @classmethod
    def for_config(cls, cfg: Config) -> "Universe":
        return cls(equivalences=cfg.code_equivalences or {})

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

    def exclude(self, source_id: str, source_code: str, name: str, reason: str) -> None:
        self.excluded.append(
            {"source_id": source_id, "source_code": source_code, "name": name, "reason": reason}
        )

    def excluded_frame(self) -> pd.DataFrame:
        """Una fila por (fuente, código): nada se descarta en silencio."""
        df = pd.DataFrame(self.excluded, columns=EXCLUDED_COLUMNS)
        return (
            df.drop_duplicates(["source_id", "source_code"])
            .sort_values(["reason", "source_code", "source_id"], ignore_index=True)
        )


Transformer = Callable[..., dict[str, pd.DataFrame]]


def _focus_iso3(cfg: Config) -> set[str]:
    return {iso3 for _iso2, iso3 in cfg.template_countries()}


# --- 2 + 3 · Perfil: criterio de país, aplanado e idiomas ---------------------

def transform_countries_profile(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    uni = uni or Universe.for_config(cfg)
    payload = _read_json(RAW / f"{source.id}.json")
    crit = cfg.country_criteria
    equiv = uni.equivalences.get(source.id, {})
    focus = _focus_iso3(cfg)

    # Mapa de códigos de TODO el perfil (también territorios), para poder decir
    # luego por qué se descarta cada entidad de las otras fuentes.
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
        if crit.universe:
            accepted = iso3 in crit.include_iso3 or (
                independent is True or not crit.require_independent
            )
            reason = f"perfil: independent={independent} (territorio o dependencia)"
        else:  # modo Práctica 1: solo los países del foco
            accepted = iso3 in focus
            reason = "perfil: fuera de focus_countries (modo Práctica 1)"
        if not accepted:
            uni.exclude(source.id, iso3, name.get("common", ""), reason)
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
            language_rows.append({"iso3": iso3, "language_code": code, "language_name": lang_name})

    countries = pd.DataFrame(
        countries_rows,
        columns=["iso3", "iso2", "name_common", "name_official", "region", "subregion",
                 "independent"],
    )
    countries["independent"] = countries["independent"].astype("boolean")
    return {
        "countries": countries,
        "languages": pd.DataFrame(language_rows, columns=["iso3", "language_code", "language_name"]),
    }


def transform_worldbank_catalog(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    """Catálogo WB: marca agregados y añade región WB y nivel de renta."""
    uni = uni or Universe.for_config(cfg)
    rows = []
    for rec in _read_worldbank_pages(source):
        code, name = rec["id"], rec["name"]
        region = (rec.get("region") or {}).get("value", "").strip()
        if region == "Aggregates":
            uni.wb_aggregates.add(code)
        iso3 = None if region == "Aggregates" else uni.resolve(source.id, code)
        if iso3 not in uni.accepted:
            uni.exclude(source.id, code, name, uni.wb_reason(code, iso3))
            continue
        rows.append(
            {
                "iso3": iso3,
                "wb_region": region,
                "income_level": (rec.get("incomeLevel") or {}).get("value"),
            }
        )
    return {"_wb_catalog": pd.DataFrame(rows, columns=["iso3", "wb_region", "income_level"])}


# --- 3 · Indicadores al esquema común ---------------------------------------

def _wb_row(source: Source, iso3: str, rec: dict) -> dict:
    meta = source.meta or {}
    return {
        "iso3": iso3,
        "indicator_id": meta.get("indicator_id", source.id),
        "indicator_label": meta.get("indicator_label", (rec.get("indicator") or {}).get("value")),
        "year": rec.get("date"),  # llega como texto: se tipa en el paso 4
        "value": rec.get("value"),  # None → nulo explícito, nunca 0
        "unit": meta.get("unit"),
        "source_id": source.id,
    }


def transform_worldbank_indicator(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    rows = []
    if source.url_template:
        # Modo Práctica 1: un fichero por país de la plantilla
        for iso2, iso3 in cfg.template_countries():
            path = RAW / f"{source.id}_{iso2}.json"
            if not path.exists():
                continue
            payload = _read_json(path)
            if not isinstance(payload, list) or len(payload) < 2 or not payload[1]:
                continue
            rows.extend(_wb_row(source, iso3, rec) for rec in payload[1] if rec is not None)
        return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}

    uni = uni or Universe.for_config(cfg)
    for rec in _read_worldbank_pages(source):
        country = rec.get("country") or {}
        code = rec.get("countryiso3code") or ""
        if not code:
            uni.exclude(source.id, country.get("id", ""), country.get("value", ""),
                        "World Bank: grupo de renta sin código ISO3")
            continue
        iso3 = None if code in uni.wb_aggregates else uni.resolve(source.id, code)
        if iso3 not in uni.accepted:
            uni.exclude(source.id, code, country.get("value", ""), uni.wb_reason(code, iso3))
            continue
        rows.append(_wb_row(source, iso3, rec))
    return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}


def transform_eurostat_demo_pjan(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    meta = source.meta or {}

    def row(iso3: str, year: Any, value: Any, label: Any) -> dict:
        return {
            "iso3": iso3,
            "indicator_id": meta.get("indicator_id", "demo_pjan"),
            "indicator_label": meta.get("indicator_label", label),
            "year": year,
            "value": value,
            "unit": meta.get("unit", "persons"),
            "source_id": source.id,
        }

    rows = []
    if source.url_template:
        # Modo Práctica 1: un fichero por país, una sola celda (año de meta)
        for iso2, iso3 in cfg.template_countries():
            path = RAW / f"{source.id}_{iso2}.json"
            if not path.exists():
                continue
            payload = _read_json(path)
            values = payload.get("value") or {}
            if not values:
                continue  # país fuera de cobertura: se ve en los huérfanos
            rows.append(row(iso3, meta.get("time"), next(iter(values.values())),
                            payload.get("label")))
        return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}

    # Universo: JSON-stat con todos los geo y toda la serie
    uni = uni or Universe.for_config(cfg)
    payload = _read_json(RAW / f"{source.id}.json")
    dims, sizes = payload["id"], payload["size"]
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

    for flat, value in (payload.get("value") or {}).items():
        flat = int(flat)
        pos = {d: (flat // strides[d]) % size for d, size in zip(dims, sizes)}
        iso3 = geo_iso3[labels["geo"][pos["geo"]]]
        if iso3 is not None:
            rows.append(row(iso3, labels["time"][pos["time"]], value, payload.get("label")))
    return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}


def transform_owid_life_expectancy(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    """OWID (CSV, ya trae ISO3). Inactivo en sources.yaml; se conserva de la P1."""
    df = pd.read_csv(RAW / f"{source.id}.csv")
    meta = source.meta or {}
    code_col = "Code" if "Code" in df.columns else "code"
    year_col = "Year" if "Year" in df.columns else "year"
    value_col = "Life expectancy" if "Life expectancy" in df.columns else df.columns[-1]
    wanted = uni.accepted if uni and uni.accepted else _focus_iso3(cfg)
    sub = df[df[code_col].isin(wanted)]
    only_year = meta.get("year")  # P1 recortaba a un año; sin él, serie completa
    if only_year is not None:
        sub = sub[sub[year_col].astype(str) == str(only_year)]
    rows = [
        {
            "iso3": r[code_col],
            "indicator_id": meta.get("indicator_id", "life_expectancy"),
            "indicator_label": meta.get("indicator_label", value_col),
            "year": r[year_col],
            "value": r[value_col],
            "unit": meta.get("unit", "years"),
            "source_id": source.id,
        }
        for _, r in sub.iterrows()
    ]
    return {"indicators": pd.DataFrame(rows, columns=INDICATOR_COLUMNS)}


def transform_generic_passthrough(
    source: Source, cfg: Config, uni: Universe | None = None
) -> dict[str, pd.DataFrame]:
    """Plantilla: indexa los ficheros crudos de la fuente para adaptarla después."""
    rows = [
        {
            "source_id": source.id,
            "filename": path.name,
            "bytes": path.stat().st_size,
            "note": "Reemplazad este transformer por uno específico",
        }
        for path in sorted(RAW.glob(f"{source.id}*"))
    ]
    return {"custom_raw_index": pd.DataFrame(rows)}


TRANSFORMERS: dict[str, Transformer] = {
    "countries_profile": transform_countries_profile,
    "worldbank_catalog": transform_worldbank_catalog,
    "worldbank_indicator": transform_worldbank_indicator,
    "eurostat_demo_pjan": transform_eurostat_demo_pjan,
    "owid_life_expectancy": transform_owid_life_expectancy,
    "generic_passthrough": transform_generic_passthrough,
}
# Los que producen filas de indicators (y, por tanto, pueden dejar huérfanos)
INDICATOR_TRANSFORMERS = {
    "worldbank_indicator",
    "eurostat_demo_pjan",
    "owid_life_expectancy",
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

def _orphans(countries: pd.DataFrame, indicators: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    with_value = indicators[indicators["value"].notna()]
    have = set(zip(with_value["iso3"], with_value["source_id"], with_value["indicator_id"]))
    any_row = set(zip(indicators["iso3"], indicators["source_id"], indicators["indicator_id"]))

    rows = []
    for source in cfg.sources:
        if source.transformer not in INDICATOR_TRANSFORMERS:
            continue
        ind_id = (source.meta or {}).get("indicator_id", source.id)
        for iso3 in sorted(countries["iso3"]):
            key = (iso3, source.id, ind_id)
            if key not in have:
                rows.append(
                    {
                        "iso3": iso3,
                        "source_id": source.id,
                        "indicator_id": ind_id,
                        "reason": "solo nulos" if key in any_row else "sin filas",
                    }
                )
    return pd.DataFrame(rows, columns=ORPHAN_COLUMNS)


# --- Escritura de clean/ ------------------------------------------------------

def _write_clean(tables: dict[str, pd.DataFrame]) -> None:
    clean = CLEAN  # se lee aquí para respetar el CLEAN vigente (tests: sandbox)
    tables["countries"].to_parquet(clean / "countries.parquet", index=False)
    tables["languages"].to_parquet(clean / "languages.parquet", index=False)

    # Hive por indicator_id: se borra el árbol anterior para no mezclar runs
    indicators_dir = clean / "indicators"
    if indicators_dir.exists():
        shutil.rmtree(indicators_dir)
    if tables["indicators"].empty:
        indicators_dir.mkdir(parents=True)
    else:
        tables["indicators"].to_parquet(
            indicators_dir, index=False, partition_cols=["indicator_id"]
        )

    tables["excluded_entities"].to_csv(clean / "excluded_entities.csv", index=False)
    tables["join_orphans"].to_csv(clean / "join_orphans.csv", index=False)

    # CSV de la Práctica 1: copia legible del limpio (el contrato es el Parquet)
    for name in ("countries", "languages", "indicators"):
        tables[name].to_csv(clean / f"{name}.csv", index=False)
    for name, df in tables.items():
        if name.startswith("custom_"):
            df.to_csv(clean / f"{name}.csv", index=False)


def run_transform(cfg: Config | None = None) -> dict[str, pd.DataFrame]:
    cfg = cfg or load_config()
    ensure_dirs()
    uni = Universe.for_config(cfg)

    # El perfil define el universo: se procesa primero; luego catálogo e indicadores
    order = {"countries_profile": 0, "worldbank_catalog": 1}
    buckets: dict[str, list[pd.DataFrame]] = {}
    for source in sorted(cfg.sources, key=lambda s: order.get(s.transformer, 2)):
        name = source.transformer
        if name not in TRANSFORMERS:
            raise KeyError(
                f"Transformer '{name}' no registrado. Disponibles: {sorted(TRANSFORMERS)}"
            )
        print(f"[transform] {source.id} → {name}")
        for table, df in TRANSFORMERS[name](source, cfg, uni).items():
            buckets.setdefault(table, []).append(df)

    if "countries" not in buckets:
        raise TransformError("Ninguna fuente de perfil → no hay universo de países")

    countries = pd.concat(buckets["countries"], ignore_index=True)
    if "_wb_catalog" in buckets:
        countries = countries.merge(
            pd.concat(buckets["_wb_catalog"], ignore_index=True), on="iso3", how="left"
        )
    countries = countries.sort_values("iso3", ignore_index=True)
    if countries["iso3"].duplicated().any():
        raise TransformError("iso3 duplicado en countries: revisad code_equivalences")

    parts = buckets.get("indicators") or [pd.DataFrame(columns=INDICATOR_COLUMNS)]
    indicators = _type_indicators(pd.concat(parts, ignore_index=True))

    tables = {
        "countries": countries,
        "languages": pd.concat(buckets["languages"], ignore_index=True),
        "indicators": indicators,
        "excluded_entities": uni.excluded_frame(),
        "join_orphans": _orphans(countries, indicators, cfg),
    }
    for name, parts in buckets.items():
        if name.startswith("custom_"):
            tables[name] = pd.concat(parts, ignore_index=True)
    _write_clean(tables)

    print(f"[transform] countries: {len(countries)} países aceptados → countries.parquet")
    print(f"[transform] languages: {len(tables['languages'])} filas → languages.parquet")
    print(f"[transform] indicators: {len(indicators)} filas "
          f"({int(indicators['value'].isna().sum())} con valor nulo) → indicators/")
    for ind_id, n in indicators.groupby("indicator_id").size().items():
        print(f"[transform]   indicator_id={ind_id}: {n} filas")
    print(f"[transform] excluidas: {len(tables['excluded_entities'])} (fuente, código) "
          f"→ excluded_entities.csv")
    print(f"[transform] huérfanos (país × fuente × indicador sin dato): "
          f"{len(tables['join_orphans'])} → join_orphans.csv")
    return tables


if __name__ == "__main__":
    run_transform()
