"""Genera fichas Markdown desde data/serving/ (nunca desde raw/).

Una ficha por cada fila de countries. Para cada indicador se toma el último
año con dato del país y se compara con la mediana de su región en el mismo
indicador y el mismo año (sin contar al propio país).
"""

from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pandas as pd

from .config import Source, load_config
from .paths import CARDS, SERVING, ensure_dirs

DB_PATH = SERVING / "observatorio.sqlite"


def _read_table(conn: sqlite3.Connection, name: str) -> pd.DataFrame:
    # Sin try/except: si falta una tabla, el error debe verse.
    return pd.read_sql_query(f"SELECT * FROM {name}", conn)


def _fmt(value) -> str:
    """Número legible: miles separados; sin decimales si es entero."""
    if pd.isna(value):
        return "sin dato"
    v = float(value)
    return f"{v:,.0f}" if v.is_integer() else f"{v:,.2f}"


class RegionalIndex:
    """Valores no nulos agrupados por (región, indicador, fuente, año)."""

    def __init__(self, countries: pd.DataFrame, indicators: pd.DataFrame):
        values = indicators[indicators["value"].notna()].merge(
            countries[["iso3", "region"]], on="iso3", how="inner"
        )
        values["year"] = values["year"].astype(int)
        self.groups = {
            key: grp[["iso3", "value"]]
            for key, grp in values.groupby(["region", "indicator_id", "source_id", "year"])
        }

    def peers(self, region, indicator_id, source_id, year, exclude_iso3) -> pd.DataFrame:
        grp = self.groups.get((region, indicator_id, source_id, int(year)))
        if grp is None:
            return pd.DataFrame(columns=["iso3", "value"])
        return grp[grp["iso3"] != exclude_iso3]


def _indicator_lines(c: pd.Series, inds: pd.DataFrame, index: RegionalIndex) -> tuple[str, str]:
    """(bloque de indicadores, bloque comparativo) de un país."""
    if inds.empty:
        return (
            "- (sin indicadores; posible huérfano del join)",
            "_Sin indicadores para comparar._",
        )

    ind_lines, comp_lines = [], []
    for (ind_id, source_id), serie in inds.groupby(["indicator_id", "source_id"], sort=True):
        label = serie["indicator_label"].iloc[0]
        unit = serie["unit"].iloc[0] or ""
        con_dato = serie[serie["value"].notna()]
        if con_dato.empty:
            ind_lines.append(
                f"- **{label}**: sin dato en ningún año ({len(serie)} años nulos) "
                f"_(fuente: {source_id})_"
            )
            comp_lines.append(f"- `{ind_id}`: el país no tiene dato; no hay comparación.")
            continue

        last = con_dato.sort_values("year").iloc[-1]
        year = int(last["year"])
        first_year = int(con_dato["year"].min())
        ind_lines.append(
            f"- **{label}** ({year}): {_fmt(last['value'])} {unit} "
            f"_(serie {first_year}–{year}, {len(con_dato)} años con dato; "
            f"fuente: {source_id})_"
        )

        peers = index.peers(c["region"], ind_id, source_id, year, c["iso3"])
        if peers.empty:
            comp_lines.append(
                f"- `{ind_id}` ({year}): ningún otro país de **{c['region']}** "
                f"tiene dato ese año; no se puede comparar."
            )
            continue
        median_v = float(peers["value"].median())
        own_v = float(last["value"])
        pos = "por encima" if own_v > median_v else "por debajo o igual"
        comp_lines.append(
            f"- `{ind_id}` ({year}): **{_fmt(own_v)}**, {pos} de la mediana de "
            f"**{c['region']}** en ese mismo año (**{_fmt(median_v)}**, "
            f"{len(peers)} países)."
        )
    return "\n".join(ind_lines), "\n".join(comp_lines)


def _sources_footer(sources: list[Source]) -> str:
    lines = []
    for s in sources:
        url = s.url or s.url_template or ""
        lines.append(f"- {s.name}: <{url.strip()}>")
    return "\n".join(lines)


def _card_markdown(iso3: str, countries: pd.DataFrame, languages: pd.DataFrame,
                   indicators: pd.DataFrame, index: RegionalIndex,
                   sources: list[Source]) -> str:
    c = countries[countries["iso3"] == iso3].iloc[0]
    langs = languages[languages["iso3"] == iso3]
    inds = indicators[indicators["iso3"] == iso3]

    lang_lines = (
        "\n".join(f"- `{r.language_code}`: {r.language_name}" for _, r in langs.iterrows())
        or "- (sin idiomas en clean/)"
    )
    ind_block, comparative = _indicator_lines(c, inds, index)

    return f"""# Ficha país — {c['name_common']} ({iso3})

- **Nombre oficial:** {c.get('name_official')}
- **ISO2 / ISO3:** {c.get('iso2')} / {iso3}
- **Región / subregión:** {c.get('region')} / {c.get('subregion')}

## Idiomas

{lang_lines}

## Indicadores

Último año con dato de cada serie.

{ind_block}

## Comparativo

País frente a la mediana de su región en el mismo indicador y el mismo año.

{comparative}

## Fuentes

{_sources_footer(sources)}

---
Generado automáticamente el {date.today().isoformat()} desde `data/serving/observatorio.sqlite`.
"""


def run_build_cards() -> list[Path]:
    ensure_dirs()
    if not DB_PATH.exists():
        raise FileNotFoundError(f"No existe {DB_PATH}. Ejecutad antes extract → transform → load.")

    conn = sqlite3.connect(DB_PATH)
    try:
        countries = _read_table(conn, "countries")
        if countries.empty:
            raise RuntimeError("Tabla countries vacía: revisad transform.")
        languages = _read_table(conn, "languages")
        indicators = _read_table(conn, "indicators")
    finally:
        conn.close()

    index = RegionalIndex(countries, indicators)
    sources = load_config().sources
    by_iso3 = {iso3: grp for iso3, grp in indicators.groupby("iso3")}
    empty = indicators.iloc[0:0]

    written: list[Path] = []
    for iso3 in countries["iso3"].tolist():
        md = _card_markdown(iso3, countries, languages, by_iso3.get(iso3, empty), index, sources)
        path = CARDS / f"{iso3}.md"
        path.write_text(md, encoding="utf-8")
        written.append(path)
    print(f"[cards] {len(written)} fichas → {CARDS}")
    return written


if __name__ == "__main__":
    run_build_cards()
