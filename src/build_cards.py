"""Genera fichas Markdown desde data/serving/ (nunca desde raw/)."""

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


def _comparative(c: pd.Series, inds: pd.DataFrame, countries: pd.DataFrame,
                 indicators: pd.DataFrame) -> str:
    """País frente a la mediana de su región (mismo indicador y mismo año)."""
    own_rows = inds[inds["value"].notna()]
    if own_rows.empty:
        return "_Sin indicadores para comparar._"

    own = own_rows.iloc[0]
    region = c["region"]
    # Vecinos: misma región, excluyendo al propio país
    peers = countries[
        (countries["region"] == region) & (countries["iso3"] != c["iso3"])
    ]["iso3"]
    peer_vals = indicators[
        indicators["iso3"].isin(peers)
        & (indicators["indicator_id"] == own["indicator_id"])
        & (indicators["year"].astype(str) == str(own["year"]))
        & indicators["value"].notna()
    ]["value"].astype(float)

    if peer_vals.empty:
        return (
            f"_Sin otros países de **{region}** en el conjunto de trabajo "
            f"con `{own['indicator_id']}` ({own['year']}): no se puede comparar._"
        )

    median_v = peer_vals.median()
    own_v = float(own["value"])
    pos = "por encima" if own_v > median_v else "por debajo o igual"
    return (
        f"En `{own['indicator_id']}` ({own['year']}), este país tiene "
        f"**{_fmt(own_v)} {own['unit'] or ''}**, {pos} de la mediana de "
        f"**{region}** (**{_fmt(median_v)}**, {len(peer_vals)} países: "
        f"{', '.join(sorted(indicators.loc[peer_vals.index, 'iso3']))})."
    )


def _sources_footer(sources: list[Source]) -> str:
    lines = []
    for s in sources:
        url = s.url or s.url_template
        lines.append(f"- {s.name}: <{url.strip()}>")
    return "\n".join(lines)


def _card_markdown(iso3: str, countries: pd.DataFrame, languages: pd.DataFrame,
                   indicators: pd.DataFrame, sources: list[Source]) -> str:
    c = countries[countries["iso3"] == iso3].iloc[0]
    langs = languages[languages["iso3"] == iso3]
    inds = indicators[indicators["iso3"] == iso3]

    lang_lines = (
        "\n".join(
            f"- `{r.language_code}`: {r.language_name}" for _, r in langs.iterrows()
        )
        or "- (sin idiomas en clean/)"
    )
    ind_lines = (
        "\n".join(
            f"- **{r.indicator_label}** ({r.year}): {_fmt(r.value)} {r.unit or ''} "
            f"_(fuente: {r.source_id})_"
            for _, r in inds.iterrows()
        )
        or "- (sin indicadores; posible huérfano del join)"
    )

    comparative = _comparative(c, inds, countries, indicators)

    return f"""# Ficha país — {c['name_common']} ({iso3})

- **Nombre oficial:** {c.get('name_official')}
- **ISO2 / ISO3:** {c.get('iso2')} / {iso3}
- **Región / subregión:** {c.get('region')} / {c.get('subregion')}

## Idiomas

{lang_lines}

## Indicadores

{ind_lines}

## Comparativo

{comparative}

## Fuentes

{_sources_footer(sources)}

---
Generado automáticamente el {date.today().isoformat()} desde `data/serving/observatorio.sqlite`.
"""


def run_build_cards() -> list[Path]:
    ensure_dirs()
    if not DB_PATH.exists():
        raise FileNotFoundError(
            f"No existe {DB_PATH}. Ejecutad antes extract → transform → load."
        )

    conn = sqlite3.connect(DB_PATH)
    try:
        countries = _read_table(conn, "countries")
        languages = _read_table(conn, "languages")
        indicators = _read_table(conn, "indicators")
    finally:
        conn.close()

    if countries.empty:
        raise RuntimeError("Tabla countries vacía: revisad transform.")

    sources = load_config().sources
    written: list[Path] = []
    for iso3 in countries["iso3"].tolist():
        md = _card_markdown(iso3, countries, languages, indicators, sources)
        path = CARDS / f"{iso3}.md"
        path.write_text(md, encoding="utf-8")
        written.append(path)
        print(f"[cards] {path}")
    return written


if __name__ == "__main__":
    run_build_cards()
