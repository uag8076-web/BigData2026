from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import yaml

from .paths import SOURCES_YAML


@dataclass
class Source:
    id: str
    name: str
    format: str = "json"
    role: str = "indicator"
    transformer: str = "generic_passthrough"
    url: str | None = None
    url_template: str | None = None
    paginate: str | None = None  # "worldbank" → recorrer todas las páginas
    per_page: int = 1000
    meta: dict[str, Any] = field(default_factory=dict)

    def resolve_url(self, iso2: str = "", iso3: str = "") -> str:
        if self.url_template:
            return self.url_template.format(iso2=iso2, iso3=iso3)
        if self.url:
            return self.url
        raise ValueError(f"Fuente {self.id}: falta url o url_template")


@dataclass
class FocusCountry:
    iso2: str
    iso3: str


@dataclass
class CountryCriteria:
    """Criterio de país (sources.yaml → country_criteria).

    universe=False reproduce la Práctica 1 (solo focus_countries).
    universe=True acepta el perfil completo según require_independent,
    más los iso3 de include_iso3.
    """

    universe: bool = False
    require_independent: bool = True
    include_iso3: list[str] = field(default_factory=list)


@dataclass
class Config:
    sources: list[Source]
    focus_countries: list[FocusCountry]
    country_criteria: CountryCriteria = field(default_factory=CountryCriteria)
    # Equivalencias de código: source_id → {código en la fuente: iso3 canónico}
    code_equivalences: dict[str, dict[str, str]] = field(default_factory=dict)

    def template_countries(self) -> list[tuple[str, str]]:
        """(iso2, iso3) para las fuentes con url_template (modo Práctica 1)."""
        return [(c.iso2, c.iso3) for c in self.focus_countries]


def load_config(path=SOURCES_YAML) -> Config:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    sources = [Source(**s) for s in raw.get("sources", [])]
    focus = [FocusCountry(**c) for c in raw.get("focus_countries", [])]
    criteria = CountryCriteria(**(raw.get("country_criteria") or {}))
    equivalences = raw.get("code_equivalences") or {}
    return Config(
        sources=sources,
        focus_countries=focus,
        country_criteria=criteria,
        code_equivalences=equivalences,
    )
