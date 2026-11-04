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
class HttpConfig:
    user_agent: str = "UCJC-DSBD-observatorio/2.0"
    max_requests_per_second: float = 5
    max_retries: int = 5
    timeout_seconds: float = 60


@dataclass
class CountryCriteria:
    require_independent: bool = True
    include_iso3: list[str] = field(default_factory=list)


@dataclass
class Config:
    sources: list[Source]
    focus_countries: list[FocusCountry]
    http: HttpConfig = field(default_factory=HttpConfig)
    country_criteria: CountryCriteria = field(default_factory=CountryCriteria)
    # source_id → {código en la fuente: iso3 canónico}
    code_equivalences: dict[str, dict[str, str]] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)  # YAML completo


def load_config(path=SOURCES_YAML) -> Config:
    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    sources = [Source(**s) for s in raw.get("sources", [])]
    focus = [FocusCountry(**c) for c in raw.get("focus_countries", [])]
    http = HttpConfig(**(raw.get("http") or {}))
    criteria = CountryCriteria(**(raw.get("country_criteria") or {}))
    equivalences = raw.get("code_equivalences") or {}
    return Config(
        sources=sources,
        focus_countries=focus,
        http=http,
        country_criteria=criteria,
        code_equivalences=equivalences,
        raw=raw,
    )
