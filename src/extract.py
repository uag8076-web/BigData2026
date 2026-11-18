"""Extract: descarga intacta → data/raw/ + manifiesto acumulativo.

No transforma. Añadir una URL nueva = entrada en sources.yaml.

Práctica 2 (escala universo):
  - paginación completa (World Bank) y cuadre con el `total` de la API
  - solo se guarda como dato una respuesta HTTP 200 válida
  - reintentos con espera creciente (1s, 2s, 4s...) ante 429 / 5xx / timeout;
    un 404 (o cualquier otro 4xx) es definitivo y no se reintenta
  - idempotente: si raw/ ya tiene la respuesta buena, no se re-descarga
    (salvo re-descarga forzada explícita: --force)
  - manifiesto acumulativo: cada ejecución añade filas con su run_id
  - cortesía: como máximo 5 peticiones por segundo y User-Agent del equipo
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import requests

from .config import Config, Source, load_config
from .paths import MANIFEST, RAW, ensure_dirs

USER_AGENT = "UCJC-DSBD-BigData2026/2.0 (observatorio pais; repo uag8076-web/BigData2026)"
TIMEOUT = 60
MAX_REQUESTS_PER_SECOND = 5
MAX_RETRIES = 5  # esperas 1s, 2s, 4s, 8s, 16s

RETRY_STATUS = {429, 500, 502, 503, 504}  # transitorios: se reintentan
NO_RETRY_STATUS = {400, 401, 403, 404}  # definitivos: 404 no existe, no se insiste

MANIFEST_FIELDS = [
    "run_id",
    "timestamp_utc",
    "source_id",
    "url",
    "action",  # downloaded | reused | failed | rejected
    "http_status",
    "attempts",
    "bytes",
    "filename",
    "note",
]

Logger = Callable[..., None]


class ExtractError(RuntimeError):
    """La paginación no cuadra: el extract falla en vez de «aproximar»."""


# --- HTTP: cortesía, descarga y reintentos ----------------------------------

_last_request = 0.0


def _throttle() -> None:
    """Rate limit: nunca más de MAX_REQUESTS_PER_SECOND contra la API."""
    global _last_request
    wait = _last_request + 1.0 / MAX_REQUESTS_PER_SECOND - time.monotonic()
    if wait > 0:
        time.sleep(wait)
    _last_request = time.monotonic()


def _get(url: str) -> tuple[int, bytes]:
    _throttle()
    resp = requests.get(url, timeout=TIMEOUT, headers={"User-Agent": USER_AGENT})
    return resp.status_code, resp.content


def _download(
    url: str, dest: Path, validate: Callable[[bytes], Any] | None = None
) -> tuple[int, int]:
    """Un intento de descarga. Solo un HTTP 200 válido se escribe en raw/.

    Devuelve (http_status, bytes escritos). Con otro código no se escribe nada.
    `validate` lanza ValueError si un 200 no es un dato (p. ej. error en el JSON).
    """
    status, content = _get(url)
    if status != 200:
        return status, 0
    if validate is not None:
        validate(content)
    _atomic_write(dest, content)
    return status, len(content)


def _download_with_retries(
    url: str, dest: Path, validate: Callable[[bytes], Any] | None = None
) -> tuple[int, int, int, str]:
    """Devuelve (http_status, bytes, intentos, nota). No lanza por errores de red."""
    status, note = 0, ""
    for attempt in range(1, MAX_RETRIES + 2):
        try:
            status, nbytes = _download(url, dest, validate)
        except (requests.Timeout, requests.ConnectionError) as exc:
            status, note = 0, f"{type(exc).__name__}: {exc}"  # transitorio
        except requests.RequestException as exc:
            return 0, 0, attempt, f"{type(exc).__name__}: {exc}"
        else:
            if status == 200:
                return status, nbytes, attempt, ""
            if status == 404 or status in NO_RETRY_STATUS or status not in RETRY_STATUS:
                return status, 0, attempt, f"HTTP {status} (definitivo, sin reintento)"
            note = f"HTTP {status}"

        if attempt <= MAX_RETRIES:
            wait = 2 ** (attempt - 1)  # backoff exponencial
            print(f"[extract]   {note}; reintento {attempt}/{MAX_RETRIES} en {wait}s")
            time.sleep(wait)
    return status, 0, MAX_RETRIES + 1, f"{note} (reintentos agotados)"


# --- Validación y escritura ---------------------------------------------------

def _parse_valid(content: bytes, source: Source) -> Any:
    """Parsea y valida una respuesta. ValueError si no es un dato válido.

    Ojo: el World Bank responde HTTP 200 con un mensaje de error en el JSON
    cuando un indicador no existe o está archivado. Eso no es un dato.
    """
    if source.format != "json":
        if not content:
            raise ValueError("respuesta vacía")
        return content

    payload = json.loads(content)
    if source.paginate == "worldbank":
        if (
            isinstance(payload, list)
            and payload
            and isinstance(payload[0], dict)
            and "message" in payload[0]
        ):
            msgs = "; ".join(m.get("value", "") for m in payload[0]["message"])
            raise ValueError(f"World Bank devolvió error: {msgs}")
        if not (
            isinstance(payload, list)
            and len(payload) >= 2
            and isinstance(payload[0], dict)
            and "total" in payload[0]
        ):
            raise ValueError("respuesta World Bank sin metadatos de paginación")
    elif isinstance(payload, dict) and "error" in payload:
        raise ValueError(f"la API devolvió error: {payload['error']}")
    return payload


def _atomic_write(dest: Path, content: bytes) -> None:
    """Escribe en .part y renombra: un fichero a medias nunca parece bueno."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    tmp.write_bytes(content)
    os.replace(tmp, dest)


def _load_cached(dest: Path, source: Source) -> Any | None:
    """Idempotencia: si raw/ ya tiene el fichero y es válido, no se re-descarga."""
    if not dest.exists():
        return None
    try:
        return _parse_valid(dest.read_bytes(), source)
    except ValueError as exc:
        print(f"[extract]   {dest.name} en raw/ no es válido ({exc}); se re-descarga")
        return None


def _fetch(source: Source, url: str, dest: Path, force: bool, log: Logger) -> Any | None:
    """Una URL → un fichero de raw/. Devuelve el payload, o None si falló."""
    if not force:
        cached = _load_cached(dest, source)
        if cached is not None:
            log(source, url, dest, action="reused", nbytes=dest.stat().st_size)
            return cached

    try:
        status, nbytes, attempts, note = _download_with_retries(
            url, dest, validate=lambda content: _parse_valid(content, source)
        )
    except ValueError as exc:  # HTTP 200 pero no es un dato
        log(source, url, dest, action="rejected", status=200, note=str(exc))
        print(f"[extract]   RECHAZADO {url}: {exc}")
        return None

    if status != 200:
        log(source, url, dest, action="failed", status=status,
            attempts=attempts, note=note)
        print(f"[extract]   FALLO {url}: {note or f'HTTP {status}'}")
        return None

    log(source, url, dest, action="downloaded", status=status,
        attempts=attempts, nbytes=nbytes)
    return _parse_valid(dest.read_bytes(), source)


# --- Fuentes ------------------------------------------------------------------

def _page_url(source: Source, page: int) -> str:
    base = source.resolve_url()
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}per_page={source.per_page}&page={page}"


def _extract_worldbank(source: Source, force: bool, log: Logger) -> None:
    """Paginación: recorre todas las páginas y comprueba que lo guardado = total."""
    folder = RAW / source.id

    def dest(page: int) -> Path:
        return folder / f"page_{page:04d}.json"

    first = _fetch(source, _page_url(source, 1), dest(1), force, log)
    if first is None:
        raise ExtractError(f"{source.id}: no se pudo bajar la página 1")
    meta = first[0]
    pages, total = int(meta["pages"]), int(meta["total"])
    if int(meta["per_page"]) != source.per_page:
        raise ExtractError(
            f"{source.id}: raw/ tiene páginas con per_page={meta['per_page']} "
            f"y sources.yaml pide {source.per_page}; re-descargad con --force"
        )

    records = len(first[1] or [])
    for page in range(2, pages + 1):
        payload = _fetch(source, _page_url(source, page), dest(page), force, log)
        if payload is None:
            continue  # el cuadre de abajo lo convierte en error
        if int(payload[0]["total"]) != total:
            raise ExtractError(
                f"{source.id}: el total cambió entre páginas ({total} → "
                f"{payload[0]['total']}); la API se actualizó, re-descargad con --force"
            )
        records += len(payload[1] or [])

    # Páginas sobrantes de una descarga anterior (p. ej. con otro total)
    for stale in folder.glob("page_*.json"):
        if int(stale.stem.split("_")[1]) > pages:
            stale.unlink()
            print(f"[extract]   eliminada página sobrante {stale.name}")

    if records != total:
        raise ExtractError(
            f"{source.id}: guardados {records} registros pero la API declara total={total}"
        )
    print(f"[extract]   {source.id}: {pages} páginas, {records} registros = total {total} OK")


def _extract_simple(source: Source, cfg: Config, force: bool, log: Logger) -> None:
    if source.url_template:  # modo Práctica 1: una URL por país de la plantilla
        for iso2, iso3 in cfg.template_countries():
            url = source.resolve_url(iso2=iso2, iso3=iso3)
            dest = RAW / f"{source.id}_{iso2}.{source.format}"
            _fetch(source, url, dest, force, log)
    else:
        dest = RAW / f"{source.id}.{source.format}"
        _fetch(source, source.resolve_url(), dest, force, log)


# --- Manifiesto ---------------------------------------------------------------

class Manifest:
    """manifest.csv acumulativo: se añaden filas (append), nunca se borra la historia."""

    def __init__(self, path: Path, run_id: str):
        self.path = path
        self.run_id = run_id
        self.counts: dict[str, int] = {}
        self._prepare()

    def _prepare(self) -> None:
        if not self.path.exists() or self.path.stat().st_size == 0:
            self._write_header()
            return
        with self.path.open(encoding="utf-8", newline="") as f:
            header = next(csv.reader(f), [])
        if header != MANIFEST_FIELDS:
            # Manifiesto con otro formato (P1): se conserva aparte, no se borra
            legacy = self.path.with_name("manifest_legacy.csv")
            os.replace(self.path, legacy)
            print(f"[extract] manifiesto antiguo conservado en {legacy.name}")
            self._write_header()

    def _write_header(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("w", encoding="utf-8", newline="") as f:
            csv.DictWriter(f, fieldnames=MANIFEST_FIELDS).writeheader()

    def log(self, source: Source, url: str, dest: Path, *, action: str,
            status: int | str = "", attempts: int | str = "",
            nbytes: int | str = "", note: str = "") -> None:
        self.counts[action] = self.counts.get(action, 0) + 1
        row = {
            "run_id": self.run_id,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "source_id": source.id,
            "url": url,
            "action": action,
            "http_status": status,
            "attempts": attempts,
            "bytes": nbytes,
            "filename": dest.relative_to(RAW).as_posix(),
            "note": note,
        }
        # Se escribe fila a fila: si el proceso cae, lo hecho queda registrado
        with self.path.open("a", encoding="utf-8", newline="") as f:
            csv.DictWriter(f, fieldnames=MANIFEST_FIELDS).writerow(row)


def run_extract(cfg: Config | None = None, force: bool = False) -> Path:
    cfg = cfg or load_config()
    ensure_dirs()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    manifest = Manifest(MANIFEST, run_id)
    print(f"[extract] run_id={run_id}" + (" (re-descarga forzada)" if force else ""))

    errors: list[str] = []
    for source in cfg.sources:
        print(f"[extract] {source.id} — {source.name}")
        try:
            if source.paginate == "worldbank":
                _extract_worldbank(source, force, manifest.log)
            else:
                _extract_simple(source, cfg, force, manifest.log)
        except ExtractError as exc:
            print(f"[extract]   ERROR {exc}")
            errors.append(str(exc))

    summary = ", ".join(f"{k}={v}" for k, v in sorted(manifest.counts.items()))
    print(f"[extract] resumen run {run_id}: {summary}")
    print(f"[extract] manifiesto → {MANIFEST}")
    if manifest.counts.get("failed") or manifest.counts.get("rejected"):
        print("[extract] AVISO: hubo descargas fallidas o rechazadas (ver manifiesto)")
    if errors:
        raise ExtractError(
            f"{len(errors)} fuente(s) no cuadran con la API:\n  " + "\n  ".join(errors)
        )
    return MANIFEST


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Extract → data/raw/")
    parser.add_argument("--force", action="store_true",
                        help="Re-descarga forzada aunque raw/ ya tenga el fichero bueno")
    args = parser.parse_args(argv)
    run_extract(force=args.force)


if __name__ == "__main__":
    main()
