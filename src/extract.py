"""Extract: descarga intacta → data/raw/ + manifiesto acumulativo.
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

from .config import Config, HttpConfig, Source, load_config
from .paths import MANIFEST, RAW, ensure_dirs

RETRY_STATUS = {429, 500, 502, 503, 504}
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
    """Fallo de extracción: no se guarda nada como dato y el pipeline para."""


class HttpClient:
    """GET con cortesía (límite de peticiones/s) y reintentos con backoff."""

    def __init__(self, http: HttpConfig):
        self.session = requests.Session()
        self.session.headers["User-Agent"] = http.user_agent
        self.min_interval = 1.0 / http.max_requests_per_second
        self.max_retries = http.max_retries
        self.timeout = http.timeout_seconds
        self._last_request = 0.0

    def _throttle(self) -> None:
        wait = self._last_request + self.min_interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.monotonic()

    def get(self, url: str) -> tuple[int, bytes | None, int, str]:
        """Devuelve (http_status, contenido, intentos, nota).

        429 / 5xx / timeout / error de conexión → reintento con espera
        creciente. Cualquier otro código se devuelve tal cual (sin reintentar).
        """
        status, note = 0, ""
        for attempt in range(1, self.max_retries + 2):
            self._throttle()
            try:
                resp = self.session.get(url, timeout=self.timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                status, note = 0, f"{type(exc).__name__}: {exc}"
            else:
                if resp.status_code not in RETRY_STATUS:
                    return resp.status_code, resp.content, attempt, ""
                status, note = resp.status_code, f"HTTP {resp.status_code}"

            if attempt <= self.max_retries:
                wait = 2 ** (attempt - 1)
                print(
                    f"[extract]   {note}; reintento {attempt}/{self.max_retries} "
                    f"en {wait}s"
                )
                time.sleep(wait)
        return status, None, self.max_retries + 1, f"{note} (reintentos agotados)"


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
    tmp = dest.with_name(dest.name + ".part")
    tmp.write_bytes(content)
    os.replace(tmp, dest)


def _load_cached(dest: Path, source: Source) -> Any | None:
    if not dest.exists():
        return None
    try:
        return _parse_valid(dest.read_bytes(), source)
    except ValueError as exc:
        print(f"[extract]   {dest.name} en raw/ no es válido ({exc}); se re-descarga")
        return None


def _fetch(
    client: HttpClient,
    source: Source,
    url: str,
    dest: Path,
    force: bool,
    log: Logger,
) -> Any:
    """Una URL → un fichero de raw/. Reutiliza si ya está bien (idempotencia)."""
    if not force:
        cached = _load_cached(dest, source)
        if cached is not None:
            log(source, url, dest, action="reused", nbytes=dest.stat().st_size)
            return cached

    status, content, attempts, note = client.get(url)
    if status != 200 or content is None:
        log(source, url, dest, action="failed", status=status,
            attempts=attempts, note=note)
        raise ExtractError(f"{source.id}: {url} → HTTP {status} {note}".strip())

    try:
        payload = _parse_valid(content, source)
    except ValueError as exc:
        log(source, url, dest, action="rejected", status=status,
            attempts=attempts, nbytes=len(content), note=str(exc))
        raise ExtractError(f"{source.id}: {url} → {exc}") from exc

    _atomic_write(dest, content)
    log(source, url, dest, action="downloaded", status=status,
        attempts=attempts, nbytes=len(content))
    return payload


def _page_url(source: Source, page: int) -> str:
    base = source.resolve_url()
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}per_page={source.per_page}&page={page}"


def _extract_worldbank(
    client: HttpClient, source: Source, force: bool, log: Logger
) -> None:
    """Recorre todas las páginas y comprueba que lo guardado = total."""
    folder = RAW / source.id
    folder.mkdir(parents=True, exist_ok=True)

    def dest(page: int) -> Path:
        return folder / f"page_{page:04d}.json"

    first = _fetch(client, source, _page_url(source, 1), dest(1), force, log)
    meta = first[0]
    pages, total = int(meta["pages"]), int(meta["total"])
    if int(meta["per_page"]) != source.per_page:
        raise ExtractError(
            f"{source.id}: raw/ tiene páginas con per_page={meta['per_page']} "
            f"y sources.yaml pide {source.per_page}; re-descargad con --force"
        )

    records = len(first[1] or [])
    for page in range(2, pages + 1):
        payload = _fetch(client, source, _page_url(source, page), dest(page),
                         force, log)
        if int(payload[0]["total"]) != total:
            raise ExtractError(
                f"{source.id}: el total cambió entre páginas "
                f"({total} → {payload[0]['total']}); la API se actualizó, "
                f"re-descargad con --force"
            )
        records += len(payload[1] or [])

    # Páginas sobrantes de una descarga anterior (p. ej. con otro total)
    for stale in folder.glob("page_*.json"):
        if int(stale.stem.split("_")[1]) > pages:
            stale.unlink()
            print(f"[extract]   eliminada página sobrante {stale.name}")

    if records != total:
        raise ExtractError(
            f"{source.id}: guardados {records} registros pero la API declara "
            f"total={total}"
        )
    print(f"[extract]   {source.id}: {pages} páginas, {records} registros "
          f"= total {total} OK")


def _extract_simple(
    client: HttpClient, source: Source, cfg: Config, force: bool, log: Logger
) -> None:
    if source.url_template:  # modo P1: una petición por país foco
        for country in cfg.focus_countries:
            url = source.resolve_url(iso2=country.iso2, iso3=country.iso3)
            dest = RAW / f"{source.id}_{country.iso2}.{source.format}"
            _fetch(client, source, url, dest, force, log)
    else:
        dest = RAW / f"{source.id}.{source.format}"
        _fetch(client, source, source.resolve_url(), dest, force, log)


class Manifest:
    """manifest.csv acumulativo: se añaden filas, nunca se borra la historia."""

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
    client = HttpClient(cfg.http)
    print(f"[extract] run_id={run_id}" + (" (re-descarga forzada)" if force else ""))

    failures: list[str] = []
    for source in cfg.sources:
        print(f"[extract] {source.id} — {source.name}")
        try:
            if source.paginate == "worldbank":
                _extract_worldbank(client, source, force, manifest.log)
            else:
                _extract_simple(client, source, cfg, force, manifest.log)
        except ExtractError as exc:
            print(f"[extract]   ERROR {exc}")
            failures.append(str(exc))

    summary = ", ".join(f"{k}={v}" for k, v in sorted(manifest.counts.items()))
    print(f"[extract] resumen run {run_id}: {summary}")
    print(f"[extract] manifiesto → {MANIFEST}")
    if failures:
        raise ExtractError(
            f"{len(failures)} fuente(s) fallaron; nada inválido se guardó en raw/:\n  "
            + "\n  ".join(failures)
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
