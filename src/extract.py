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

from .config import Config, Source, load_config
from .paths import MANIFEST, RAW, ensure_dirs

USER_AGENT = "UCJC-DSBD-BigData2026/2.0 (observatorio pais; repo uag8076-web/BigData2026)"
TIMEOUT = 60
MAX_REQUESTS_PER_SECOND = 5
MAX_RETRIES = 5

RETRY_STATUS = {429, 500, 502, 503, 504}
NO_RETRY_STATUS = {400, 401, 403, 404}

MANIFEST_FIELDS = [
    "run_id",
    "timestamp_utc",
    "source_id",
    "url",
    "action",
    "http_status",
    "attempts",
    "bytes",
    "filename",
    "note",
]

Logger = Callable[..., None]


class ExtractError(RuntimeError):
    pass


_last_request = 0.0


def _throttle() -> None:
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
    status, note = 0, ""
    for attempt in range(1, MAX_RETRIES + 2):
        try:
            status, nbytes = _download(url, dest, validate)
        except (requests.Timeout, requests.ConnectionError) as exc:
            status, note = 0, f"{type(exc).__name__}: {exc}"
        except requests.RequestException as exc:
            return 0, 0, attempt, f"{type(exc).__name__}: {exc}"
        else:
            if status == 200:
                return status, nbytes, attempt, ""
            if status == 404 or status in NO_RETRY_STATUS or status not in RETRY_STATUS:
                return status, 0, attempt, f"HTTP {status} (definitivo, sin reintento)"
            note = f"HTTP {status}"

        if attempt <= MAX_RETRIES:
            wait = 2 ** (attempt - 1)
            print(f"[extract]   {note}; reintento {attempt}/{MAX_RETRIES} en {wait}s")
            time.sleep(wait)
    return status, 0, MAX_RETRIES + 1, f"{note} (reintentos agotados)"


def _parse_valid(content: bytes, source: Source) -> Any:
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
    dest.parent.mkdir(parents=True, exist_ok=True)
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


def _fetch(source: Source, url: str, dest: Path, force: bool, log: Logger) -> Any | None:
    if not force:
        cached = _load_cached(dest, source)
        if cached is not None:
            log(source, url, dest, action="reused", nbytes=dest.stat().st_size)
            return cached

    try:
        status, nbytes, attempts, note = _download_with_retries(
            url, dest, validate=lambda content: _parse_valid(content, source)
        )
    except ValueError as exc:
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


def _page_url(source: Source, page: int) -> str:
    base = source.resolve_url()
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}per_page={source.per_page}&page={page}"


def _extract_worldbank(source: Source, force: bool, log: Logger) -> None:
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
            continue
        if int(payload[0]["total"]) != total:
            raise ExtractError(
                f"{source.id}: el total cambió entre páginas ({total} → "
                f"{payload[0]['total']}); la API se actualizó, re-descargad con --force"
            )
        records += len(payload[1] or [])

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
    if source.url_template:
        for iso2, iso3 in cfg.template_countries():
            url = source.resolve_url(iso2=iso2, iso3=iso3)
            dest = RAW / f"{source.id}_{iso2}.{source.format}"
            _fetch(source, url, dest, force, log)
    else:
        dest = RAW / f"{source.id}.{source.format}"
        _fetch(source, source.resolve_url(), dest, force, log)


class Manifest:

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
