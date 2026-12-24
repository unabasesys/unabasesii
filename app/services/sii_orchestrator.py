"""Consultas SII. Una tarea compartida por petición idéntica en curso."""

import asyncio
import hashlib
import logging
import subprocess
import time
from typing import Any

from app.core.config import MAX_CONCURRENT_SESSIONS, SII_HEADLESS, TEMP_DIR
from app.core.execution_gate import SessionBusy
from app.models.schemas import SiiRequest
from app.services.csv_parser import parse_csv
from app.services.pdf_pipeline import schedule_pdfs
from app.services.scraper_process import run_scraper
from app.utils.files import build_job_dir
from app.utils.formatters import build_sii_response
from app.utils.pdf_cache import all_boletas_cached

logger = logging.getLogger(__name__)
_inflight: dict[bytes, asyncio.Task] = {}


def _download(tipo: str, request: SiiRequest, queued_at: float) -> tuple[list, bool]:
    rut, dv = request.rut, request.dv
    login = f"{rut}-{dv}"
    try:
        job = build_job_dir(TEMP_DIR, tipo, rut, dv, request.hostname)
        csv_path = job / f"registro_{tipo}.csv"
        params = dict(fecha=request.fecha, headless=SII_HEADLESS,
                      hostname=request.hostname, queued_at=queued_at)
        if tipo == "compras":
            run_scraper("compras_csv", login, rut_usuario=login, clave_usuario=request.clave,
                        ruta_csv=str(csv_path), **params)
        else:
            run_scraper("boletas_csv", login, rut=rut, dv=dv, clave=request.clave,
                        output_file=str(csv_path.with_suffix(".xls")), **params)
        # El subproceso ya cerró el archivo antes de salir.
        if not csv_path.is_file() or not csv_path.stat().st_size:
            raise ValueError(f"CSV de {tipo} no generado")
        return parse_csv(csv_path, tipo), True
    except SessionBusy:
        raise
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
        logger.error("[SII] Falló %s rut=%s error=%s", tipo, login, type(exc).__name__)
    except Exception:
        logger.exception("[SII] Error procesando %s rut=%s", tipo, login)
    return [], False


async def _download_compras(request: SiiRequest):
    return await asyncio.to_thread(_download, "compras", request, time.monotonic())


async def _download_boletas(request: SiiRequest):
    return await asyncio.to_thread(_download, "boletas", request, time.monotonic())


async def _process(request: SiiRequest) -> dict[str, Any]:
    start = time.monotonic()
    logger.info("[SII] Inicio rut=%s-%s fecha=%s", request.rut, request.dv, request.fecha)

    # Ambos usan el mismo login. No ocupar dos hilos para esperar el mismo RUT.
    compras, compras_ok = [], True
    boletas, boletas_ok = [], True
    if request.descargar_compras:
        compras, compras_ok = await _download_compras(request)
    if request.descargar_boletas:
        try:
            boletas, boletas_ok = await _download_boletas(request)
        except SessionBusy:
            if not (request.descargar_compras and compras_ok):
                raise
            boletas_ok = False  # preservar las compras ya obtenidas

    elapsed = time.monotonic() - start
    metadata = {
        "elapsed_s": round(elapsed, 2), "compras_ok": compras_ok, "boletas_ok": boletas_ok,
    }
    if request.hostname and request.descargar_boletas and boletas_ok and boletas:
        if await asyncio.to_thread(all_boletas_cached, request.hostname, boletas):
            metadata["pdf_pipeline"] = {"scheduled": False, "reason": "cached"}
        else:
            metadata["pdf_pipeline"] = schedule_pdfs(
                rut=request.rut, dv=request.dv, fecha=request.fecha, clave=request.clave,
                hostname=request.hostname, headless=True, run_compras_pdfs=False,
                run_boletas_pdfs=True,
            )
    logger.info("[SII] Fin rut=%s-%s compras=%d boletas=%d %s",
                request.rut, request.dv, len(compras), len(boletas), metadata)
    response = await asyncio.to_thread(build_sii_response, compras, boletas, metadata)
    if not (compras_ok and boletas_ok):
        response["status"] = "partial"
    return response


async def process_sii_request(request: SiiRequest) -> dict[str, Any]:
    # Incluye cliente, credenciales y filtros. No se reutilizan resultados terminados.
    key = hashlib.sha256(request.model_dump_json().encode()).digest()
    task = _inflight.get(key)
    if task is None or task.done():
        if len(_inflight) >= MAX_CONCURRENT_SESSIONS * 4:
            raise SessionBusy("Cola de consultas SII llena")
        task = asyncio.create_task(_process(request))
        _inflight[key] = task

        def cleanup(done: asyncio.Task) -> None:
            if _inflight.get(key) is done:
                del _inflight[key]
            if not done.cancelled():
                done.exception()  # observar el error incluso si todos se desconectaron

        task.add_done_callback(cleanup)
    else:
        logger.info("[SII] Compartiendo consulta en curso rut=%s-%s", request.rut, request.dv)
    return await asyncio.shield(task)
