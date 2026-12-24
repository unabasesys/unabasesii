"""Ejecuta cada navegador con un plazo máximo y sin credenciales en los argumentos."""

import json
import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from app.core.config import BASE_DIR, PDF_TIMEOUT_S, SCRAPER_TIMEOUT_S, SESSION_WAIT_S
from app.core.execution_gate import sii_serial_execution

logger = logging.getLogger(__name__)


def run_scraper(operation: str, login: str, *, queued_at: float | None = None, **params) -> None:
    background = operation.endswith("_pdf")
    timeout = PDF_TIMEOUT_S if background else SCRAPER_TIMEOUT_S
    wait = max(PDF_TIMEOUT_S, SESSION_WAIT_S) if background else SESSION_WAIT_S
    if queued_at is not None:
        wait -= time.monotonic() - queued_at

    with sii_serial_execution(operation, login, "background" if background else "foreground", wait):
        start = time.monotonic()
        command = [sys.executable, "-u", "-m", "app.services.scraper_process", operation]
        with subprocess.Popen(command, cwd=BASE_DIR, stdin=subprocess.PIPE,
                              start_new_session=os.name == "posix") as proc:
            try:
                proc.communicate(json.dumps(params).encode(), timeout=timeout)
            except subprocess.TimeoutExpired:
                logger.error("[SII] Timeout op=%s tras %ds", operation, timeout)
                if os.name == "posix":
                    # Dejar ejecutar el logout en finally antes de cerrar el grupo de Chromium.
                    proc.send_signal(signal.SIGINT)
                    try:
                        proc.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                else:
                    proc.kill()
                proc.wait()
                raise
            finally:
                logger.info("[SII] Fin op=%s rut=%s elapsed=%.1fs", operation, login, time.monotonic() - start)
            if proc.returncode:
                raise subprocess.CalledProcessError(proc.returncode, command)


def _main(operation: str) -> None:
    from playwright.sync_api import sync_playwright
    from app.core.logging import setup_logging

    setup_logging()
    params = json.load(sys.stdin.buffer)
    if operation == "compras_csv":
        from app.scrapers.compras_csv import run
    elif operation == "compras_pdf":
        from app.scrapers.compras_pdf import run
    elif operation in ("boletas_csv", "boletas_pdf"):
        from app.scrapers.boletas_csv import run
        params["output_file"] = Path(params["output_file"])
        params["solo_pdfs"] = operation == "boletas_pdf"
        params["descargar_pdfs"] = params["solo_pdfs"]
    else:
        raise ValueError("Operación SII desconocida")

    with sync_playwright() as playwright:
        run(playwright=playwright, **params)


if __name__ == "__main__":
    _main(sys.argv[1])
