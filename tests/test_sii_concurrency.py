import asyncio
import io
import json
import subprocess
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException

from app.api.sii_router import get_sii_documents
from app.core import execution_gate as gate
from app.models.schemas import SiiRequest
from app.services import scraper_process, sii_orchestrator as service
from app.services.pdf_pipeline import _build_job_key, run_compras_pdfs_job


class GateTests(unittest.TestCase):
    def test_normalizes_rut_and_only_releases_after_last_exit(self):
        sessions = gate.SiiExecutionGate(2)
        sessions.acquire("foreground", "a", "12.345.678-k")
        sessions.acquire("foreground", "b", "12345678-K")
        sessions.release("b", "12345678-K", "foreground")
        with ThreadPoolExecutor() as pool:
            with self.assertRaises(gate.SessionBusy):
                pool.submit(sessions.acquire, "foreground", "c", "12345678K", .05).result(1)
        self.assertEqual(sessions.snapshot()["fg_waiting"], 0)
        sessions.release("a", "12345678-k", "foreground")
        self.assertEqual(sessions.snapshot()["active"], 0)

    @patch.object(gate, "BACKGROUND_GRACE_MS", 0)
    def test_blocked_foreground_does_not_block_other_ruts(self):
        sessions = gate.SiiExecutionGate(2)
        sessions.acquire("foreground", "a", "1-k")

        def run(priority, rut):
            sessions.acquire(priority, "job", rut, timeout_s=2)
            try:
                return sessions.snapshot()["active"]
            finally:
                sessions.release("job", rut, priority)

        with ThreadPoolExecutor(2) as pool:
            waiting = pool.submit(run, "foreground", "1-K")
            try:
                deadline = time.monotonic() + 1
                while not sessions.snapshot()["fg_waiting"] and time.monotonic() < deadline:
                    time.sleep(.005)
                self.assertEqual(sessions.snapshot()["fg_waiting"], 1)
                self.assertEqual(pool.submit(run, "background", "2-3").result(1), 2)
                self.assertFalse(waiting.done())
            finally:
                sessions.release("a", "1-k", "foreground")
            self.assertEqual(waiting.result(1), 1)

    def test_timeout_releases_login_and_password_is_not_in_command(self):
        sessions = gate.SiiExecutionGate(1)
        with patch.object(gate, "_GATE", sessions), patch.object(gate, "BACKGROUND_GRACE_MS", 0), patch.object(
            scraper_process.subprocess, "Popen"
        ) as launch:
            proc = launch.return_value.__enter__.return_value
            proc.communicate.side_effect = subprocess.TimeoutExpired("test", 2)
            with self.assertRaises(subprocess.TimeoutExpired):
                run_compras_pdfs_job("123", "k", "secret1", "2026-12-01", "demo",
                                  "456", "7", "secret2", True)
            self.assertEqual(sessions.snapshot()["active"], 0)
            self.assertNotIn("secret", str(launch.call_args))
            self.assertEqual(json.loads(proc.communicate.call_args.args[0])["clave_apoderado"], "secret2")
            self.assertEqual(proc.communicate.call_args.kwargs["timeout"], scraper_process.PDF_TIMEOUT_S)
            self.assertTrue(proc.send_signal.called or proc.kill.called)

    def test_pdf_queue_groups_monthly_boletas_only_for_same_company(self):
        params = dict(rut="12", dv="k", hostname="a", fecha="2026-12-03", run_compras_pdfs=False)
        key = _build_job_key(params)
        self.assertEqual(key, _build_job_key(dict(params, fecha="2026-12-04", rut_apoderado="3")))
        self.assertNotEqual(key, _build_job_key(dict(params, fecha="2026-11-03")))
        self.assertNotEqual(key, _build_job_key(dict(params, hostname="b")))


class ScraperDispatchTests(unittest.TestCase):
    def test_csv_parameters_reach_the_real_wrappers(self):
        request = SiiRequest(rut="12345678", dv="K", fecha="2026-12-03", clave="demo", hostname="test")
        # Recorrer el contrato JSON de ambos procesos sin conectarse al SII.
        with tempfile.TemporaryDirectory() as tmp, patch.object(service, "TEMP_DIR", Path(tmp)), patch(
            "app.scrapers.compras_csv._run_compras", autospec=True
        ) as compras, patch("app.scrapers.boletas_csv._run_boletas", autospec=True) as boletas, patch(
            "playwright.sync_api.sync_playwright"
        ), patch("app.core.logging.setup_logging"), patch.object(scraper_process.subprocess, "Popen") as launch:
            proc = launch.return_value.__enter__.return_value
            proc.returncode = 0

            def execute(payload, timeout):
                with patch.object(scraper_process.sys, "stdin") as stdin:
                    stdin.buffer = io.BytesIO(payload)
                    scraper_process._main(launch.call_args.args[0][-1])

            proc.communicate.side_effect = execute
            compras.side_effect = lambda **kw: Path(kw["ruta_csv"]).write_text(
                "Tipo Doc;RUT Proveedor;Folio\n33;12345678-K;42\n", encoding="utf-8")
            boletas.side_effect = lambda **kw: kw["out_path"].with_suffix(".csv").write_text(
                "Boletas\n\nN°,Rut,Estado\n43,12345678-K,VIG\n", encoding="utf-8")
            for tipo, folio in (("compras", "42"), ("boletas", "43")):
                with self.subTest(tipo=tipo):
                    docs, ok = service._download(tipo, request, time.monotonic())
                    self.assertTrue(ok)
                    self.assertEqual([doc["folio"] for doc in docs], [folio])
            self.assertEqual(compras.call_args.kwargs["clave_usuario"], request.clave)
            self.assertEqual(boletas.call_args.kwargs["clave"], request.clave)


class RequestTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.request = SiiRequest(rut="12345678", dv="K", fecha="2026-12-03", clave="demo", hostname="test")

    async def test_concurrent_identical_requests_share_download_and_enqueue_once(self):
        self.request.descargar_compras = False
        started, finish = asyncio.Event(), asyncio.Event()

        async def download(request):
            started.set()
            await finish.wait()
            return [{"folio": "33", "estado": "VIG", "rut_proveedor": "1-2"}], True

        with patch.object(service, "_download_boletas", side_effect=download) as scraper, patch.object(
            service, "schedule_pdfs", return_value={}
        ) as schedule, patch.object(service, "all_boletas_cached", return_value=False):
            first = asyncio.create_task(get_sii_documents(self.request))
            await asyncio.wait_for(started.wait(), 1)
            second = asyncio.create_task(get_sii_documents(self.request.model_copy()))
            await asyncio.sleep(0)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            finish.set()
            self.assertEqual((await second)["total"], 1)
            self.assertEqual(scraper.await_count, 1)
            schedule.assert_called_once()
            await get_sii_documents(self.request)
            self.assertEqual(scraper.await_count, 2)

    async def test_different_credentials_and_tenants_never_share_results(self):
        with patch.object(service, "_process", new_callable=AsyncMock) as process:
            await asyncio.gather(*(get_sii_documents(self.request.model_copy(update=fields))
                                   for fields in ({}, {"clave": "other"}, {"hostname": "other"})))
            self.assertEqual(process.await_count, 3)

    async def test_no_boletas_means_no_background_browser(self):
        self.request.descargar_boletas = False
        with patch.object(service, "_download_compras", return_value=([], True)), patch.object(
            service, "schedule_pdfs"
        ) as schedule:
            await get_sii_documents(self.request)
            schedule.assert_not_called()

    async def test_empty_month_skips_pdf_login(self):
        self.request.descargar_compras = False
        with patch.object(service, "_download_boletas", return_value=([], True)), patch.object(
            service, "schedule_pdfs"
        ) as schedule:
            await get_sii_documents(self.request)
            schedule.assert_not_called()

    async def test_preserve_compras_on_boletas_wait_timeout(self):
        with patch.object(service, "_download_compras", return_value=([{"folio": "1"}], True)), patch.object(
            service, "_download_boletas", side_effect=gate.SessionBusy("ocupado")
        ), patch.object(service, "schedule_pdfs") as schedule:
            response = await get_sii_documents(self.request)
            self.assertEqual(response["status"], "partial")
            self.assertEqual(response["total"], 1)
            self.assertFalse(response["metadata"]["boletas_ok"])
            schedule.assert_not_called()

    async def test_cached_pdfs_skip_browser_but_changed_status_enqueues(self):
        self.request.descargar_compras = False
        docs = [{"folio": "6", "estado": "VIG", "rut_proveedor": "12.345.678-k"}]
        with patch.object(service, "_download_boletas", return_value=(docs, True)), patch(
            "app.utils.pdf_cache.load_cache", return_value={"boleta_6_VIG_12345678K.pdf"}
        ), patch.object(service, "schedule_pdfs", return_value={}) as schedule:
            result = await get_sii_documents(self.request)
            self.assertEqual(result["metadata"]["pdf_pipeline"]["reason"], "cached")
            schedule.assert_not_called()
            docs[0]["estado"] = "ANUL"
            await get_sii_documents(self.request)
            schedule.assert_called_once()

    async def test_queue_timeout_returns_retryable_error(self):
        with patch.object(service, "_download_compras", side_effect=gate.SessionBusy("ocupado")):
            with self.assertRaises(HTTPException) as raised:
                await get_sii_documents(self.request)
            self.assertEqual(raised.exception.status_code, 503)
            self.assertIn("Retry-After", raised.exception.headers)
