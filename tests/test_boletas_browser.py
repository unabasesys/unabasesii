"""Paginación simulada del SII con descargas locales y sin acceso a servicios externos."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from playwright.sync_api import sync_playwright

from app.scrapers import boleta
from app.services.csv_parser import parse_csv
from app.utils import pdf_cache


HTML = """<!DOCTYPE html><html><body>
<select name="cbmesinformemensual"><option value="12">Diciembre</option></select>
<select name="cbanoinformemensual"><option value="2026">2026</option></select>
<input type="button" onclick="validar_mensual_rec()" value="Consultar">
<div id="results"></div>
<script>
let planillas = 0, pagina = 1;
function validar_mensual_rec() {
    const inicio = (pagina-1)*100+1;
    let rows = '';
    for (let i = inicio; i <= Math.min(inicio+99, 859); i++) {
        rows += '<tr class="reporte"><td><a href="#" onclick="ObtenerBoletaPdf(' + i +
            ');return false">PDF</a></td><td>' + i +
            '</td><td>VIG</td><td>20/12/2026</td><td>12.345.678-k</td></tr>';
    }
    document.getElementById('results').innerHTML = '<p>Página ' + pagina + ' de 9</p>' +
        '<button onclick="exportar()">Planilla</button><table>' + rows + '</table>' +
        (pagina < 9 ? '<button onclick="pagina++;setTimeout(validar_mensual_rec, 50)">Página Siguiente</button>' : '');
}
function exportar() {
    planillas++;
    let xls = '<html><meta charset="utf-8"><table><tr><td>N°</td><td>Fecha</td>' +
        '<td>Estado</td><td>Rut</td><td>Brutos</td></tr>';
    for (const row of document.querySelectorAll('tr.reporte')) {
        xls += '<tr><td>' + row.cells[1].innerText + '</td><td>20/12/2026</td><td>VIG</td>' +
            '<td>12.345.678-k</td><td>2000</td></tr>';
    }
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([xls + '</table></html>'], {type:'application/vnd.ms-excel'}));
    a.download = 'test.xls';
    a.click();
}
function ObtenerBoletaPdf(i) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob(['test'], {type: 'application/pdf'}));
    a.download = i + '.pdf';
    a.click();
}
</script></body></html>"""


@unittest.skipUnless(os.getenv("SII_TEST_BROWSER") == "1", "Activar SII_TEST_BROWSER=1 para probar Chromium")
class BoletasBrowserTests(unittest.TestCase):
    def test_four_full_navigations_with_repeated_first_row(self):
        with sync_playwright() as pw:
            channel = os.getenv("SII_TEST_BROWSER_CHANNEL")
            browser = pw.chromium.launch(headless=True, **({"channel": channel} if channel else {}))
            try:
                page = browser.new_page()

                def render(route):
                    n = int(route.request.url.rsplit("/", 1)[1])
                    route.fulfill(content_type="text/html; charset=utf-8", body=f"""
                        <input type="hidden" name="pagina_actual" value="{n}">
                        <p>Página {n} de 4</p><button>Planilla</button>
                        <table><tr class="reporte"><td>PDF</td><td>1</td><td>VIG</td>
                        <td>01/12/2026</td><td>12345678-K</td></tr></table>
                        <button onclick="location.href='/{n + 1}'">Página Siguiente</button>""")

                page.route("https://boletas.test/**", render)
                page.goto("https://boletas.test/1")
                for n in range(1, 5):
                    self.assertEqual(boleta.obtener_info_paginacion_mensual(page), (n, 4))
                    self.assertEqual(boleta.ir_a_pagina_siguiente_mensual(page, 1, 10, timeout_ms=1500), n < 4)
            finally:
                browser.close()

    def test_static_first_row_and_requested_page_do_not_determine_progress(self):
        with sync_playwright() as pw:
            channel = os.getenv("SII_TEST_BROWSER_CHANNEL")
            browser = pw.chromium.launch(headless=True, **({"channel": channel} if channel else {}))
            try:
                page = browser.new_page()
                page.set_content("""<input name="pagina_solicitada" value="1">
                    <p id="info">Página 1 de 4</p><button>Planilla</button>
                    <table><tr class="reporte"><td></td><td>Folio</td><td>Estado</td><td>Fecha</td><td>Rut</td></tr>
                    <tr class="reporte"><td><a href="#ObtenerBoletaPdf">PDF</a></td>
                    <td id="folio">100</td><td>VIG</td><td>01/12/2026</td><td>12345678-K</td></tr></table>
                    <button onclick="document.querySelector('input').value='2';
                        setTimeout(() => {info.innerText='Página 2 de 4'; folio.innerText='101'}, 200)">
                        Página Siguiente</button>""")
                self.assertTrue(boleta.ir_a_pagina_siguiente_mensual(page, 1, 10, timeout_ms=1500))
                self.assertEqual(page.locator("#folio").inner_text(), "101")
                # El segundo click cambia solo el número solicitado, sin mover la tabla.
                page.locator("button").last.evaluate("b => b.onclick = () => document.querySelector('input').value='3'")
                with self.assertRaises(RuntimeError):
                    boleta.ir_a_pagina_siguiente_mensual(page, 1, 10, timeout_ms=400)
            finally:
                browser.close()

    def test_pdf_only_downloads_two_missing_documents_without_exporting_spreadsheets(self):
        with tempfile.TemporaryDirectory() as directory, sync_playwright() as pw, patch.object(
            pdf_cache, "PDF_CACHE_DIR", Path(directory)
        ):
            channel = os.getenv("SII_TEST_BROWSER_CHANNEL")
            browser = pw.chromium.launch(headless=True, **({"channel": channel} if channel else {}))
            try:
                page = browser.new_page(accept_downloads=True)
                page.set_content(HTML)
                cache = {f"boleta_{i}_VIG_12345678K.pdf" for i in range(1, 858)}
                pdf_cache.save_cache("demo", cache, boletas=True)
                session = Mock()
                session.post.return_value.status_code = 200
                root = Path(directory)
                result = boleta.abrir_mensual_y_descargar(
                    page, root / "test.xls", root / "test.csv", 1, 10, "2026-12-24", root,
                    session=session, hostname="demo", descargar_pdfs=True, solo_pdfs=True,
                )
                self.assertEqual(result.pdfs_descargados, 2)
                self.assertEqual(session.post.call_count, 2)
                self.assertEqual(page.evaluate("planillas"), 0)
                self.assertEqual(page.evaluate("pagina"), 9)
                self.assertFalse((root / "test.xls").exists())
                self.assertEqual(len(pdf_cache.load_cache("demo", boletas=True)), 859)

                page.close()
                page = browser.new_page(accept_downloads=True)
                page.set_content(HTML)
                boleta.abrir_mensual_y_descargar(
                    page, root / "test.xls", root / "test.csv", 1, 10, "2026-12-24", root,
                )
                docs = parse_csv(root / "test.csv", "boletas")
                self.assertEqual(page.evaluate("planillas"), 9)
                self.assertEqual([d["folio"] for d in docs], [str(i) for i in range(1, 860)])
                self.assertTrue(pdf_cache.all_boletas_cached("demo", docs))
            finally:
                browser.close()
