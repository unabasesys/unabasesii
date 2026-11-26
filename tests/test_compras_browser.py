"""Prueba de navegación y descargas con un RCV simulado, sin credenciales SII."""

import json
import os
import tempfile
import unittest
from pathlib import Path

from playwright.sync_api import sync_playwright

from app.scrapers.exportador import descargar_compras_y_reclamados
from app.services.csv_parser import parse_csv
from app.utils.formatters import build_sii_response


HTML = """<!doctype html><html><meta charset="utf-8"><body>
<ul><li class="active"><a href="#" onclick="load('Registro', this);return false">Registro</a></li>
<li><a href="#" onclick="load('Reclamados', this);return false">Reclamados</a></li></ul>
<div style="display:none">Sin información</div>
<button style="display:none">Descargar Detalles</button>
<main id="summary"></main>
<script>
let section = 'Registro';
async function load(name, link) {
  document.querySelectorAll('li').forEach(el => el.className = '');
  link.parentElement.className = 'active';
  const main = document.getElementById('summary');
  main.innerHTML = '<p>No hay información de ' + name + '.</p>';
  const result = await fetch('/summary?section=' + name).then(r => r.json());
  section = name;
  // Reproduce el mensaje vacío transitorio del RCV durante su carga AJAX.
  if (result.empty) { return; }
  main.innerHTML = '';
  const button = document.createElement('button');
  button.textContent = 'Descargar Detalles';
  button.onclick = () => {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([result.csv], {type:'text/csv'}));
    a.download = 'RCV_COMPRA_' + section.toUpperCase() + '_202611.csv';
    a.click();
  };
  main.appendChild(button);
}
</script></body></html>"""


@unittest.skipUnless(os.getenv("SII_TEST_BROWSER") == "1", "Activar SII_TEST_BROWSER=1 para probar Chromium")
class ComprasBrowserTests(unittest.TestCase):
    def test_downloads_both_sections_with_visible_selectors(self):
        with sync_playwright() as playwright:
            channel = os.getenv("SII_TEST_BROWSER_CHANNEL")
            browser = playwright.chromium.launch(headless=True, **({"channel": channel} if channel else {}))
            try:
                for empty_registro, empty_reclamados in ((False, False), (False, True), (True, False), (True, True)):
                    with self.subTest(registro=empty_registro, reclamados=empty_reclamados), tempfile.TemporaryDirectory() as directory:
                        context = browser.new_context(accept_downloads=True)
                        page = context.new_page()
                        visited = []

                        def route_request(route):
                            if "/summary?" not in route.request.url:
                                route.fulfill(content_type="text/html", body=HTML)
                                return
                            claimed = "Reclamados" in route.request.url
                            visited.append("Reclamados" if claimed else "Registro")
                            route.fulfill(content_type="application/json", body=json.dumps({
                                "empty": empty_reclamados if claimed else empty_registro,
                                "csv": "Tipo Doc;RUT Proveedor;Folio;Fecha Reclamo\n33;77601386-2;5041;"
                                       + ("21/11/2026 15:00:16" if claimed else "") + ";\n",
                            }))

                        page.route("https://rcv.test/**", route_request)
                        page.goto("https://rcv.test/")
                        output = Path(directory) / "compras.csv"
                        descargar_compras_y_reclamados(page, output)
                        response = build_sii_response(parse_csv(output, "compras"), [])
                        self.assertEqual(visited, ["Registro", "Reclamados"])
                        self.assertEqual(response["total"], 0 if empty_registro and empty_reclamados else 1)
                        if not empty_reclamados:
                            self.assertEqual(response["documentos"][0]["status"], "nula")
                        context.close()
            finally:
                browser.close()


if __name__ == "__main__":
    unittest.main()
