import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from app.scrapers.exportador import descargar_compras_y_reclamados
from app.services.compras_registry import consolidate_compras_csv, merge_compras, read_compras_rows
from app.services.csv_parser import parse_compras_row, parse_csv
from app.utils.formatters import build_sii_response, estado_a_status


def write_csv(path, rows, headers=None, encoding="utf-8-sig", delimiter=";"):
    headers = headers or list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", encoding=encoding, newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=headers, delimiter=delimiter)
        writer.writeheader()
        writer.writerows(rows)


def compra(folio="5041", rut="77601386-2", tipo="33", **fields):
    return {"Tipo Doc": tipo, "RUT Proveedor": rut, "Folio": folio, **fields}


class ComprasReclamadasTests(unittest.TestCase):
    def test_sii_trailing_empty_columns_in_both_exports(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for section, claim_date in (("registro", ""), ("reclamados", "21/11/2026 15:00:16")):
                path = root / f"{section}.csv"
                path.write_text(
                    'Tipo Doc;RUT Proveedor;Folio;Razon Social;Monto Neto;Fecha Reclamo\n'
                    f'33;77601386-2;5041;"Proveedor; SpA";248716;{claim_date};\n',
                    encoding="utf-8-sig",
                )
                self.assertEqual(len(read_compras_rows(path)), 1)
            consolidate_compras_csv(root / "registro.csv", root / "reclamados.csv", root / "out.csv")
            response = build_sii_response(parse_csv(root / "out.csv", "compras"), [])
            self.assertEqual(response["total"], 1)
            doc = response["documentos"][0]
            self.assertEqual(doc["emisor"]["razon_social"], "Proveedor; SpA")
            self.assertEqual(doc["total"]["neto"], 248716)
            self.assertEqual(doc["recepcion"]["estado"], "reclamado")
            self.assertEqual(doc["recepcion"]["fecha_reclamo_humana"], "21/11/2026 15:00:16")

    def test_two_exports_to_node_keeps_claimed_documents_for_update(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_csv(root / "registro.csv", [
                compra(**{"Razon Social": "Proveedor", "Monto Neto": "248716", "Monto IVA Recuperable": "47256"}),
                compra("777", **{"Monto Total": "100"}),
            ])
            write_csv(root / "reclamados.csv", [
                compra(rut="77.601.386-2", **{"Fecha Reclamo": "21/11/2026 15:00:16", "Monto IVA": "47256"}),
                compra("19", "78513296-3", **{"Fecha Reclamo": "12/11/2026 11:24:56", "Monto Neto": "1400000"}),
            ])
            consolidate_compras_csv(root / "registro.csv", root / "reclamados.csv", root / "compras.csv")
            response = build_sii_response(parse_csv(root / "compras.csv", "compras"), [])
        self.assertEqual(response["total"], 3)
        docs = {doc["numero"]: doc for doc in response["documentos"]}
        for folio in ("5041", "19"):
            self.assertEqual(docs[folio]["status"], "nula")
            self.assertEqual(docs[folio]["recepcion"]["estado"], "reclamado")
        self.assertEqual(docs["5041"]["emisor"]["razon_social"], "Proveedor")
        self.assertEqual(docs["5041"]["total"]["neto"], 248716)
        self.assertEqual(docs["5041"]["total"]["impuesto"], 47256)
        self.assertEqual(docs["5041"]["recepcion"]["fecha_reclamo_humana"], "21/11/2026 15:00:16")
        self.assertEqual(docs["5041"]["recepcion"]["fecha_acuse_humana"], "")
        self.assertEqual(docs["777"]["status"], "ok")

    def test_claim_precedence_in_both_orders_and_full_identity(self):
        regular = parse_compras_row(compra(**{"Razon Social": "Proveedor", "Monto Neto": "248716"}))
        claimed = parse_compras_row(compra("0005041", **{"Estado RCV": "reclamado"}))
        other_supplier = parse_compras_row(compra(rut="78513296-3"))
        other_type = parse_compras_row(compra(tipo="34"))
        for docs in ([regular, claimed], [claimed, regular]):
            result = merge_compras([*docs, other_supplier, other_type])
            self.assertEqual(len(result), 3)
            self.assertEqual(result[0]["estado"], "reclamado")
            self.assertEqual(result[0]["razon_social"], "Proveedor")
            self.assertEqual(result[0]["monto_neto"], "248716")

    def test_empty_exports_and_claimed_only_month(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            headers = ["Tipo Doc", "RUT Proveedor", "Folio"]
            for registro, reclamados, expected in (([], [], 0), ([compra()], [], 1), ([], [compra()], 1)):
                write_csv(root / "registro.csv", registro, headers)
                write_csv(root / "reclamados.csv", reclamados, headers)
                consolidate_compras_csv(root / "registro.csv", root / "reclamados.csv", root / "out.csv")
                response = build_sii_response(parse_csv(root / "out.csv", "compras"), [])
                self.assertEqual(response["total"], expected)
                if reclamados:
                    self.assertEqual(response["documentos"][0]["status"], "nula")

    def test_claim_date_and_explicit_state_are_preserved(self):
        for fields in (
            {"Fecha Reclamo": "21/11/2026"}, {"Estado": "RECLAMADO"},
            {"Estado": "Rechazado"}, {"Estado RCV": "reclamado"}, {"recepcion_estado": "R"},
            {"Estado RCV": "registro", "Estado": "Reclamado"},
        ):
            with self.subTest(fields=fields):
                doc = parse_compras_row(compra(**fields))
                self.assertEqual(doc["estado"], "reclamado")
                self.assertEqual(estado_a_status(doc["estado"]), "nula")
        for state in ("Pendiente", "No reclamado", "Solicitud de rechazo pendiente"):
            self.assertEqual(estado_a_status(state), "ok")
        doc = parse_compras_row(compra(**{"Fecha Reclamo": "-"}))
        self.assertEqual(doc["fecha_reclamo"], "")
        self.assertEqual(estado_a_status(doc["estado"]), "ok")

    def test_header_variants_and_encoding_do_not_lose_claim_date(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_csv(root / "registro.csv", [compra(**{"Razon Social": "Razón conocida", "Fecha Reclamo": ""})])
            write_csv(root / "reclamados.csv", [{
                " Tipo Doc ": "33", "RUT Proveedor": "77601386-2", "Folio": "5041",
                "Razón Social": "", "Fecha Reclamo ": "21/11/2026",
            }], encoding="latin-1", delimiter=",")
            consolidate_compras_csv(root / "registro.csv", root / "reclamados.csv", root / "out.csv")
            doc = parse_csv(root / "out.csv", "compras")[0]
            self.assertEqual(doc["razon_social"], "Razón conocida")
            self.assertEqual(doc["fecha_reclamo"], "21/11/2026")

    def test_invalid_export_is_not_treated_as_no_claims(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_csv(root / "registro.csv", [compra()])
            for content in (
                "<html>Sesión expirada</html>", "",
                "Tipo Doc;RUT Proveedor;Folio\n33;77601386-2\n",
                "Tipo Doc;RUT Proveedor;Folio\n33;77601386-2;5041;dato sin columna\n",
            ):
                (root / "reclamados.csv").write_text(content, encoding="utf-8")
                with self.assertRaises(ValueError):
                    consolidate_compras_csv(root / "registro.csv", root / "reclamados.csv", root / "out.csv")
                self.assertFalse((root / "out.csv").exists())
                with self.assertRaises(ValueError):
                    parse_csv(root / "reclamados.csv", "compras")

    def test_failure_to_download_claims_does_not_publish_regular_only_result(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "compras.csv"

            def download(page, section, path):
                if section == "Reclamados":
                    raise TimeoutError("SII no respondió")
                write_csv(path, [compra()])

            with patch("app.scrapers.exportador.descargar_seccion", side_effect=download) as mocked, patch(
                "app.scrapers.exportador.guardar_diagnostico"
            ):
                with self.assertRaises(TimeoutError):
                    descargar_compras_y_reclamados(object(), output)
                self.assertEqual([call.args[1] for call in mocked.call_args_list], ["Registro", "Reclamados"])
                self.assertFalse(output.exists())


class ComprasOrchestratorTests(unittest.IsolatedAsyncioTestCase):
    async def test_incomplete_download_is_reported_as_partial(self):
        from app.models.schemas import SiiRequest
        from app.services.sii_orchestrator import process_sii_request

        request = SiiRequest(rut="76380212", dv="4", clave="test", fecha="2026-11-01")
        with patch("app.services.sii_orchestrator._download_compras", new=AsyncMock(return_value=([], False))), patch(
            "app.services.sii_orchestrator._download_boletas", new=AsyncMock(return_value=([], True))
        ):
            response = await process_sii_request(request)
        self.assertEqual(response["status"], "partial")
        self.assertFalse(response["metadata"]["compras_ok"])
        self.assertTrue(response["metadata"]["boletas_ok"])

    async def test_claimed_documents_reach_endpoint_response(self):
        from app.models.schemas import SiiRequest, SiiResponse
        from app.api.sii_router import get_sii_documents

        request = SiiRequest(rut="76380212", dv="4", clave="test", fecha="2026-11-01", descargar_boletas=False)
        doc = parse_compras_row(compra(**{"Estado RCV": "reclamado", "Fecha Reclamo": "21/11/2026"}))
        with patch("app.services.sii_orchestrator._download_compras", new=AsyncMock(return_value=([doc], True))):
            response = SiiResponse(**await get_sii_documents(request))
        self.assertEqual(response.status, "ok")
        self.assertEqual(response.total, 1)
        self.assertEqual(response.documentos[0]["recepcion"]["estado"], "reclamado")
        self.assertEqual(response.documentos[0]["status"], "nula")


if __name__ == "__main__":
    unittest.main()
