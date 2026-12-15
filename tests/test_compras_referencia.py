import csv
import tempfile
import unittest
from pathlib import Path

from app.services.csv_parser import parse_csv
from app.utils.formatters import build_referencia, build_sii_response

HEADERS = [
    "Nro", "Tipo Doc", "Tipo Compra", "RUT Proveedor", "Razon Social", "Folio",
    "Fecha Docto", "Fecha Recepcion", "Fecha Acuse", "Monto Exento", "Monto Neto",
    "Monto IVA Recuperable", "Monto Total", "Tipo Docto. Referencia",
    "Folio Docto. Referencia",
]

FACTURA = ["1", "33", "Del Giro", "77248987-0", "Zas Talents SpA", "2295",
           "29/10/2026", "29/10/2026 13:32:31", "30/10/2026 15:21:55", "0",
           "1700000", "323000", "2023000", "", ""]

NOTA_CREDITO = ["2", "61", "Del Giro", "77248987-0", "Zas Talents SpA", "333",
                "29/10/2026", "29/10/2026 16:19:35", "30/10/2026 15:21:55", "0",
                "1700000", "323000", "2023000", "33", "002295"]


def write_compras_csv(path: Path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.writer(fh, delimiter=";")
        writer.writerow(HEADERS)
        for row in rows:
            writer.writerow(row)


class ComprasReferenciaTests(unittest.TestCase):
    def _documentos(self, rows):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "compras.csv"
            write_compras_csv(path, rows)
            return build_sii_response(parse_csv(path, "compras"), [])["documentos"]

    def test_nota_de_credito_declara_la_factura_que_anula(self):
        documentos = self._documentos([FACTURA, NOTA_CREDITO])
        nota = next(d for d in documentos if d["codigo"] == 61)
        self.assertEqual(
            nota["referencia"], {"codigo": 33, "tipo": "factura", "numero": "2295"}
        )

    def test_factura_sin_referencia_no_inventa_una(self):
        documentos = self._documentos([FACTURA, NOTA_CREDITO])
        factura = next(d for d in documentos if d["codigo"] == 33)
        self.assertEqual(factura["numero"], "2295")
        self.assertIsNone(factura["referencia"])

    def test_folio_referido_pierde_los_ceros_a_la_izquierda(self):
        # El RCV escribe el folio referido con relleno ("002295"); el documento
        # referido se publica como "2295". Sin normalizar, no calzan.
        referencia = build_referencia(
            {"tipo_doc_referencia": "33", "folio_doc_referencia": "002295"}
        )
        self.assertEqual(referencia["numero"], "2295")

    def test_boletas_no_traen_referencia(self):
        self.assertIsNone(build_referencia({}))
        self.assertIsNone(
            build_referencia({"tipo_doc_referencia": "", "folio_doc_referencia": ""})
        )

    def test_referencia_sin_tipo_no_asume_factura(self):
        referencia = build_referencia({"folio_doc_referencia": "915"})
        self.assertIsNone(referencia["codigo"])
        self.assertEqual(referencia["numero"], "915")


if __name__ == "__main__":
    unittest.main()
