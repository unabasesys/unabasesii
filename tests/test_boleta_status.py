import csv
import tempfile
import unittest
from pathlib import Path

from app.services.csv_parser import parse_csv
from app.utils.formatters import build_sii_response, estado_a_status


class BoletaStatusTests(unittest.TestCase):
    def test_csv_to_node_preserves_annulled_boleta(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "boletas.csv"
            with path.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.writer(fh)
                writer.writerow(["Informe mensual de boletas"])
                writer.writerow([])
                writer.writerow(["N°", "Fecha", "Estado", "Fecha Anulación", "Rut",
                                 "Nombre o Razón Social", "Brutos", "Retenido", "Pagado"])
                writer.writerow(["55", "15/10/2026", "NULA", "20/10/2026", "21029024-7",
                                 "Emisor de prueba", "176.991", "26.991", "150.000"])
            response = build_sii_response([], parse_csv(path, "boletas"))
        self.assertEqual(response["total"], 1)
        doc = response["documentos"][0]
        self.assertEqual(doc["numero"], "55")
        self.assertEqual(doc["codigo"], 66)
        self.assertEqual(doc["status"], "nula")
        self.assertEqual(doc["recepcion"]["estado"], "NULA")
        self.assertEqual(doc["total"]["total"], 150000)

    def test_explicit_annulment_variants(self):
        for estado in ("NULA", " nulo ", "Anulada", "ANULADO", "Observado   receptor"):
            with self.subTest(estado=estado):
                self.assertEqual(estado_a_status(estado), "nula")
        self.assertEqual(estado_a_status("", "R"), "nula")

    def test_does_not_annul_pending_or_negative_text(self):
        for estado in ("VIGENTE", "", None, "Solicitud de anulación pendiente", "No anulada"):
            with self.subTest(estado=estado):
                self.assertEqual(estado_a_status(estado), "ok")


if __name__ == "__main__":
    unittest.main()
