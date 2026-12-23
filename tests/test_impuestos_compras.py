import csv
import tempfile
import unittest
from pathlib import Path

from app.services.compras_registry import merge_compras
from app.services.csv_parser import parse_compras_row, parse_csv
from app.utils.formatters import build_sii_response


class ImpuestosComprasTests(unittest.TestCase):
    def test_nc_2249_con_cuatro_impuestos(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "compras.csv"
            with path.open("w", encoding="utf-8-sig", newline="") as file:
                writer = csv.writer(file, delimiter=";")
                writer.writerow(["Tipo Doc", "RUT Proveedor", "Folio", "Monto Neto", "Monto IVA Recuperable",
                                 "Monto Total", "Código Otro Impuesto", "Valor Otro Impuesto", "Tasa Otro Impuesto"])
                base = ["61", "11111111-1", "2249"]
                writer.writerow([*base, "2701850", "513352", "3859738", "24", "492627", "31.5"])
                writer.writerow([*base, "", "", "", "26", "83208", "18"])
                writer.writerow([*base, "", "", "", "27", "49939", "10"])
                writer.writerow([*base, "", "", "", "25", "18762", "20,5"])
            response = build_sii_response(parse_csv(path, "compras"), [])

        self.assertEqual(response["total"], 1)
        total = response["documentos"][0]["total"]
        details = total["detalles_otros_impuestos"]
        self.assertEqual([(t["codigo"], t["monto"], t["porcentaje"]) for t in details], [
            ("24", 492627, 31.5), ("26", 83208, 18), ("27", 49939, 10), ("25", 18762, 20.5),
        ])
        self.assertTrue(all(t["nombre"] == "imp_ila" for t in details))
        ila = sum(t["monto"] for t in details)
        self.assertEqual(ila, 644536)
        self.assertEqual(total["neto"] + total["impuesto"] + ila, total["total"])
        self.assertEqual(total["total"], 3859738)

    def test_reclamado_no_duplica_impuestos_ni_pierde_tasas(self):
        row = {"Tipo Doc": "33", "RUT Proveedor": "11111111-1", "Folio": "123",
               "Codigo Otro Impuesto": "35", "Valor Otro Impuesto": "100"}
        regular = parse_compras_row({**row, "Tasa Otro Impuesto": "10.5"})
        claim = parse_compras_row({**row, "Estado RCV": "reclamado", "Tasa Otro Impuesto": "10,50%"})
        for rows in ([regular, claim], [claim, regular]):
            doc = build_sii_response(merge_compras(rows), [])["documentos"][0]
            self.assertEqual(doc["status"], "nula")
            details = doc["total"]["detalles_otros_impuestos"]
            self.assertEqual(len(details), 1)
            self.assertEqual(details[0]["nombre"], "imp_combustible")
            self.assertEqual(details[0]["porcentaje"], 10.5)

    def test_mismo_codigo_y_distintas_tasas_o_montos(self):
        row = {"Tipo Doc": "33", "RUT Proveedor": "11111111-1", "Folio": "123"}
        rows = [parse_compras_row(row)]
        for amount, rate in [("100", "0"), ("100", "10"), ("200", ""), ("200", "")]:
            rows.append(parse_compras_row({**row, "Codigo Otro Impuesto": "27",
                                           "Valor Otro Impuesto": amount, "Tasa Otro Impuesto": rate}))
        doc = build_sii_response(merge_compras(rows), [])["documentos"][0]
        details = doc["total"]["detalles_otros_impuestos"]
        self.assertEqual([(t["monto"], t["porcentaje"]) for t in details], [(100, 0), (100, 10), (200, None)])
