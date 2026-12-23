"""
Parser de CSVs generados por los scrapers del SII.

Separado en su propio modulo para testeo y reutilizacion.
"""

import csv
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

from app.services.compras_registry import merge_compras, normalize_header, read_compras_rows

logger = logging.getLogger(__name__)

# Encodings a probar en orden
_ENCODINGS = ("utf-8-sig", "utf-8", "latin-1", "windows-1252")


def _open_with_fallback(path: Path):
    """Abre un archivo probando multiples encodings."""
    for enc in _ENCODINGS:
        try:
            fh = open(path, "r", encoding=enc)
            fh.readline()  # test read
            fh.seek(0)
            logger.debug("[CSV-PARSER] Abierto con encoding: %s", enc)
            return fh
        except UnicodeDecodeError:
            try:
                fh.close()
            except Exception:
                pass
    raise RuntimeError(f"No se pudo leer {path} con ninguno de los encodings: {_ENCODINGS}")


def _detect_delimiter(first_line: str) -> str:
    if ";" in first_line:
        return ";"
    if "," in first_line:
        return ","
    return "\t"


# ── Compras ─────────────────────────────────────────────────────────────────
def parse_compras_row(row: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        fields = {normalize_header(k): str(v or "").strip() for k, v in row.items()}

        def field(*names: str, default: str = "") -> str:
            return next((fields[name] for name in names if fields.get(name)), default)

        estado = field("estado")
        fecha_reclamo = field("fecha reclamo", "fecha de reclamo")
        if fecha_reclamo.lower() in {"-", "0", "null", "none"}:
            fecha_reclamo = ""
        reclamado = (
            field("estado rcv").lower() in {"reclamado", "reclamados"}
            or estado.lower() in {"reclamado", "reclamada", "reclamados", "rechazado", "rechazada"}
            or field("recepcion estado", "recepcion_estado").upper() == "R"
            or fecha_reclamo.lower() not in {"", "-", "0", "null", "none"}
        )
        return {
            "folio": field("folio"),
            "tipo_doc": field("tipo doc"),
            "rut_proveedor": field("rut proveedor"),
            "razon_social": field("razon social"),
            "fecha": field("fecha docto"),
            "fecha_recepcion": field("fecha recepcion"),
            "fecha_acuse": field("fecha acuse"),
            "fecha_reclamo": fecha_reclamo if reclamado else "",
            "estado": "reclamado" if reclamado else estado,
            "recepcion_estado": "R" if reclamado else "",
            "monto_neto": field("monto neto"),
            "monto_exento": field("monto exento"),
            "monto_iva_recuperable": field("monto iva recuperable", "monto iva"),
            "monto_otro_impuesto": field("valor otro impuesto"),
            "codigo_otro_impuesto": field("codigo otro impuesto"),
            "tasa_otro_impuesto": field("tasa otro impuesto"),
            "monto_total": field("monto total"),
            # Documento al que apunta una NC/ND. El RCV no marca como anulada la
            # factura que una nota de credito deja sin efecto: lo unico que lo
            # declara es esta referencia, asi que sin ella Node no puede
            # relacionar la nota con su factura. Vacio en el resto de los tipos.
            "tipo_doc_referencia": field(
                "tipo docto. referencia", "tipo docto referencia",
                "tipo doc. referencia", "tipo doc referencia",
                "tipo documento referencia",
            ),
            "folio_doc_referencia": field(
                "folio docto. referencia", "folio docto referencia",
                "folio doc. referencia", "folio doc referencia",
                "folio documento referencia",
            ),
        }
    except Exception as exc:
        logger.warning("[CSV-PARSER] Error parseando fila compras: %s", exc)
        return None


# ── Boletas ─────────────────────────────────────────────────────────────────
def _find_razon_social(row: Dict[str, str]) -> str:
    """Busca razon social en variantes de headers."""
    for key in row:
        if any(k in key for k in ("Nombre", "Razón", "razon", "Razon")):
            val = str(row[key]).strip()
            if val:
                return val
    # Fallback directo
    for candidate in ("Nombre o Razón Social", "Nombre o Razón  Social"):
        val = str(row.get(candidate, "")).strip()
        if val:
            return val
    return ""


def _get_boleta_field(row: Dict[str, str], *keys: str) -> str:
    """Busca el primer key no vacío (tolerante a variaciones de nombre)."""
    for k in keys:
        val = row.get(k)
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def parse_boletas_row(row: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        folio = _get_boleta_field(row, "N°", "Nº", "N", "Numero", "Número")
        if not folio or "Totales" in str(row):
            return None

        fecha_boleta = _get_boleta_field(row, "Fecha")
        estado = _get_boleta_field(row, "Estado")
        fecha_anulacion = _get_boleta_field(row, "Fecha Anulación", "Fecha Anulacion")

        return {
            "folio": folio,
            "tipo_doc": "boleta_honorarios",
            "rut_proveedor": _get_boleta_field(row, "Rut", "RUT"),
            "razon_social": _find_razon_social(row),
            # La planilla mensual del SII trae la fecha de emisión de la
            # boleta. No existe un "fecha de recepción" separado, así que
            # reutilizamos la fecha de emisión para que Node muestre algo
            # coherente en recepcion.fecha_recepcion_humana.
            "fecha": fecha_boleta,
            "fecha_recepcion": fecha_boleta,
            # Solo poblar fecha_acuse si la boleta está anulada (ahí hay fecha real).
            "fecha_acuse": fecha_anulacion,
            "estado": estado,
            "monto_neto": _get_boleta_field(row, "Brutos") or "0",
            "monto_exento": "0",
            "monto_retencion": _get_boleta_field(row, "Retenido") or "0",
            "monto_total": _get_boleta_field(row, "Pagado") or "0",
        }
    except Exception as exc:
        logger.warning("[CSV-PARSER] Error parseando fila boletas: %s", exc)
        return None


# ── Funcion principal ───────────────────────────────────────────────────────
def parse_csv(csv_path: Path, tipo: str) -> List[Dict[str, Any]]:
    """
    Parsea CSV de compras o boletas y retorna lista de documentos.

    Args:
        csv_path: Ruta al archivo CSV
        tipo: "compras" o "boletas"
    """
    if not csv_path.exists():
        logger.warning("[CSV-PARSER] CSV no existe: %s", csv_path)
        return []

    if tipo == "compras":
        documents = []
        for row in read_compras_rows(csv_path):
            doc = parse_compras_row(row)
            if doc is None:
                raise ValueError("No se pudo interpretar un documento de compras")
            documents.append(doc)
        return merge_compras(documents)

    row_parser = parse_compras_row if tipo == "compras" else parse_boletas_row
    documentos: List[Dict[str, Any]] = []

    try:
        fh = _open_with_fallback(csv_path)
    except RuntimeError as exc:
        logger.error("[CSV-PARSER] %s", exc)
        return []

    try:
        if tipo == "boletas":
            # Boletas tienen 3 líneas de prefijo (info_line, grupos_line, header_line).
            # IMPORTANTE: detectar delimitador desde la LÍNEA DE HEADERS, no desde
            # el info_line que es texto libre del título y puede contener cualquier
            # carácter (';', ':', etc.) y confundir al detector.
            info_line = fh.readline()  # info
            grupos_line = fh.readline()  # grupos
            header_line = fh.readline()
            delimiter = _detect_delimiter(header_line)
            try:
                headers = [h.strip() for h in next(csv.reader([header_line], delimiter=delimiter))]
            except Exception:
                headers = [h.strip().strip('"') for h in header_line.strip().split(delimiter)]
            logger.info("[CSV-PARSER] Headers boletas: %s", headers)
            reader = csv.DictReader(fh, delimiter=delimiter, fieldnames=headers)
        else:
            first_line = fh.readline()
            fh.seek(0)
            delimiter = _detect_delimiter(first_line)
            reader = csv.DictReader(fh, delimiter=delimiter)

        for row in reader:
            doc = row_parser(row)
            if doc:
                documentos.append(doc)

    except Exception as exc:
        logger.error("[CSV-PARSER] Error parseando CSV %s: %s", csv_path, exc)
    finally:
        fh.close()

    logger.info("[CSV-PARSER] Parseados %d documentos de %s", len(documentos), tipo)
    return documentos
