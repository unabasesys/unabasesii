"""
Formateo de documentos SII al formato esperado por Node.js.
"""

import math
import re
from typing import Any, Dict, List


# ── Mapeo de otros impuestos ────────────────────────────────────────────────
def map_otro_impuesto_nombre(codigo_oi: Any, etiqueta: Any = "") -> str:
    s = str(codigo_oi or "").strip().lower()
    etiqueta_s = str(etiqueta or "").strip().lower()

    try:
        code = int(re.sub(r"\D", "", s)) if s else None
    except Exception:
        code = None

    if code in {28, 35}:
        return "imp_combustible"
    if code in {24, 25, 26, 27, 271}:
        return "imp_ila"

    combined = s + " " + etiqueta_s
    if any(k in combined for k in ["combust", "iec", "diesel", "bencina", "gasolin", "copec"]):
        return "imp_combustible"
    if any(k in combined for k in ["ila", "alcohol"]):
        return "imp_ila"
    if code is not None and 271 <= code <= 279:
        return "imp_combustible" if code != 271 else "imp_ila"

    return "otro_impuesto"


# ── Conversion de numeros formato chileno ───────────────────────────────────
def to_num(value: Any) -> float:
    if not value or value == "":
        return 0.0
    try:
        s = str(value).strip()
        s = s.replace(".", "").replace(",", ".").replace(" ", "")
        s = s.replace("$", "").replace("CLP", "").replace("USD", "")
        return float(s)
    except (ValueError, TypeError):
        return 0.0


def _parse_tasa(value: Any) -> float | None:
    # El RCV usa tanto 31.5 como 31,5. El punto no es separador de miles en una tasa.
    try:
        tasa = float(str(value).strip().removesuffix("%").replace(",", "."))
    except ValueError:
        return None
    return tasa if math.isfinite(tasa) else None


def _format_otros_impuestos(doc: Dict[str, Any]) -> List[Dict[str, Any]]:
    # Registro y Reclamados pueden repetir un impuesto, a veces sin la tasa.
    tasas_por_impuesto = {}
    for row in doc.get("otros_impuestos", [doc]):
        codigo = str(row.get("codigo_otro_impuesto", "")).strip()
        monto = to_num(row.get("monto_otro_impuesto"))
        if not monto and not codigo:
            continue
        tasa = _parse_tasa(row.get("tasa_otro_impuesto"))
        tasas = tasas_por_impuesto.setdefault((codigo, monto), [])
        if tasa is not None and tasa not in tasas:
            tasas.append(tasa)

    detalles = []
    for (codigo, monto), tasas in tasas_por_impuesto.items():
        nombre = map_otro_impuesto_nombre(codigo)
        for tasa in tasas or [None]:
            detalles.append({
                "nombre": nombre,
                "tipo": nombre,
                "monto": monto,
                "porcentaje": tasa,
                "codigo": codigo,
                "descripcion": codigo,
            })
    return detalles


# ── Mapeo de tipos de documento ─────────────────────────────────────────────
_TIPO_MAP = {
    "33": "factura",
    "34": "factura exenta",
    "66": "boleta",
    "52": "guia de despacho",
    "61": "nota de credito",
    "56": "nota de debito",
    "boleta_honorarios": "boleta",
}

_CODIGO_MAP = {
    "boleta_honorarios": 66,
    "boleta": 66,
    "factura": 33,
    "factura exenta": 34,
    "guia de despacho": 52,
    "nota de credito": 61,
    "nota de debito": 56,
}


def map_tipo_documento(tipo_doc: str) -> str:
    key = str(tipo_doc).lower().strip()
    return _TIPO_MAP.get(tipo_doc, _TIPO_MAP.get(key, key or "documento"))


def map_codigo_tipo_documento(tipo_doc: str) -> int:
    key = str(tipo_doc).lower().strip()
    if key in _CODIGO_MAP:
        return _CODIGO_MAP[key]
    try:
        return int(tipo_doc)
    except (ValueError, TypeError):
        return 33


# ── Formato de fecha ────────────────────────────────────────────────────────
def format_fecha_humana(fecha: Any) -> str:
    if not fecha or str(fecha).strip() == "":
        return ""
    s = str(fecha).strip()
    return s if " " in s else f"{s} 00:00:00"


# ── Estado del documento → status ───────────────────────────────────────────
def estado_a_status(estado: Any, recepcion_estado: Any = "") -> str:
    """Deriva `status` con la lógica de 4D y estados explícitos no vigentes.

    Equivalente a:
        If (estado_doc="nula" | estado_doc="nulo"
            | estado_doc="observado receptor" | recepcion_estado="r")
            status:=False  → "nula"
        End if
    (4D compara strings sin distinguir mayúsculas/minúsculas.)
    Devuelve "nula" cuando el documento no es válido, "ok" en caso contrario.
    Aplica tanto a boletas como a facturas/compras.
    Los reclamos conservan su motivo en recepcion.estado; "nula" es el
    indicador de no vigencia del contrato con Node, no una anulación del DTE.
    """
    e = " ".join(str(estado or "").lower().split())
    r = str(recepcion_estado or "").strip().lower()
    if e in (
        "nula", "nulo", "anulada", "anulado", "observado receptor",
        "reclamado", "reclamada", "reclamados", "rechazado", "rechazada",
    ) or r == "r":
        return "nula"
    return "ok"


# ── Referencia a otro documento (NC/ND) ─────────────────────────────────────
def build_referencia(doc: Dict[str, Any]) -> Dict[str, Any] | None:
    """Documento al que apunta una nota de credito o de debito.

    El registro de compras no publica un estado de anulacion para las
    facturas: cuando una NC deja una factura sin efecto, lo unico que lo
    declara son las columnas de referencia de la nota. Se emiten tal cual
    vienen, salvo el folio, que se entrega sin los ceros a la izquierda para
    que calce con el `numero` del documento referido.

    Devuelve None cuando la fila no referencia nada (el caso de casi todas
    las facturas).
    """
    tipo = str(doc.get("tipo_doc_referencia", "") or "").strip()
    folio = str(doc.get("folio_doc_referencia", "") or "").strip()
    if not tipo and not folio:
        return None
    return {
        "codigo": map_codigo_tipo_documento(tipo) if tipo else None,
        "tipo": map_tipo_documento(tipo) if tipo else "",
        "numero": (folio.lstrip("0") or "0") if folio else "",
    }


# ── Formateo de un documento individual ─────────────────────────────────────
def format_document_for_node(doc: Dict[str, Any]) -> Dict[str, Any]:
    from app.utils.rut import extract_rut_number, extract_rut_dv

    return {
        "numero": str(doc.get("folio", "")),
        "tipo": map_tipo_documento(doc.get("tipo_doc", "")),
        "codigo": map_codigo_tipo_documento(doc.get("tipo_doc", "")),
        "fecha_humana": format_fecha_humana(doc.get("fecha")),
        "fecha_humana_emision": format_fecha_humana(doc.get("fecha")),
        "recepcion": {
            "fecha_recepcion_humana": format_fecha_humana(doc.get("fecha_recepcion")),
            "fecha_acuse_humana": format_fecha_humana(doc.get("fecha_acuse")),
            "fecha_reclamo_humana": format_fecha_humana(doc.get("fecha_reclamo")),
            "estado": str(doc.get("estado", "") or ""),
        },
        "emisor": {
            "rut": extract_rut_number(doc.get("rut_proveedor", "")),
            "dv": extract_rut_dv(doc.get("rut_proveedor", "")),
            "razon_social": str(doc.get("razon_social", "")),
        },
        "receptor": {"razon_social": ""},
        "total": {
            "neto": to_num(doc.get("monto_neto", 0)),
            "impuesto": to_num(doc.get("monto_iva_recuperable", 0)),
            "retencion": to_num(doc.get("monto_retencion", 0)),
            "exento": to_num(doc.get("monto_exento", 0)),
            "total": to_num(doc.get("monto_total", 0)),
            "detalles_otros_impuestos": _format_otros_impuestos(doc),
        },
        "descripcion": [],
        "referencia": build_referencia(doc),
        "pdf": None,
        "xml": None,
        "status": estado_a_status(doc.get("estado", ""), doc.get("recepcion_estado", "")),
        "pagado": False,
    }


# ── Formateo de listas completas ────────────────────────────────────────────
def format_documents_for_node(documents: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [format_document_for_node(doc) for doc in documents]


def build_sii_response(
    compras: List[Dict[str, Any]],
    boletas: List[Dict[str, Any]],
    extra_metadata: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    compras_fmt = format_documents_for_node(compras)
    boletas_fmt = format_documents_for_node(boletas)
    all_docs = compras_fmt + boletas_fmt

    metadata: Dict[str, Any] = {
        "compras_count": len(compras),
        "boletas_count": len(boletas),
        "compras_formateadas": len(compras_fmt),
        "boletas_formateadas": len(boletas_fmt),
    }
    if extra_metadata:
        metadata.update(extra_metadata)

    return {
        "status": "ok",
        "documentos": all_docs,
        "total": len(all_docs),
        "metadata": metadata,
    }
