"""Lectura y consolidación de las exportaciones del RCV de compras."""

import csv
import io
import re
import unicodedata
from pathlib import Path


def normalize_header(value: str) -> str:
    value = unicodedata.normalize("NFKD", value.strip().lstrip("\ufeff"))
    return " ".join("".join(c for c in value if not unicodedata.combining(c)).lower().split())


def read_compras_rows(path: Path) -> list[dict[str, str]]:
    """No aceptar HTML, CSV truncado ni errores del SII como un registro vacío."""
    data = path.read_bytes()
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    first_line = text.splitlines()[0] if text else ""
    delimiter = ";" if ";" in first_line else ("," if "," in first_line else "\t")
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter, strict=True)
    headers = {normalize_header(h) for h in (reader.fieldnames or [])}
    if not {"folio", "tipo doc", "rut proveedor"}.issubset(headers):
        raise ValueError(f"CSV de compras sin columnas de identificación: {path.name}")
    rows = []
    for row in reader:
        # El RCV añade un separador final a las filas, pero no al encabezado.
        # DictReader lo representa como columnas extra sin nombre. Sólo es
        # seguro descartarlas si están vacías; nunca ignorar datos sobrantes.
        extra = row.pop(None, [])
        if any(value.strip() for value in extra) or any(value is None for value in row.values()):
            raise ValueError(f"Fila incompleta o inválida en {path.name}")
        normalized = {normalize_header(k): v.strip() for k, v in row.items()}
        if not any(normalized.values()):
            continue
        if not all(normalized[k] for k in ("folio", "tipo doc", "rut proveedor")):
            raise ValueError(f"Documento sin identificación en {path.name}")
        rows.append(row)
    return rows


def consolidate_compras_csv(registro: Path, reclamados: Path, destination: Path) -> None:
    """Publicar el resultado sólo después de validar ambas descargas."""
    rows = []
    headers = ["Tipo Doc", "RUT Proveedor", "Folio", "Estado RCV"]
    canonical = {normalize_header(key): key for key in headers}
    for path, state in ((registro, "registro"), (reclamados, "reclamado")):
        for row in read_compras_rows(path):
            normalized_row = {}
            for key in row:
                normalized = normalize_header(key)
                if normalized not in canonical:
                    canonical[normalized] = key
                    headers.append(key)
                normalized_row[canonical[normalized]] = row[key]
            normalized_row["Estado RCV"] = state
            rows.append(normalized_row)
    pending = destination.with_suffix(".tmp")
    with pending.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=headers, delimiter=";")
        writer.writeheader()
        writer.writerows(rows)
    pending.replace(destination)


def merge_compras(documents: list[dict]) -> list[dict]:
    """Conservar las filas de impuestos del RCV y dar prioridad al estado reclamado."""
    merged = {}
    impuestos = {}
    for row in documents:
        doc = row.copy()
        rut = re.sub(r"[^0-9K]", "", doc["rut_proveedor"].upper())
        tipo = doc["tipo_doc"].strip().lstrip("0") or "0"
        folio = doc["folio"].strip().lstrip("0") or "0"
        key = (rut, tipo, folio)
        # Cada fila adicional trae su propia combinación de código, monto y tasa.
        # Separarla antes de mezclar los campos no vacíos de la cabecera.
        detalle = {k: doc.pop(k, "") for k in (
            "codigo_otro_impuesto", "monto_otro_impuesto", "tasa_otro_impuesto"
        )}
        if detalle["monto_otro_impuesto"] != "":
            impuestos.setdefault(key, []).append(detalle)

        previous = merged.get(key)
        if previous is None:
            merged[key] = doc
        elif previous.get("recepcion_estado") != "R" or doc.get("recepcion_estado") == "R":
            # No perder razón social u otros datos que la exportación de reclamos omita.
            merged[key] = {**previous, **{k: v for k, v in doc.items() if v != ""}}
        else:
            merged[key] = {**doc, **{k: v for k, v in previous.items() if v != ""}}
    for key, doc in merged.items():
        doc["otros_impuestos"] = impuestos.get(key, [])
    return list(merged.values())
