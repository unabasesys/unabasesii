"""
Cache de PDFs ya descargados, indexado por hostname.

Guarda un JSON por hostname en downloads/_cache/ con la lista de filenames
que ya fueron subidos exitosamente, para no re-descargarlos.
"""

import json
import logging
import re
import unicodedata
from pathlib import Path
from typing import Set

from app.core.config import PDF_CACHE_DIR

logger = logging.getLogger(__name__)


def _cache_path(hostname: str, boletas: bool) -> Path:
    safe = re.sub(r"[^\w\-]", "_", (hostname or "sin_hostname").strip()) or "sin_hostname"
    prefix = "boletas_descargadas" if boletas else "descargados"
    return PDF_CACHE_DIR / f"{prefix}_{safe}.json"


def load_cache(hostname: str, *, boletas: bool = False) -> Set[str]:
    path = _cache_path(hostname, boletas)
    if not path.exists():
        return set()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return set(data) if isinstance(data, list) else set()
    except Exception as exc:
        logger.warning("No se pudo leer cache %s: %s", path, exc)
        return set()


def save_cache(hostname: str, cache: Set[str], *, boletas: bool = False) -> None:
    path = _cache_path(hostname, boletas)
    try:
        # Un timeout no debe dejar el JSON truncado.
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(sorted(cache), ensure_ascii=False, indent=2), encoding="utf-8")
        temp.replace(path)
    except Exception as exc:
        logger.warning("No se pudo guardar cache %s: %s", path, exc)


def boleta_filename(folio: str, estado: str, rut: str) -> str:
    folio = re.sub(r"\s+", "", folio)
    estado = estado.strip().upper() or "SIN_ESTADO"
    rut = re.sub(r"[^0-9K]", "", rut.upper()) or "SINRUT"
    name = unicodedata.normalize("NFKD", f"boleta_{folio}_{estado}_{rut}.pdf")
    name = "".join(c for c in name if not unicodedata.combining(c))
    name = re.sub(r"[^\w\-. ]+", "_", name)
    return re.sub(r"\s+", "_", name).strip("_")


def all_boletas_cached(hostname: str, docs: list[dict]) -> bool:
    """Solo omitir el navegador si todos los nombres coinciden exactamente."""
    if not docs:
        return False
    cache = load_cache(hostname, boletas=True)
    for doc in docs:
        fields = (doc.get("folio"), doc.get("estado"), doc.get("rut_proveedor"))
        if not all(fields) or boleta_filename(*fields) not in cache:
            return False
    return True
