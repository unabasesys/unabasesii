"""Control de sesiones SII por proceso, con preferencia para las consultas HTTP."""

import logging
import threading
import time
from contextlib import contextmanager
from typing import Literal

from app.core.config import BACKGROUND_GRACE_MS, MAX_CONCURRENT_SESSIONS, SESSION_WAIT_S
from app.utils.rut import normalize_rut_for_compare

logger = logging.getLogger(__name__)
ExecutionPriority = Literal["foreground", "background"]


class SessionBusy(TimeoutError):
    """No se pudo iniciar la operación dentro del plazo de espera."""


class SiiExecutionGate:
    def __init__(self, max_sessions: int) -> None:
        self._cond = threading.Condition()
        self._max_sessions = max_sessions
        self._active_ruts: dict[str, int] = {}
        self._started: dict[str, float] = {}
        self._depth: dict[str, int] = {}
        self._waiting: list[tuple[ExecutionPriority, str, int]] = []

    def snapshot(self) -> dict[str, int]:
        with self._cond:
            fg = sum(p == "foreground" for p, _, _ in self._waiting)
            return {
                "active": len(self._active_ruts), "max": self._max_sessions,
                "oldest_active_s": int(time.monotonic() - min(self._started.values())) if self._started else 0,
                "fg_waiting": fg, "bg_waiting": len(self._waiting) - fg,
            }

    def _next(self):
        # Un solicitante bloqueado por su propio RUT no reserva otros cupos.
        for priority in ("foreground", "background"):
            for entry in self._waiting:
                if entry[0] == priority and entry[1] not in self._active_ruts:
                    return entry
        return None

    def acquire(self, priority: ExecutionPriority, operation: str, rut: str,
                timeout_s: float = SESSION_WAIT_S) -> float:
        key = normalize_rut_for_compare(rut)
        ident = threading.get_ident()
        start = time.monotonic()
        deadline = start + timeout_s
        ready_at = start + (BACKGROUND_GRACE_MS / 1000 if priority == "background" else 0)
        entry = (priority, key, ident)
        with self._cond:
            if self._active_ruts.get(key) == ident:
                self._depth[key] += 1
                return 0.0

            self._waiting.append(entry)
            try:
                while True:
                    now = time.monotonic()
                    if now >= deadline:
                        logger.warning("[SII-GATE] Espera agotada op=%s rut=%s %s", operation, rut, self.snapshot())
                        raise SessionBusy("SII ocupado, intente nuevamente")
                    wait = deadline - now
                    if len(self._active_ruts) < self._max_sessions and self._next() == entry:
                        if now >= ready_at:
                            self._active_ruts[key] = ident
                            self._started[key] = now
                            self._depth[key] = 1
                            break
                        wait = min(wait, ready_at - now)
                    self._cond.wait(timeout=wait)
            finally:
                self._waiting.remove(entry)
                self._cond.notify_all()

            waited = now - start
            logger.info("[SII-GATE] Adquirido op=%s rut=%s waited=%.2fs %s",
                        operation, rut, waited, self.snapshot())
            return waited

    def release(self, operation: str, rut: str, priority: ExecutionPriority) -> None:
        key = normalize_rut_for_compare(rut)
        with self._cond:
            if self._active_ruts.get(key) != threading.get_ident():
                raise RuntimeError(f"release() desde hilo no propietario (rut={rut})")
            self._depth[key] -= 1
            if self._depth[key]:
                return
            del self._depth[key], self._active_ruts[key], self._started[key]
            self._cond.notify_all()
            logger.info("[SII-GATE] Liberado op=%s rut=%s %s", operation, rut, self.snapshot())


_GATE = SiiExecutionGate(max_sessions=MAX_CONCURRENT_SESSIONS)


def session_stats() -> dict[str, int]:
    return _GATE.snapshot()


@contextmanager
def sii_serial_execution(operation: str, rut: str, priority: ExecutionPriority = "foreground",
                         timeout_s: float = SESSION_WAIT_S):
    _GATE.acquire(priority=priority, operation=operation, rut=rut, timeout_s=timeout_s)
    try:
        yield
    finally:
        _GATE.release(operation=operation, rut=rut, priority=priority)
