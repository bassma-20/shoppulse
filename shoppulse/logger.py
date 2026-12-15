"""Logging centralise : console + fichier data/logs/shoppulse.log, avec la cle de run dans chaque ligne."""
from __future__ import annotations

import contextvars
import logging
import sys

from . import settings

_run_key: contextvars.ContextVar[str] = contextvars.ContextVar("run_key", default="-")
_configured = False


class _RunKeyFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.run_key = _run_key.get()
        return True


def _configure() -> None:
    global _configured
    if _configured:
        return
    settings.ensure_dirs()
    root = logging.getLogger("shoppulse")
    root.setLevel(settings.LOG_LEVEL.upper())
    root.propagate = False
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)-22s | %(run_key)s | %(message)s")
    try:  # evite les erreurs d'encodage sur les consoles Windows (cp1252)
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
    except Exception:
        pass
    handlers = [logging.StreamHandler(sys.stdout),
                logging.FileHandler(settings.LOG_DIR / "shoppulse.log", encoding="utf-8")]
    for h in handlers:
        h.setFormatter(fmt)
        h.addFilter(_RunKeyFilter())
        root.addHandler(h)
    _configured = True


def get_logger(name: str) -> logging.Logger:
    _configure()
    return logging.getLogger(f"shoppulse.{name}")


def set_run_key(run_key: str):
    """Associe une cle de run aux logs du contexte courant. Retourne un token (reset possible)."""
    return _run_key.set(run_key)
