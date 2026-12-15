"""Gestion des erreurs : Retry (backoff exponentiel), Timeout et injection de pannes."""
from __future__ import annotations

import contextvars
import os
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from typing import Callable, Tuple, Type

from .logger import get_logger

log = get_logger("resilience")


class TaskTimeout(Exception):
    """Une tache a depasse sa duree maximale."""


class SimulatedCrash(RuntimeError):
    """Panne volontaire pour les demonstrations (jamais re-essayee)."""


def call_with_retry(func: Callable, *, name: str, attempts: int = 3, base_delay: float = 1.0,
                    backoff: float = 2.0, retry_on: Tuple[Type[BaseException], ...] = (Exception,),
                    should_retry: Callable[[BaseException], bool] | None = None):
    """Execute `func()`; en cas d'erreur transitoire, re-essaie avec delai exponentiel
    (base_delay, base_delay*backoff, ...). Leve la derniere erreur apres `attempts` essais.
    Les erreurs permanentes (non listees dans retry_on ou should_retry == False) ne sont pas re-essayees."""
    last: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            return func()
        except retry_on as exc:  # type: ignore[misc]
            if should_retry is not None and not should_retry(exc):
                log.error("%s : erreur permanente (%s) -> pas de retry", name, exc)
                raise
            last = exc
            if attempt == attempts:
                break
            delay = base_delay * (backoff ** (attempt - 1))
            log.warning("%s : echec essai %d/%d (%s) -> nouvel essai dans %.1fs",
                        name, attempt, attempts, exc, delay)
            time.sleep(delay)
    log.error("%s : abandon apres %d essais (%s)", name, attempts, last)
    assert last is not None
    raise last


def run_with_timeout(func: Callable, seconds: float, *args, **kwargs):
    """Execute func dans un thread et leve TaskTimeout au bout de `seconds` (compatible Windows).
    Limite connue : le thread en cours n'est pas tue, on cesse seulement de l'attendre."""
    executor = ThreadPoolExecutor(max_workers=1)
    ctx = contextvars.copy_context()  # conserve la cle de run dans les logs
    future = executor.submit(ctx.run, lambda: func(*args, **kwargs))
    try:
        return future.result(timeout=seconds)
    except FutureTimeout as exc:
        raise TaskTimeout(f"Timeout apres {seconds:.1f}s") from exc
    finally:
        executor.shutdown(wait=False)


def maybe_fail(point: str) -> None:
    """Injection de panne : si SHOPPULSE_FAIL_AT contient `point`, leve SimulatedCrash."""
    targets = [t.strip() for t in os.getenv("SHOPPULSE_FAIL_AT", "").split(",") if t.strip()]
    if point in targets:
        raise SimulatedCrash(f"Panne simulee au point '{point}'")
