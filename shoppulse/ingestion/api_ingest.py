"""Source 3 : API REST (taux de change BRL->EUR) avec Timeout + Retry (backoff exponentiel)."""
from __future__ import annotations

import pandas as pd
import requests

from .. import settings
from ..contracts import validate_dataframe
from ..logger import get_logger
from ..resilience import call_with_retry

log = get_logger("ingest.api")


def _is_transient(exc: BaseException) -> bool:
    """Reseau coupe, timeout, 429 et 5xx = transitoire (retry). 4xx = erreur de requete (pas de retry)."""
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code >= 500 or exc.response.status_code == 429
    return isinstance(exc, (requests.ConnectionError, requests.Timeout))


def fetch_fx_rates(start: str, end: str, base: str = "BRL", quote: str = "EUR") -> pd.DataFrame:
    url = f"{settings.API_BASE_URL.rstrip('/')}/api/v1/fx-rates"

    def _call() -> dict:
        resp = requests.get(url, params={"start": start, "end": end, "base": base, "quote": quote},
                            timeout=(settings.API_TIMEOUT_S, settings.API_TIMEOUT_S))  # (connexion, lecture)
        resp.raise_for_status()
        return resp.json()

    payload = call_with_retry(_call, name="api.fx_rates", attempts=settings.RETRY_ATTEMPTS,
                              base_delay=settings.RETRY_BASE_DELAY_S,
                              retry_on=(requests.RequestException,), should_retry=_is_transient)
    rows = [{"rate_date": r["date"], "base": payload["base"], "quote": payload["quote"], "rate": r["rate"]}
            for r in payload["rates"]]
    log.info("API fx-rates : %d taux recus (%s -> %s)", len(rows), start, end)
    return pd.DataFrame(rows, columns=["rate_date", "base", "quote", "rate"])


def read_validated(start: str, end: str):
    return validate_dataframe(fetch_fx_rates(start, end).astype("string"), "fx_rates")
