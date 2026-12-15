"""Source 1 : fichiers CSV Olist (dossier RAW_DIR)."""
from __future__ import annotations

import pandas as pd

from .. import settings
from ..contracts import ContractViolation, get_contract, validate_dataframe
from ..logger import get_logger

log = get_logger("ingest.csv")


def read_raw_csv(dataset: str) -> pd.DataFrame:
    """Lit le CSV brut en texte (aucune inference de type : le contrat decide)."""
    contract = get_contract(dataset)
    path = settings.RAW_DIR / contract["file"]
    if not path.exists():
        raise FileNotFoundError(
            f"Fichier introuvable : {path}. Lancez `python -m shoppulse check-data` pour le diagnostic, "
            f"ou corrigez la cle 'file' du dataset '{dataset}' dans contracts/data_contracts.yaml.")
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig")


def read_validated(dataset: str, enforce_ratio: bool = True):
    """Retourne (valides, rejetes, rapport) pour un dataset CSV."""
    df = read_raw_csv(dataset)
    try:
        return validate_dataframe(df, dataset, enforce_ratio=enforce_ratio)
    except ContractViolation as exc:
        log.error("Contrat viole pour %s : %s", dataset, exc)
        raise
