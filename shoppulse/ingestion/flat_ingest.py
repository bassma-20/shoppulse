"""Source 2 : fichier plat a largeur fixe (export 'legacy' des paiements).

Le fichier est derive de olist_order_payments_dataset.csv par `make_flat_file()` afin de simuler
un export de systeme historique ; ensuite, SEUL le fichier plat est lu par le pipeline.
"""
from __future__ import annotations

import pandas as pd

from .. import settings
from ..contracts import ContractViolation, flat_layout, validate_dataframe
from ..logger import get_logger

log = get_logger("ingest.flat")
FLAT_NAME = "payments_flat.txt"


def flat_path():
    return settings.RAW_DIR / "flat" / FLAT_NAME


def make_flat_file(overwrite: bool = False) -> int:
    """Genere le fichier plat de paiements (largeur fixe 65 car.) depuis le CSV Olist. Retourne le nb de lignes."""
    out = flat_path()
    if out.exists() and not overwrite:
        return sum(1 for _ in open(out, "rb"))
    fields = flat_layout("payments")["fields"]
    src = read_raw_csv_payments_df()
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="\n") as f:
        for row in src.itertuples(index=False):
            parts = []
            for fld, val in zip(fields, row):
                width = fld["end"] - fld["start"]
                text_val = "" if val is None or (isinstance(val, float) and pd.isna(val)) else str(val)
                if fld["name"] == "payment_value":
                    try:
                        text_val = f"{float(text_val):.2f}"
                    except ValueError:
                        pass
                text_val = text_val[:width]
                parts.append(text_val.rjust(width) if fld["name"] in
                             ("payment_sequential", "payment_installments", "payment_value")
                             else text_val.ljust(width))
            f.write("".join(parts) + "\n")
    log.info("Fichier plat genere : %s (%d lignes)", out, len(src))
    return len(src)


def read_raw_csv_payments_df() -> pd.DataFrame:
    path = settings.RAW_DIR / "olist_order_payments_dataset.csv"
    if not path.exists():
        raise FileNotFoundError(f"CSV des paiements introuvable : {path}")
    cols = [f["name"] for f in flat_layout("payments")["fields"]]
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig")
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ContractViolation(f"olist_order_payments_dataset.csv : colonnes manquantes {missing}")
    return df[cols]


def ensure_flat_file() -> None:
    if not flat_path().exists():
        log.warning("Fichier plat absent -> generation depuis le CSV des paiements (simulation d'export legacy)")
        make_flat_file()


def read_flat() -> pd.DataFrame:
    """Parse le fichier a largeur fixe (positions definies dans le contrat)."""
    path = flat_path()
    if not path.exists():
        raise FileNotFoundError(f"Fichier plat introuvable : {path} (lancez `python -m shoppulse make-flat`)")
    layout = flat_layout("payments")
    colspecs = [(f["start"], f["end"]) for f in layout["fields"]]
    names = [f["name"] for f in layout["fields"]]
    return pd.read_fwf(path, colspecs=colspecs, names=names, dtype=str, header=None,
                       encoding=layout.get("encoding", "utf-8"), na_filter=False)


def read_validated(enforce_ratio: bool = True):
    return validate_dataframe(read_flat(), "payments", enforce_ratio=enforce_ratio)
