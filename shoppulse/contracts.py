"""Contrats de donnees (validation, quarantaine) et contrats entre taches (manifestes)."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
from functools import lru_cache
from pathlib import Path

import pandas as pd
import yaml

from . import settings
from .db import now_iso


class ContractViolation(Exception):
    """Donnees ou manifeste non conformes au contrat : erreur permanente (pas de retry)."""


# ----------------------------------------------------------------- chargement
@lru_cache(maxsize=1)
def _load() -> dict:
    return yaml.safe_load(Path(settings.CONTRACTS_FILE).read_text(encoding="utf-8"))


def contract_version() -> str:
    return str(_load()["version"])


def get_contract(dataset: str) -> dict:
    try:
        return _load()["datasets"][dataset]
    except KeyError as exc:
        raise ContractViolation(f"Aucun contrat pour le dataset '{dataset}'") from exc


def all_datasets() -> list[str]:
    return list(_load()["datasets"].keys())


def contract_columns(dataset: str) -> list[str]:
    return list(get_contract(dataset)["columns"].keys())


def flat_layout(name: str) -> dict:
    return _load()["flat_files"][name]


# ----------------------------------------------------------------- typage
def _coerce(series: pd.Series, typ: str) -> tuple[pd.Series, pd.Series]:
    """Convertit une colonne. Retourne (valeurs typees, masque 'renseigne mais invalide')."""
    s = series.astype("string").str.strip()
    s = s.mask(s.fillna("") == "")
    present = s.notna()
    if typ == "string":
        return s.astype(object).where(present, None), pd.Series(False, index=s.index)
    if typ == "int":
        n = pd.to_numeric(s, errors="coerce")
        bad = present & (n.isna() | ((n % 1) != 0))
        return n.where(~bad).astype("Int64"), bad
    if typ == "float":
        n = pd.to_numeric(s, errors="coerce")
        bad = present & n.isna()
        return n.astype("float64"), bad
    if typ == "datetime":
        d = pd.to_datetime(s, errors="coerce")
        bad = present & d.isna()
        iso = d.dt.strftime("%Y-%m-%d %H:%M:%S").astype(object)
        return iso.where(d.notna(), None), bad
    raise ContractViolation(f"Type de contrat inconnu : {typ}")


def check_columns(df: pd.DataFrame, dataset: str) -> None:
    missing = [c for c in contract_columns(dataset) if c not in df.columns]
    if missing:
        raise ContractViolation(f"[{dataset}] colonnes manquantes : {missing} "
                                f"(colonnes trouvees : {list(df.columns)})")


def apply_types(df: pd.DataFrame, dataset: str) -> pd.DataFrame:
    """Restreint aux colonnes du contrat et applique les types (sans rejeter de lignes)."""
    check_columns(df, dataset)
    spec = get_contract(dataset)["columns"]
    out = pd.DataFrame(index=df.index)
    for col, s in spec.items():
        out[col] = _coerce(df[col], s["type"])[0]
    return out


# ----------------------------------------------------------------- validation
def validate_dataframe(df: pd.DataFrame, dataset: str, *, enforce_ratio: bool = True
                       ) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Valide un DataFrame brut contre le contrat.

    Retourne (lignes valides typees, lignes rejetees + _reject_reason, rapport).
    Leve ContractViolation si une colonne requise manque ou si trop de lignes sont rejetees.
    """
    check_columns(df, dataset)
    contract = get_contract(dataset)
    spec = contract["columns"]
    df = df.reset_index(drop=True)
    typed = pd.DataFrame(index=df.index)
    reasons = pd.Series("", index=df.index, dtype=object)

    def flag(mask: pd.Series, label: str) -> None:
        mask = mask.fillna(False).astype(bool)
        reasons[mask] = reasons[mask] + label + ";"

    for col, s in spec.items():
        conv, bad = _coerce(df[col], s["type"])
        typed[col] = conv
        flag(bad, f"invalid_type:{col}")
        if not s.get("nullable", True):
            flag(conv.isna() & ~bad, f"null:{col}")
        if "allowed" in s:
            flag(conv.notna() & ~conv.isin(s["allowed"]), f"not_allowed:{col}")
        if "min" in s:
            flag((pd.to_numeric(conv, errors="coerce") < s["min"]), f"below_min:{col}")
        if "max" in s:
            flag((pd.to_numeric(conv, errors="coerce") > s["max"]), f"above_max:{col}")

    pk = contract.get("primary_key") or []
    if pk:
        flag(typed.duplicated(subset=pk, keep="first") & (reasons == ""), "duplicate_key")

    rejected_mask = reasons != ""
    valid = typed[~rejected_mask].reset_index(drop=True)
    rejects = df[rejected_mask].copy()
    rejects["_reject_reason"] = reasons[rejected_mask]
    report = {
        "dataset": dataset, "rows_in": int(len(df)), "rows_valid": int(len(valid)),
        "rows_rejected": int(len(rejects)),
        "reasons": rejects["_reject_reason"].str.split(";").explode().replace("", pd.NA)
                   .dropna().value_counts().head(5).to_dict() if len(rejects) else {},
    }
    ratio = report["rows_rejected"] / report["rows_in"] if report["rows_in"] else 0
    if enforce_ratio and ratio > float(_load()["max_reject_ratio"]):
        raise ContractViolation(
            f"[{dataset}] {ratio:.0%} de lignes rejetees (> seuil {_load()['max_reject_ratio']:.0%}) : "
            f"{report['reasons']}")
    return valid, rejects, report


# ----------------------------------------------------------------- contrats entre taches
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _staging_hmac_key() -> bytes:
    """Charge une cle HMAC depuis l'environnement, jamais depuis le dossier staging."""
    value = os.getenv("SHOPPULSE_STAGING_HMAC_KEY")
    if not value:
        raise ContractViolation("Cle HMAC absente : definir SHOPPULSE_STAGING_HMAC_KEY dans .env ou l'environnement")
    key = value.encode("utf-8")
    if len(key) < 32:
        raise ContractViolation("Cle HMAC trop courte : utiliser au moins 32 octets aleatoires")
    return key


def _manifest_signature(manifest: dict, key: bytes) -> str:
    """Signe une representation JSON canonique de tous les champs sauf la signature."""
    payload = {k: v for k, v in manifest.items() if k != "hmac_sha256"}
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hmac.new(key, canonical, hashlib.sha256).hexdigest()


def write_manifest(staging_dir: Path, dataset: str, *, producer: str, run_key: str, rows: int,
                   columns: list[str], rejected: int = 0, extra: dict | None = None) -> dict:
    """Ecrit un manifeste signe par HMAC-SHA256."""
    manifest = {
        "dataset": dataset, "producer": producer, "run_key": run_key, "schema_version": contract_version(),
        "rows": int(rows), "rejected": int(rejected), "columns": columns,
        "sha256": sha256_file(staging_dir / f"{dataset}.csv"), "created_at": now_iso(), "extra": extra or {},
    }
    manifest["hmac_sha256"] = _manifest_signature(manifest, _staging_hmac_key())
    manifest_path = staging_dir / f"{dataset}.manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest


def verify_manifest(staging_dir: Path, dataset: str) -> dict:
    """Verifie l'authenticite HMAC puis l'integrite du CSV et le contrat de schema."""
    data, mf = staging_dir / f"{dataset}.csv", staging_dir / f"{dataset}.manifest.json"
    if not data.exists() or not mf.exists():
        raise ContractViolation(f"[{dataset}] contrat de tache non respecte : staging absent ({staging_dir})")
    try:
        manifest = json.loads(mf.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise ContractViolation(f"[{dataset}] manifeste illisible ou invalide") from exc
    if not isinstance(manifest, dict):
        raise ContractViolation(f"[{dataset}] manifeste invalide : objet JSON attendu")

    signature = manifest.get("hmac_sha256")
    if not isinstance(signature, str):
        raise ContractViolation(f"[{dataset}] manifeste non authentifie : signature HMAC absente")
    expected = _manifest_signature(manifest, _staging_hmac_key())
    if not hmac.compare_digest(signature, expected):
        raise ContractViolation(f"[{dataset}] signature HMAC invalide : manifeste modifie ou falsifie")

    if sha256_file(data) != manifest.get("sha256"):
        raise ContractViolation(f"[{dataset}] empreinte SHA-256 differente : fichier modifie/corrompu apres production")
    if manifest.get("schema_version") != contract_version():
        raise ContractViolation(f"[{dataset}] version de schema {manifest.get('schema_version')} != {contract_version()}")
    columns = manifest.get("columns")
    if not isinstance(columns, list):
        raise ContractViolation(f"[{dataset}] liste des colonnes absente ou invalide dans le manifeste")
    missing = [c for c in contract_columns(dataset) if c not in columns]
    if missing:
        raise ContractViolation(f"[{dataset}] colonnes manquantes dans le manifeste : {missing}")
    return manifest
