"""Configuration centrale. Tout est lu a l'import depuis l'environnement / .env.

Regle : les autres modules utilisent `settings.X` (acces a l'attribut au moment de l'appel)
et non `from settings import X`, ce qui permet de modifier la config dans les tests/demos.
"""
from __future__ import annotations

import os
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # python-dotenv est optionnel
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[1]
if load_dotenv:
    load_dotenv(ROOT / ".env")  # n'ecrase pas les variables deja definies


def _path(env: str, default: Path) -> Path:
    return Path(os.getenv(env, str(default)))


DATA_DIR = _path("SHOPPULSE_DATA_DIR", ROOT / "data")
RAW_DIR = _path("SHOPPULSE_RAW_DIR", DATA_DIR / "raw")
STAGING_DIR = DATA_DIR / "staging"
QUARANTINE_DIR = DATA_DIR / "quarantine"
STREAM_DIR = DATA_DIR / "stream"
LOG_DIR = DATA_DIR / "logs"
SQL_DIR = ROOT / "sql"
CONTRACTS_FILE = ROOT / "contracts" / "data_contracts.yaml"

WAREHOUSE_DB_URL = os.getenv(
    "WAREHOUSE_DB_URL", "postgresql+psycopg2://shoppulse:shoppulse@localhost:5433/shoppulse_dw")
SOURCE_DB_URL = os.getenv(
    "SOURCE_DB_URL", "postgresql+psycopg2://shoppulse:shoppulse@localhost:5433/shoppulse_source")

API_BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000")
API_TIMEOUT_S = float(os.getenv("API_TIMEOUT_S", "3"))
RETRY_ATTEMPTS = int(os.getenv("RETRY_ATTEMPTS", "3"))
RETRY_BASE_DELAY_S = float(os.getenv("RETRY_BASE_DELAY_S", "1"))
TASK_TIMEOUT_S = float(os.getenv("TASK_TIMEOUT_S", "300"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

DEFAULT_START = "2016-01-01"   # le dataset Olist couvre 2016-2018
DEFAULT_END = "2018-12-31"


def ensure_dirs() -> None:
    for d in (DATA_DIR, RAW_DIR, RAW_DIR / "flat", STAGING_DIR, QUARANTINE_DIR, STREAM_DIR, LOG_DIR):
        d.mkdir(parents=True, exist_ok=True)
