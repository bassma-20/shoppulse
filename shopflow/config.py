"""Configuration lue paresseusement depuis l'environnement / .env (aucune dependance a ShopPulse)."""
import os
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[1]
if load_dotenv:
    load_dotenv(ROOT / ".env")


def db_url() -> str:
    # meme base que l'entrepot ShopPulse par defaut (une seule base a administrer)
    return (os.getenv("SHOPFLOW_DB_URL") or os.getenv("WAREHOUSE_DB_URL")
            or "postgresql+psycopg2://shoppulse:shoppulse@localhost:5433/shoppulse_dw")


def log_dir() -> Path:
    base = os.getenv("SHOPFLOW_LOG_DIR") or str(Path(os.getenv("SHOPPULSE_DATA_DIR", ROOT / "data")) / "logs")
    p = Path(base)
    p.mkdir(parents=True, exist_ok=True)
    return p


def dag_modules() -> list[str]:
    return [m.strip() for m in os.getenv("SHOPFLOW_DAGS", "shoppulse.dags").split(",") if m.strip()]
