"""Environnement de test ISOLE : donnees synthetiques, bases SQLite temporaires, API simulee locale.
Les variables d'environnement sont definies AVANT l'import de shoppulse."""
import os
import socket
import tempfile
import threading
from pathlib import Path

_tmp = Path(tempfile.mkdtemp(prefix="shoppulse_test_"))


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


_PORT = _free_port()
os.environ.update({
    "SHOPPULSE_DATA_DIR": str(_tmp / "data"), "SHOPPULSE_RAW_DIR": str(_tmp / "data" / "raw"),
    "WAREHOUSE_DB_URL": os.getenv("TEST_WAREHOUSE_DB_URL", f"sqlite:///{(_tmp / 'dw.db').as_posix()}"),
    "SOURCE_DB_URL": os.getenv("TEST_SOURCE_DB_URL", f"sqlite:///{(_tmp / 'source.db').as_posix()}"),
    "API_BASE_URL": f"http://127.0.0.1:{_PORT}", "API_TIMEOUT_S": "1", "RETRY_ATTEMPTS": "3",
    "RETRY_BASE_DELAY_S": "0.05", "TASK_TIMEOUT_S": "120", "LOG_LEVEL": "WARNING",
})
os.environ.pop("SHOPPULSE_FAIL_AT", None)

import pytest  # noqa: E402
from werkzeug.serving import make_server  # noqa: E402

from tests.synthetic import generate  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def api_server():
    from shoppulse.api.mock_api import create_app
    server = make_server("127.0.0.1", _PORT, create_app(), threaded=True)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    yield server
    server.shutdown()


@pytest.fixture(scope="session", autouse=True)
def warehouse(api_server):
    from shoppulse import settings
    from shoppulse.init_db import init
    from shoppulse.ingestion import flat_ingest, sql_ingest
    settings.ensure_dirs()
    generate(settings.RAW_DIR)
    init(reset=True)
    flat_ingest.make_flat_file(overwrite=True)
    sql_ingest.seed_source()
    yield


@pytest.fixture(autouse=True)
def _clean_fault_env(monkeypatch):
    monkeypatch.delenv("SHOPPULSE_FAIL_AT", raising=False)
    import requests
    requests.post(f"http://127.0.0.1:{_PORT}/api/v1/_admin/fault", json={"mode": "off"})
    yield
