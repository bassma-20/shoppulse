# Migration : Airflow -> ShopFlow (orchestrateur maison)

## 1. FICHIERS / DOSSIERS A SUPPRIMER
- `airflow/`                      (dossier entier : DAGs Airflow)
- `Dockerfile.airflow`
- `shoppulse/scheduler.py`        (utilisait APScheduler, remplace par `shopflow/scheduler.py`)
- `tests/test_scheduler.py`       (remplace par `tests/test_shopflow.py`)
- `dashboard/app.py`              (remplace par `dashboard/Home.py` + `dashboard/pages/`)
- Ligne `APScheduler...` de `requirements.txt` ; ensuite : `pip uninstall apscheduler`
- Dans Docker : `docker rm -f shoppulse-airflow` (le service Airflow n'existe plus dans le compose)

## 2. NOUVEAUX FICHIERS
- `shopflow/` : `__init__.py dag.py engine.py scheduler.py cron.py backfill.py store.py errors.py config.py log.py __main__.py`
- `shoppulse/dags.py`
- `dashboard/Home.py`, `dashboard/common.py`, `dashboard/pages/1..6_*.py`
- `tests/test_shopflow.py`, `MIGRATION.md`

## 3. FICHIERS MODIFIES (remplacer par la nouvelle version)
`shoppulse/tasks.py, pipeline.py, ops.py, init_db.py, __main__.py`, `sql/01_create_warehouse.sql`, `demos/demo.py`,
`tests/test_pipeline.py`, `docker-compose.yml`, `requirements.txt`, `README.md`, `.gitignore`, `.streamlit/config.toml`

## 4. APRES COPIE
```powershell
pip install -U -r requirements.txt
python -m shoppulse init-db          # cree les tables shopflow_* (ne touche pas aux donnees existantes)
python demos/demo.py --all
streamlit run dashboard/Home.py
```
Les anciennes tables `ops_pipeline_runs` et `ops_task_runs` ne sont plus utilisees : sans danger, a supprimer si souhaite.
