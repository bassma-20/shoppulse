# ShopPulse - Plateforme de Data Engineering e-commerce + orchestrateur maison **ShopFlow**

Pipeline **Batch + Streaming simulé** sur le dataset **Olist** (CSV, fichier plat, API REST, base SQL), ETL **et** ELT,
contrats de données, idempotence, UPSERT, reprise après panne, Retry/Timeout/Backfill, logging, et **ShopFlow** :
un orchestrateur de workflows (type Airflow) **écrit from scratch**, sans Airflow, Celery, Prefect ni APScheduler.

## 1. Architecture

```
 SOURCES                 ORCHESTRATEUR ShopFlow (shopflow/)                         STOCKAGE / RESTITUTION
 CSV Olist ----------+   +---------------------------------------------+
 Fichier plat -------+-->| DAG shoppulse_batch (@monthly, partition mois)|
 API REST (BRL/EUR) -+   |  check_data -> [extract_csv | extract_flat |   |   staging + manifestes SHA-256
 Base SQL (stock) ---+   |   extract_sql | extract_api]  (parallele)      |-->  ETL (pandas) -> dw_dim_*, dw_fact_orders
                         |  -> etl_transform_load, elt_load_raw          |     ELT (SQL)    -> stg_*, mart_*
 Producteur -> journal   |  -> elt_transform                             |         |
   JSONL -> consommateur |-----------------------------------------------|         v
   (micro-lots)          | DAG shoppulse_streaming (*/5 min)             |     PostgreSQL  ---> Console Streamlit (7 pages)
                         | Moteur : tri topologique, threads, Retry,     |
                         | Timeout, reprise, backfill, scheduler cron    |
                         +---------------------------------------------+
```

## 2. ShopFlow : le sujet du professeur

« Concevoir et développer, à partir de zéro, un outil offrant des fonctionnalités similaires à celles d'Airflow,
sans recourir à des solutions existantes. »

| Fonction Airflow | ShopFlow | Fichier |
|---|---|---|
| DAG en Python, `a >> [b, c] >> d` | `DAG`, `task()`, opérateur `>>` | `shopflow/dag.py` |
| Tri topologique, cycles | algorithme de Kahn, `CycleError` | `shopflow/dag.py` |
| Exécution parallèle | threads + file de résultats, `max_parallel` | `shopflow/engine.py` |
| États de tâches | queued, running, up_for_retry, success, failed, upstream_failed | `shopflow/engine.py` |
| Retry (backoff), Timeout | `retries`, `retry_delay`, `retry_backoff`, `timeout` par tâche | `shopflow/engine.py` |
| Reprise / idempotence | tâches `success` non rejouées, run `success` ignoré (sauf `force`) | `shopflow/engine.py` |
| Scheduler (cron, intervalles) | parseur cron 5 champs + `@every` + boucle de déclenchement, pause | `shopflow/cron.py`, `scheduler.py` |
| Backfill par partitions | 1 partition (jour/mois) = 1 run idempotent | `shopflow/backfill.py` |
| Métadonnées (SQL) | `shopflow_dag_runs`, `shopflow_task_instances`, `shopflow_events` | `shopflow/store.py` |
| CLI + interface web | `python -m shopflow ...` + page « Orchestrateur » | `shopflow/__main__.py`, `dashboard/` |

Seules bibliothèques utilisées par le moteur : bibliothèque standard Python + SQLAlchemy (accès base).

## 3. Structure

```
ShopPulse/
├── shopflow/                    # ORCHESTRATEUR MAISON (generique, reutilisable)
│   ├── dag.py engine.py scheduler.py cron.py backfill.py store.py errors.py config.py log.py __main__.py
├── shoppulse/                   # pipeline e-commerce
│   ├── dags.py                  # definition des 2 workflows avec ShopFlow
│   ├── tasks.py pipeline.py settings.py db.py contracts.py resilience.py ops.py context.py staging.py
│   ├── data_check.py init_db.py __main__.py
│   ├── ingestion/ (csv, flat, api, sql)  transform/ (etl, elt)  streaming/ (producer, consumer)  api/mock_api.py
├── dashboard/                   # console Streamlit multi-pages
│   ├── Home.py common.py
│   └── pages/ 1_Batch_et_KPI.py 2_Sources.py 3_Streaming.py 4_Orchestrateur.py 5_Qualite_et_Contrats.py 6_Logs.py
├── contracts/data_contracts.yaml   sql/00..02_*.sql   demos/demo.py   tests/   .streamlit/config.toml
├── docker-compose.yml  Dockerfile  requirements.txt  requirements-dev.txt  .env.example
└── data/raw/                    # <-- VOS CSV Olist
```

## 4. Installation (Windows, PowerShell, VS Code)

```powershell
cd ShopPulse
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -U -r requirements.txt
copy .env.example .env
docker compose up -d                 # PostgreSQL (port 5433)
python -m shoppulse init-db
python -m shoppulse check-data       # fichiers, colonnes, couverture referentielle
```

## 5. Lancement

```powershell
python -m shoppulse api                                   # terminal 2 : API REST simulee (:8000)
python -m shopflow list                                   # les workflows
python -m shopflow graph shoppulse_batch                  # niveaux paralleles + dependances
python -m shopflow run shoppulse_batch --start 2017-01-01 --end 2017-03-31
python -m shopflow backfill shoppulse_batch --start 2017-01-01 --end 2017-12-31
python -m shopflow status shoppulse_batch                 # etat des runs et des taches
python -m shopflow scheduler                              # planificateur (terminal 3)
python -m shopflow pause shoppulse_streaming              # / unpause
python -m shoppulse batch --start 2017-01-01 --end 2017-01-31   # raccourci equivalent
streamlit run dashboard/Home.py                           # console multi-pages
```

## 6. Démonstrations et tests

```powershell
python demos/demo.py --all     # 14 demos + matrice PASS/FAIL  (14 = orchestrateur ShopFlow)
pip install -r requirements-dev.txt ; pytest     # 38 tests
```

| # | Exigence | Preuve | Démo |
|---|---|---|---|
| 1 | Batch | `shoppulse/dags.py` (DAG mensuel) | 1 |
| 2 | Streaming simulé | `streaming/producer.py`, `consumer.py` | 2 |
| 3 | Découplage CSV / fichier plat | staging + manifestes | 3 |
| 4 | Contrats entre tâches | `contracts.py`, `verify_manifest` dans chaque tâche | 4 |
| 5 | Idempotence | UPSERT + runs ShopFlow | 5 |
| 6 | Panne + reprise | `SHOPPULSE_FAIL_AT`, reprise ShopFlow | 6 |
| 7 | ETL et ELT | `transform/etl.py`, `elt.py`, `sql/02_elt_transform.sql` | 7 |
| 8 | API REST | `api_ingest.py`, `mock_api.py` | 8 |
| 9 | Base SQL | `sql_ingest.py` (watermark) | 9 |
| 10 | UPSERT | `db.upsert_df`, SQL `ON CONFLICT` | 10 |
| 11 | Logging | `logger.py`, `shopflow_events`, `ops_events` | 11 |
| 12 | Background scheduling | `shopflow/scheduler.py` | 12 |
| 13 | Retry / Timeout / Backfill | `shopflow/engine.py`, `backfill.py` | 13 |
| + | Orchestrateur maison | `shopflow/` | 14 |

## 7. Limites connues
- Timeout de tâche : le thread n'est pas tué, on cesse seulement de l'attendre (limite Python).
- Un seul planificateur à la fois ; exécuteur à threads (pas de workers distribués).
- Dates en TEXT ISO-8601 (même SQL sur PostgreSQL et SQLite) ; le journal JSONL simule Kafka.
