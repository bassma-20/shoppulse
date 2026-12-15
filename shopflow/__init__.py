"""ShopFlow - mini-orchestrateur de workflows ecrit from scratch (alternative pedagogique a Airflow).

Fonctionnalites : DAG en Python, dependances (>>), tri topologique + detection de cycles, execution parallele,
etats de taches (queued/running/up_for_retry/success/failed/upstream_failed), Retry avec backoff, Timeout,
reprise apres panne, idempotence (runs deja reussis ignores), Backfill par partitions, planificateur
(cron / @every) integre, historique persistant (SQL), journal d'evenements et CLI.
Aucune dependance a Airflow, Celery, Prefect ou APScheduler : uniquement la bibliotheque standard + SQLAlchemy.
"""
from .backfill import backfill
from .dag import DAG, FlowContext, get_registry, load_dags
from .engine import Engine
from .errors import CycleError, NonRetryableError, TaskTimeout
from .scheduler import Scheduler
from .store import StateStore, get_store

__all__ = ["DAG", "Engine", "FlowContext", "Scheduler", "StateStore", "get_store", "backfill", "get_registry",
           "load_dags", "CycleError", "NonRetryableError", "TaskTimeout"]
__version__ = "1.0.0"
