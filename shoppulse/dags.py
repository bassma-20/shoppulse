"""Definition des workflows ShopPulse avec l'orchestrateur maison ShopFlow (equivalent des DAG Airflow)."""
from __future__ import annotations

from shopflow import DAG, FlowContext, NonRetryableError

from . import tasks as T
from .context import RunContext
from .contracts import ContractViolation, verify_manifest
from .logger import set_run_key
from .resilience import SimulatedCrash, maybe_fail
from .streaming import consumer, producer


def _batch_callable(name: str):
    spec = T.TASKS[name]

    def run(fctx: FlowContext):
        ctx = RunContext(fctx.params["start"], fctx.params["end"], tag=fctx.params.get("tag", ""))
        set_run_key(ctx.run_key)
        try:
            maybe_fail(name)                                   # panne simulee eventuelle
            for ds in spec.consumes:                           # contrat d'ENTREE
                verify_manifest(ctx.staging_dir, ds)
            rows = spec.func(ctx)
            for ds in spec.produces:                           # contrat de SORTIE
                verify_manifest(ctx.staging_dir, ds)
        except (ContractViolation, FileNotFoundError, SimulatedCrash) as exc:
            raise NonRetryableError(f"{type(exc).__name__}: {exc}") from exc   # erreur permanente : pas de retry
        return f"{rows} lignes"
    return run


batch_dag = DAG("shoppulse_batch", schedule="@monthly", partition="month", max_parallel=4,
                description="Pipeline batch ShopPulse (ETL + ELT), une partition par mois", tags=("batch",))
t = {n: batch_dag.task(n, fn=_batch_callable(n), retries=s.retries, retry_delay=1.0, timeout=s.timeout)
     for n, s in T.TASKS.items()}
t["check_data"] >> [t["extract_csv"], t["extract_flat"], t["extract_sql"], t["extract_api"]]
[t["extract_csv"], t["extract_flat"], t["extract_api"]] >> t["etl_transform_load"]
[t["extract_csv"], t["extract_sql"]] >> t["elt_load_raw"]
[t["etl_transform_load"], t["elt_load_raw"]] >> t["elt_transform"]


stream_dag = DAG("shoppulse_streaming", schedule="*/5 * * * *", partition="none", max_parallel=1,
                 description="Streaming simule : rafale du producteur puis consommation en micro-lot", tags=("streaming",))
produce_burst = stream_dag.task("produce_burst", fn=lambda c: f"{producer.produce(limit=200, duplicate_rate=0.02)} lignes emises",
                                retries=1, timeout=120)
consume_micro_batch = stream_dag.task("consume_micro_batch",
                                      fn=lambda c: str(consumer.consume(idle_timeout=1.5, poll=0.1)), retries=1, timeout=180)
produce_burst >> consume_micro_batch
