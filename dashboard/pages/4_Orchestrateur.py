import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import altair as alt  # noqa: E402
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from common import PALETTE, STATE_COLOR, card, chart, dag_view, feed, flow_store, pill, run_strip, setup  # noqa: E402
from shopflow import Engine, Scheduler, backfill, load_dags  # noqa: E402
from shopflow.cron import Schedule  # noqa: E402

setup("Orchestrateur ShopFlow", "Moteur de workflows ecrit from scratch : DAG, dependances, parallelisme, Retry, Timeout, reprise, backfill, planificateur", "flow")
store, dags = flow_store(), load_dags()
engine = Engine(store)


@st.cache_resource
def embedded():
    return {"sched": None}


top = st.columns([2, 1, 1, 1, 1])
dag_id = top[0].selectbox("Workflow (DAG)", list(dags))
dag = dags[dag_id]
runs = store.list_runs(dag_id, 100)
paused = store.is_paused(dag_id)
card(top[1], "Planification", dag.schedule or "manuel", f"partition : {dag.partition}")
card(top[2], "Taches", len(dag.tasks), f"parallelisme max {dag.max_parallel}")
card(top[3], "Dernier run", runs[0]["state"] if runs else "-", runs[0]["run_id"].split("__", 1)[1][:22] if runs else "")
if top[4].toggle("En pause", value=paused, key=f"pause_{dag_id}") != paused:
    store.set_paused(dag_id, not paused); st.rerun()

st.markdown("##### Historique des derniers runs de ce workflow")
run_strip(runs, 40)
TAB = st.tabs(["Graphe & runs", "Grille (Grid)", "Gantt", "Declencher", "Planificateur", "Comparaison Airflow"])

# ------------------------------------------------------------------ Graphe & runs
with TAB[0]:
    if not runs:
        st.info("Aucun run pour ce DAG : utilisez l'onglet Declencher.")
    else:
        rid = st.selectbox("Run", [r["run_id"] for r in runs], format_func=lambda x: x.split("__", 1)[1])
        run = next(r for r in runs if r["run_id"] == rid)
        tis = pd.DataFrame(store.list_tis(rid))
        stt = dict(zip(tis["task_id"], tis["state"])) if len(tis) else {}
        st.markdown(f"Etat du run : {pill(run['state'])} &nbsp; declencheur : `{run['triggered_by']}` &nbsp; tentatives : `{run['attempts']}`", unsafe_allow_html=True)
        dag_view(dag, tis.to_dict("records") if len(tis) else [])
        st.caption("  ".join(f"{pill(x)}" for x in ("success", "running", "up_for_retry", "failed", "upstream_failed", "queued"))
                   + "  - survolez un noeud pour le detail (tentative, duree, resultat, erreur)", unsafe_allow_html=True)
        if len(tis):
            st.dataframe(tis[["task_id", "state", "attempt", "duration_s", "result", "error", "started_at"]], width="stretch")
        ev = pd.DataFrame(store.list_events(rid, 100))
        with st.expander("Journal de ce run", expanded=False):
            feed(ev.to_dict("records") if len(ev) else [], 10)

# ------------------------------------------------------------------ Grille
with TAB[1]:
    if runs:
        n = st.slider("Nombre de runs", 3, 30, 10)
        sel = runs[:n]
        rows = {}
        for r in sel:
            for ti in store.list_tis(r["run_id"]):
                rows.setdefault(ti["task_id"], {})[r["run_id"].split("__", 1)[1][-22:]] = ti["state"]
        grid = pd.DataFrame(rows).T.reindex([t for t in dag.topological_order()])
        st.dataframe(grid.fillna("").style.map(lambda v: f"background-color:{STATE_COLOR.get(v, '#0b1020')};color:white"), width="stretch")
        st.caption("Chaque colonne est un run (une partition), chaque ligne une tache : repere visuel des echecs et des reprises.")

# ------------------------------------------------------------------ Gantt
with TAB[2]:
    if runs:
        rid2 = st.selectbox("Run (Gantt)", [r["run_id"] for r in runs], format_func=lambda x: x.split("__", 1)[1], key="gantt")
        g = pd.DataFrame(store.list_tis(rid2))
        g = g[g["started_at"].notna() & g["finished_at"].notna()].copy()
        if len(g):
            g["debut"], g["fin"] = pd.to_datetime(g["started_at"], format="ISO8601"), pd.to_datetime(g["finished_at"], format="ISO8601")
            chart(alt.Chart(g).mark_bar(cornerRadius=8, height=24).encode(
                y=alt.Y("task_id:N", sort=dag.topological_order(), title=None), x=alt.X("debut:T", title="Temps"), x2="fin:T",
                color=alt.Color("state:N", scale=alt.Scale(domain=list(STATE_COLOR), range=list(STATE_COLOR.values()))),
                tooltip=["task_id", "state", "attempt", "duration_s"]).properties(height=36 * len(g) + 50, title="Chronologie d'execution : les barres qui se chevauchent = parallelisme"))
        else:
            st.info("Pas encore de tache terminee pour ce run.")

# ------------------------------------------------------------------ Declencher
with TAB[3]:
    st.markdown(f"**Declencher `{dag_id}`**")
    if dag.partition == "none":
        if st.button("Lancer un run maintenant", type="primary"):
            with st.spinner("Run en cours..."):
                r = engine.run(dag, {}, trigger="manual")
            (st.success if r["state"] == "success" else st.error)(f"{r['run_id']} : {r['state']}")
    else:
        w = st.columns(4)
        s_b, e_b = w[0].text_input("Debut", "2017-01-01"), w[1].text_input("Fin", "2017-03-31")
        tag = w[2].text_input("Suffixe de run (tag)", "ui")
        fail_at = w[3].selectbox("Simuler une panne a", ["(aucune)"] + list(dag.tasks))
        force = st.checkbox("Forcer (rejouer meme si deja reussi) - demontre l'idempotence")
        b = st.columns(3)
        if b[0].button("Executer / reprendre le run", type="primary", width="stretch"):
            if fail_at != "(aucune)":
                os.environ["SHOPPULSE_FAIL_AT"] = fail_at
            try:
                with st.spinner("Run en cours..."):
                    r = engine.run(dag, {"start": s_b, "end": e_b, "tag": tag}, f"{s_b}_{e_b}" + (f"_{tag}" if tag else ""), force=force)
                bad = [t for t, s in r["tasks"].items() if s != "success"]
                (st.success if r["state"] in ("success", "skipped") else st.error)(
                    f"{r['state']}" + (f" - taches en defaut : {bad}. Relancez sans panne : seules ces taches seront rejouees." if bad else ""))
            finally:
                os.environ.pop("SHOPPULSE_FAIL_AT", None)
        if b[1].button("Backfill mensuel", width="stretch"):
            with st.spinner("Backfill..."):
                res = backfill(engine, dag, s_b, e_b, force=force, tag=tag)
            st.success(" | ".join(f"{x['window'][0][:7]}: {x['state']}" for x in res))
        if b[2].button("Actualiser", width="stretch"):
            st.rerun()

# ------------------------------------------------------------------ Planificateur
with TAB[4]:
    e = embedded()
    running = e["sched"] is not None
    st.markdown(f"Planificateur integre a cette console : {pill('running' if running else 'queued')}", unsafe_allow_html=True)
    c = st.columns(3)
    every = c[0].selectbox("Frequence du DAG selectionne (demo)", ["(planification du DAG)", "@every 10s", "@every 30s", "@every 5m"])
    if c[1].button("Demarrer", disabled=running, width="stretch", type="primary"):
        ov = {} if every.startswith("(") else {dag_id: every}
        e["sched"] = Scheduler(engine, [dag], overrides=ov).start(); st.rerun()
    if c[2].button("Arreter", disabled=not running, width="stretch"):
        e["sched"].stop(wait=False); e["sched"] = None; st.rerun()
    st.markdown("**Prochaines echeances** (expression cron ecrite a la main, sans bibliotheque)")
    sched_expr = every if not every.startswith("(") else dag.schedule
    if sched_expr:
        s = Schedule(sched_expr); t = datetime.now(); nxt = []
        for _ in range(5):
            t = s.next_after(t); nxt.append(t.strftime("%Y-%m-%d %H:%M:%S"))
        st.code("\n".join(nxt), language="text")
    st.caption("En production : `python -m shopflow scheduler` dans un terminal dedie (un seul planificateur a la fois).")

# ------------------------------------------------------------------ comparaison
with TAB[5]:
    st.markdown("**ShopFlow vs Apache Airflow** - memes concepts, code 100 % maison")
    st.dataframe(pd.DataFrame([
        ("DAG en Python, dependances `>>`", "DAG(...), task(), a >> [b, c] >> d", "shopflow/dag.py"),
        ("Tri topologique, detection de cycles", "Algorithme de Kahn + CycleError", "shopflow/dag.py"),
        ("Executor parallele", "Threads + file de resultats, max_parallel", "shopflow/engine.py"),
        ("Etats de taches", "queued, running, up_for_retry, success, failed, upstream_failed", "shopflow/engine.py"),
        ("Retry + backoff, Timeout", "retries / retry_delay / retry_backoff / timeout par tache", "shopflow/engine.py"),
        ("Reprise apres panne, idempotence", "Etat persistant : taches success non rejouees, run success ignore", "shopflow/engine.py"),
        ("Scheduler (cron, intervalles)", "Parseur cron 5 champs + @every + boucle de declenchement", "shopflow/cron.py, scheduler.py"),
        ("Backfill par partitions", "Une partition (jour/mois) = un run idempotent", "shopflow/backfill.py"),
        ("Metadonnees (base SQL)", "Tables shopflow_dag_runs / task_instances / events", "shopflow/store.py"),
        ("Interface web + CLI", "Cette page + python -m shopflow", "dashboard/, shopflow/__main__.py"),
    ], columns=["Fonction Airflow", "Equivalent ShopFlow", "Fichier"]), width="stretch", hide_index=True)
