import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402
import yaml  # noqa: E402

from common import PALETTE, bars, chart, flow_store, kpi_row, q, setup  # noqa: E402
from shoppulse import settings  # noqa: E402

setup("Qualite des donnees & contrats", "Contrats YAML, manifestes SHA-256 entre taches, quarantaine des lignes invalides", "shield")
runs = flow_store().list_runs("shoppulse_batch", 100)
key = None
if runs:
    rid = st.selectbox("Run analyse", [r["run_id"] for r in runs], format_func=lambda x: x.split("__", 1)[1])
    key = "batch_" + rid.split("__", 1)[1]
dq = q("SELECT dataset, rows_in, rows_valid, rows_rejected FROM ops_dq_results WHERE run_key = :k", k=key or "")
kpi_row([
    {"label": "Lignes lues", "value": float(dq["rows_in"].sum()) if len(dq) else 0, "fmt": "int" if len(dq) else "text", "text": "-", "sub": "tous datasets", "accent": PALETTE[0]},
    {"label": "Lignes valides", "value": float(dq["rows_valid"].sum()) if len(dq) else 0, "fmt": "int" if len(dq) else "text", "text": "-", "sub": "stagees", "accent": PALETTE[2]},
    {"label": "Rejetees", "value": float(dq["rows_rejected"].sum()) if len(dq) else 0, "fmt": "int" if len(dq) else "text", "text": "-", "sub": "mises en quarantaine", "accent": PALETTE[4]},
], height=140)
t1, t2, t3 = st.tabs(["Qualite par dataset", "Contrats de donnees", "Contrats entre taches"])
with t1:
    if len(dq):
        dq["taux_rejet"] = (dq["rows_rejected"] / dq["rows_in"].clip(lower=1))
        chart(bars(dq, "taux_rejet", "dataset", horizontal=True, color=PALETTE[4], color2=PALETTE[3], title="Taux de rejet par dataset",
                   height=32 * len(dq) + 50, tooltip=["dataset", "rows_in", "rows_rejected", "taux_rejet"], x_title="Taux de rejet"))
        qd = settings.QUARANTINE_DIR / key
        files = sorted(qd.glob("*_rejects.csv")) if qd.exists() else []
        if files:
            pick = st.selectbox("Fichier de quarantaine", [p.name for p in files])
            st.dataframe(pd.read_csv(qd / pick, nrows=100), width="stretch", height=240)
        else:
            st.success("Aucune ligne en quarantaine pour ce run.")
with t2:
    contracts = yaml.safe_load(Path(settings.CONTRACTS_FILE).read_text(encoding="utf-8"))["datasets"]
    ds = st.selectbox("Dataset", list(contracts))
    cc = contracts[ds]
    st.caption(f"Source : {cc.get('file', cc.get('source'))} - cle primaire : {cc['primary_key'] or 'aucune'}")
    st.dataframe(pd.DataFrame([{"colonne": k, "type": v["type"], "nullable": v.get("nullable", True),
                                "regles": ", ".join(f"{a}={v[a]}" for a in ("allowed", "min", "max") if a in v)} for k, v in cc["columns"].items()]),
                 width="stretch", hide_index=True)
with t3:
    stg = settings.STAGING_DIR / key if key else None
    mfs = sorted(stg.glob("*.manifest.json")) if stg and stg.exists() else []
    if mfs:
        st.dataframe(pd.DataFrame([{k: v for k, v in json.loads(p.read_text()).items() if k in ("dataset", "producer", "rows", "rejected", "schema_version", "sha256", "created_at")} for p in mfs])
                     .assign(sha256=lambda d: d["sha256"].str[:16]), width="stretch", hide_index=True)
        st.caption("Chaque tache productrice publie un manifeste ; la tache consommatrice le verifie (fichier, SHA-256, schema) avant de lire.")
    else:
        st.info("Aucun manifeste pour ce run.")
