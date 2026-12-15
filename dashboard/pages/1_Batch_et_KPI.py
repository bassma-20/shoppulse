import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import streamlit as st  # noqa: E402

from common import PALETTE, area, bars, chart, donut, kpi_row, q, setup  # noqa: E402

setup("Batch & KPI", "Resultats du pipeline batch : ETL (dw_fact_orders) et ELT (marts SQL)", "chart")
m = q("SELECT * FROM mart_orders_monthly ORDER BY month")
if m.empty:
    st.info("Aucune donnee : lancez un run depuis la page Orchestrateur (ou `python -m shoppulse batch`).")
    st.stop()
months = m["month"].tolist()
lo, hi = st.select_slider("Periode analysee", options=months, value=(months[0], months[-1]))
f = m[(m["month"] >= lo) & (m["month"] <= hi)]
kpi_row([
    {"label": "Commandes", "value": float(f["orders"].sum()), "fmt": "int", "sub": f"{len(f)} mois", "spark": f["orders"].tolist(), "accent": PALETTE[0]},
    {"label": "CA (BRL)", "value": float(f["revenue_brl"].sum()), "fmt": "int", "sub": "paiements", "spark": f["revenue_brl"].tolist(), "accent": PALETTE[1]},
    {"label": "CA (EUR)", "value": float(f["revenue_eur"].sum()), "fmt": "int", "sub": "converti via API REST", "spark": f["revenue_eur"].tolist(), "accent": PALETTE[2]},
    {"label": "Note moyenne", "value": float(f["avg_review"].mean()) if f["avg_review"].notna().any() else 0, "fmt": "dec2" if f["avg_review"].notna().any() else "text",
     "text": "n/a", "sub": "sur 5", "accent": PALETTE[3]},
    {"label": "Taux de retard", "value": float(f["late_rate"].mean()) if f["late_rate"].notna().any() else 0, "fmt": "pct" if f["late_rate"].notna().any() else "text",
     "text": "n/a", "sub": "livraisons tardives", "spark": f["late_rate"].fillna(0).tolist(), "accent": PALETTE[4]},
])

t1, t2, t3 = st.tabs(["Commandes & CA", "Ventes par categorie", "Stock"])
with t1:
    l, r = st.columns(2)
    with l:
        chart(bars(f, "month", "orders", title="Commandes par mois", tooltip=["month", "orders", "revenue_brl"], y_title="Commandes"))
    with r:
        rev = f.melt("month", ["revenue_brl", "revenue_eur"], "devise", "ca")
        chart(area(rev, "month", "ca", color_field="devise", title="CA : BRL vs EUR", tooltip=["month", "devise", "ca"], y_title="CA"))
    l, r = st.columns(2)
    stt = q("SELECT order_status, COUNT(*) AS n FROM dw_fact_orders GROUP BY order_status")
    with l:
        chart(donut(stt, "n", "order_status", title="Commandes par statut"))
    with r:
        chart(area(f, "month", "late_rate", color=PALETTE[4], title="Retards de livraison", fmt="%", y_title="Taux de retard", tooltip=["month", "late_rate"], height=280))
with t2:
    top = st.slider("Nombre de categories", 3, 20, 10)
    cat = q("SELECT category_en, SUM(revenue) AS revenue, SUM(items_sold) AS items FROM mart_sales_monthly_category GROUP BY category_en ORDER BY revenue DESC LIMIT :n", n=top)
    if len(cat):
        chart(bars(cat, "revenue", "category_en", horizontal=True, color=PALETTE[1], color2=PALETTE[5], title="Top categories par CA",
                   height=34 * len(cat) + 50, tooltip=["category_en", "revenue", "items"], x_title="CA"))
    st.markdown("**Top vendeurs**")
    st.dataframe(q("SELECT seller_id, seller_state, items_sold, revenue FROM mart_seller_performance ORDER BY revenue DESC LIMIT 15"), width="stretch")
with t3:
    inv = q("SELECT * FROM mart_inventory_alerts")
    if len(inv):
        sel = st.multiselect("Niveau d'alerte", ["OK", "LOW", "OUT"], default=["LOW", "OUT"])
        g = inv.groupby("alert_level").size()
        kpi_row([{"label": f"Stock {lvl}", "value": int(g.get(lvl, 0)), "fmt": "int", "sub": "produits", "accent": c}
                 for lvl, c in (("OK", PALETTE[2]), ("LOW", PALETTE[3]), ("OUT", PALETTE[4]))], height=130)
        st.dataframe(inv[inv["alert_level"].isin(sel)].sort_values("stock_qty")[["product_id", "warehouse", "category_en", "stock_qty", "reorder_level", "alert_level"]].head(300),
                     width="stretch", height=320)
