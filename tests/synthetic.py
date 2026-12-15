"""Generateur de donnees SYNTHETIQUES au format exact du dataset Olist (memes noms de fichiers et de colonnes),
coherentes entre elles (cles etrangeres valides) avec quelques lignes volontairement invalides.
Utilise uniquement par les tests ; ne touche jamais a vos vrais fichiers."""
from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

CATS = ["beleza_saude", "informatica_acessorios", "cama_mesa_banho", "esporte_lazer", "brinquedos"]
STATES = ["SP", "RJ", "MG", "RS"]


def _id(prefix: str, i: int) -> str:
    return hashlib.md5(f"{prefix}{i}".encode()).hexdigest()


def generate(raw_dir: Path, n_orders: int = 300, seed: int = 1) -> None:
    rng = np.random.RandomState(seed)
    raw_dir = Path(raw_dir); raw_dir.mkdir(parents=True, exist_ok=True)
    n_cust, n_prod, n_sell = n_orders, 60, 10
    cust = pd.DataFrame({"customer_id": [_id("c", i) for i in range(n_cust)],
                         "customer_unique_id": [_id("u", i) for i in range(n_cust)],
                         "customer_zip_code_prefix": rng.choice(["1037", "2000", "3000", "4000"], n_cust),
                         "customer_city": "sao paulo", "customer_state": rng.choice(STATES, n_cust)})
    cust.to_csv(raw_dir / "olist_customers_dataset.csv", index=False)
    geo = pd.DataFrame({"geolocation_zip_code_prefix": rng.choice(["1037", "2000", "3000", "4000"], 80),
                        "geolocation_lat": rng.uniform(-30, -5, 80), "geolocation_lng": rng.uniform(-60, -40, 80),
                        "geolocation_city": "sao paulo", "geolocation_state": "SP"})
    geo.to_csv(raw_dir / "olist_geolocation_dataset.csv", index=False)
    sell = pd.DataFrame({"seller_id": [_id("s", i) for i in range(n_sell)],
                         "seller_zip_code_prefix": rng.choice(["1037", "2000"], n_sell),
                         "seller_city": "campinas", "seller_state": rng.choice(STATES, n_sell)})
    sell.to_csv(raw_dir / "olist_sellers_dataset.csv", index=False)
    prod = pd.DataFrame({"product_id": [_id("p", i) for i in range(n_prod)],
                         "product_category_name": rng.choice(CATS + [None], n_prod),
                         "product_name_lenght": rng.randint(20, 60, n_prod),
                         "product_description_lenght": rng.randint(100, 900, n_prod),
                         "product_photos_qty": rng.randint(1, 6, n_prod),
                         "product_weight_g": rng.randint(100, 5000, n_prod),
                         "product_length_cm": rng.randint(10, 60, n_prod),
                         "product_height_cm": rng.randint(5, 40, n_prod),
                         "product_width_cm": rng.randint(5, 40, n_prod)})
    prod.to_csv(raw_dir / "olist_products_dataset.csv", index=False)
    pd.DataFrame({"product_category_name": CATS[:4],
                  "product_category_name_english": ["health_beauty", "computers_accessories", "bed_bath_table",
                                                    "sports_leisure"]}
                 ).to_csv(raw_dir / "product_category_name_translation.csv", index=False)

    base = datetime(2017, 1, 1)
    f = lambda d: d.strftime("%Y-%m-%d %H:%M:%S")  # noqa: E731
    rows = []
    for i in range(n_orders):
        purchase = base + timedelta(days=int(rng.randint(0, 150)), hours=int(rng.randint(0, 24)))
        status = rng.choice(["delivered"] * 8 + ["shipped", "canceled"])
        approved = purchase + timedelta(hours=2)
        carrier = purchase + timedelta(days=2)
        delivered = purchase + timedelta(days=int(rng.randint(5, 25))) if status == "delivered" else None
        rows.append({"order_id": _id("o", i), "customer_id": cust.customer_id[i], "order_status": status,
                     "order_purchase_timestamp": f(purchase), "order_approved_at": f(approved),
                     "order_delivered_carrier_date": f(carrier),
                     "order_delivered_customer_date": f(delivered) if delivered else None,
                     "order_estimated_delivery_date": f(purchase + timedelta(days=15))})
    orders = pd.DataFrame(rows)
    orders.loc[0, "order_status"] = None   # ligne invalide -> quarantaine
    orders.to_csv(raw_dir / "olist_orders_dataset.csv", index=False)

    items = []
    for i, o in orders.iterrows():
        for k in range(1, int(rng.randint(1, 3)) + 1):
            items.append({"order_id": o.order_id, "order_item_id": k, "product_id": prod.product_id[rng.randint(n_prod)],
                          "seller_id": sell.seller_id[rng.randint(n_sell)],
                          "shipping_limit_date": f(datetime.fromisoformat(o.order_purchase_timestamp) + timedelta(days=4)),
                          "price": round(float(rng.uniform(10, 300)), 2), "freight_value": round(float(rng.uniform(5, 40)), 2)})
    items = pd.DataFrame(items)
    items.loc[1, "price"] = -5.0           # ligne invalide
    items.to_csv(raw_dir / "olist_order_items_dataset.csv", index=False)

    pays = []
    for o in orders.itertuples():
        total = items.loc[items.order_id == o.order_id, "price"].sum()
        pays.append({"order_id": o.order_id, "payment_sequential": 1,
                     "payment_type": rng.choice(["credit_card", "boleto", "voucher"]),
                     "payment_installments": int(rng.randint(1, 6)), "payment_value": round(float(abs(total)), 2)})
    pd.DataFrame(pays).to_csv(raw_dir / "olist_order_payments_dataset.csv", index=False)

    rev = pd.DataFrame({"review_id": [_id("r", i) for i in range(n_orders)], "order_id": orders.order_id,
                        "review_score": rng.randint(1, 6, n_orders), "review_comment_title": None,
                        "review_comment_message": "tres bien, merci\nlivraison ok",
                        "review_creation_date": "2017-06-01 00:00:00", "review_answer_timestamp": "2017-06-02 10:00:00"})
    rev = pd.concat([rev, rev.head(3)])    # doublons de cle -> rejetes
    rev.to_csv(raw_dir / "olist_order_reviews_dataset.csv", index=False)
