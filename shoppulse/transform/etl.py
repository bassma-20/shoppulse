"""ETL : Extract (staging) -> Transform (pandas, EN DEHORS de la base) -> Load (UPSERT dans dw_*).

Produit : dw_dim_customer, dw_dim_product, dw_dim_seller, dw_fact_orders.
"""
from __future__ import annotations

import pandas as pd

from ..context import RunContext
from ..db import get_engine, upsert_df
from ..logger import get_logger
from ..staging import read_staging

log = get_logger("etl")


def _geo_centroids(geo: pd.DataFrame) -> pd.DataFrame:
    """Plusieurs milliers de points par prefixe postal -> 1 centroide par prefixe."""
    return (geo.groupby("geolocation_zip_code_prefix", as_index=False)
               .agg(lat=("geolocation_lat", "mean"), lng=("geolocation_lng", "mean")))


def build_dimensions(customers, sellers, products, translation, geo) -> dict[str, pd.DataFrame]:
    cent = _geo_centroids(geo)
    dim_c = (customers.merge(cent, how="left", left_on="customer_zip_code_prefix",
                             right_on="geolocation_zip_code_prefix")
             .rename(columns={"customer_zip_code_prefix": "zip_prefix", "customer_city": "city",
                              "customer_state": "state"})
             [["customer_id", "customer_unique_id", "zip_prefix", "city", "state", "lat", "lng"]])
    dim_s = (sellers.merge(cent, how="left", left_on="seller_zip_code_prefix",
                           right_on="geolocation_zip_code_prefix")
             .rename(columns={"seller_zip_code_prefix": "zip_prefix", "seller_city": "city",
                              "seller_state": "state"})
             [["seller_id", "zip_prefix", "city", "state", "lat", "lng"]])
    p = products.merge(translation, how="left", on="product_category_name")
    p["category_en"] = p["product_category_name_english"].fillna(p["product_category_name"]).fillna("unknown")
    p["volume_cm3"] = p["product_length_cm"] * p["product_height_cm"] * p["product_width_cm"]
    dim_p = p.rename(columns={"product_category_name": "category_pt", "product_weight_g": "weight_g",
                              "product_photos_qty": "photos_qty"})[
        ["product_id", "category_pt", "category_en", "weight_g", "volume_cm3", "photos_qty"]]
    return {"dw_dim_customer": dim_c, "dw_dim_seller": dim_s, "dw_dim_product": dim_p}


def build_fact_orders(orders, customers, payments, reviews, fx) -> pd.DataFrame:
    if orders.empty:
        return pd.DataFrame()
    pay = (payments.groupby("order_id")
           .agg(payment_value=("payment_value", "sum"), n_payments=("payment_sequential", "count"))
           .reset_index())
    main_type = (payments.sort_values(["order_id", "payment_value"], ascending=[True, False])
                 .drop_duplicates("order_id")[["order_id", "payment_type"]])
    rev = (reviews.assign(review_score=reviews["review_score"].astype("float64"))
           .groupby("order_id", as_index=False).agg(review_score=("review_score", "mean")))
    f = (orders.merge(customers[["customer_id", "customer_state"]], how="left", on="customer_id")
         .merge(pay, how="left", on="order_id").merge(main_type, how="left", on="order_id")
         .merge(rev, how="left", on="order_id"))

    # --- enrichissement API : taux BRL->EUR du jour d'achat (dernier taux connu, tolerance 10 j)
    f["purchase_dt"] = pd.to_datetime(f["order_purchase_timestamp"]).dt.normalize().astype("datetime64[ns]")
    rates = pd.DataFrame({"fx_dt": pd.to_datetime(fx["rate_date"]).astype("datetime64[ns]"),
                          "fx_brl_eur": fx["rate"].astype("float64")}).sort_values("fx_dt")
    f = pd.merge_asof(f.sort_values("purchase_dt"), rates, left_on="purchase_dt", right_on="fx_dt",
                      direction="backward", tolerance=pd.Timedelta(days=10))
    f["payment_value_eur"] = f["payment_value"] * f["fx_brl_eur"]

    # --- metriques de livraison
    purchase = pd.to_datetime(f["order_purchase_timestamp"])
    delivered = pd.to_datetime(f["order_delivered_customer_date"])
    estimated = pd.to_datetime(f["order_estimated_delivery_date"])
    f["delivery_days"] = ((delivered - purchase).dt.total_seconds() / 86400).round(2)
    f["delay_days"] = ((delivered - estimated).dt.total_seconds() / 86400).round(2)
    f["is_late"] = (f["delay_days"] > 0).astype("Int64").where(f["delay_days"].notna())
    f["purchase_date"] = f["order_purchase_timestamp"].str[:10]
    f["purchase_month"] = f["order_purchase_timestamp"].str[:7]
    f = f.rename(columns={"order_purchase_timestamp": "purchase_ts", "order_approved_at": "approved_ts",
                          "order_delivered_customer_date": "delivered_customer_ts",
                          "order_estimated_delivery_date": "estimated_delivery_ts"})
    return f[["order_id", "customer_id", "customer_state", "order_status", "purchase_ts", "purchase_date",
              "purchase_month", "approved_ts", "delivered_customer_ts", "estimated_delivery_ts",
              "payment_value", "payment_type", "n_payments", "fx_brl_eur", "payment_value_eur",
              "review_score", "delivery_days", "delay_days", "is_late"]]


def run_etl(ctx: RunContext) -> int:
    """Tache 'etl_transform_load'. Lit UNIQUEMENT le staging (decouplage des sources)."""
    rd = lambda name: read_staging(ctx, name)  # noqa: E731
    eng = get_engine("dw")
    dims = build_dimensions(rd("customers"), rd("sellers"), rd("products"), rd("translation"), rd("geolocation"))
    fact = build_fact_orders(rd("orders"), rd("customers"), rd("payments"), rd("reviews"), rd("fx_rates"))
    keys = {"dw_dim_customer": ["customer_id"], "dw_dim_seller": ["seller_id"], "dw_dim_product": ["product_id"]}
    total = 0
    for table, df in dims.items():
        res = upsert_df(eng, table, df, keys[table])
        log.info("ETL %s : %s", table, res)
        total += res["rows"]
    if not fact.empty:
        res = upsert_df(eng, "dw_fact_orders", fact, ["order_id"])
        log.info("ETL dw_fact_orders : %s", res)
        total += res["rows"]
    else:
        log.info("ETL : aucune commande dans la fenetre %s -> %s", ctx.start, ctx.end)
    return total
