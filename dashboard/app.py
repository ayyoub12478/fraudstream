"""Tableau de bord FraudStream (Streamlit) : alertes en temps réel, délai de traitement et indicateurs batch.

Les données sont relues dans PostgreSQL toutes les 5 secondes.
"""
import os

import pandas as pd
import psycopg2
import streamlit as st

REFRESH_SECONDS = 5

st.set_page_config(page_title="FraudStream", layout="wide")


def query(sql: str) -> pd.DataFrame:
    with psycopg2.connect(host=os.environ.get("POSTGRES_HOST", "postgres"), port=5432,
                          dbname=os.environ.get("POSTGRES_DB", "fraudstream"),
                          user=os.environ.get("POSTGRES_USER", "fraudstream"),
                          password=os.environ.get("POSTGRES_PASSWORD", "fraudstream")) as connection:
        return pd.read_sql_query(sql, connection)


def table_exists(name: str) -> bool:
    return bool(query(f"SELECT to_regclass('public.{name}') IS NOT NULL AS ok")["ok"][0])


st.title("FraudStream : détection de fraude bancaire en temps réel")


@st.fragment(run_every=REFRESH_SECONDS)
def live_section():
    summary = query("""
        SELECT count(*) AS scored, count(*) FILTER (WHERE is_alert) AS alerts,
               count(*) FILTER (WHERE is_alert AND is_fraud = 1) AS confirmed,
               round(avg(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS latency_s,
               max(stored_at) AS last_update
        FROM predictions""").iloc[0]
    cols = st.columns(5)
    cols[0].metric("Transactions notées", f"{int(summary.scored):,}".replace(",", " "))
    cols[1].metric("Alertes", f"{int(summary.alerts):,}".replace(",", " "))
    precision = summary.confirmed / summary.alerts if summary.alerts else 0
    cols[2].metric("Alertes confirmées", f"{precision:.1%}")
    cols[3].metric("Délai moyen Kafka → base", f"{summary.latency_s or 0} s")
    cols[4].metric("Dernière écriture", str(summary.last_update)[:19] if summary.last_update else "—")

    left, right = st.columns(2)
    with left:
        st.subheader("Débit et délai par minute")
        latency = query("SELECT minute, events, avg_latency_s FROM stream_latency ORDER BY minute DESC LIMIT 30")
        if not latency.empty:
            st.line_chart(latency.set_index("minute")[["events"]])
            st.line_chart(latency.set_index("minute")[["avg_latency_s"]])
    with right:
        st.subheader("Alertes par catégorie de commerçant")
        by_category = query("""
            SELECT merchant_category, count(*) AS alerts FROM predictions WHERE is_alert
            GROUP BY merchant_category ORDER BY alerts DESC""")
        if not by_category.empty:
            st.bar_chart(by_category.set_index("merchant_category"))

    st.subheader("Dernières alertes")
    st.dataframe(query("""
        SELECT transaction_id, customer_id, event_time, country, merchant_category, payment_method,
               transaction_amount, fraud_probability, scored_at
        FROM alerts ORDER BY scored_at DESC, fraud_probability DESC LIMIT 15"""),
        use_container_width=True, hide_index=True)


live_section()

st.header("Indicateurs batch et modèle")
left, right = st.columns(2)
with left:
    if table_exists("kpi_fraud_by_merchant_category"):
        st.subheader("Taux de fraude par catégorie (historique)")
        kpi = query("SELECT merchant_category, fraud_rate_pct FROM kpi_fraud_by_merchant_category")
        st.bar_chart(kpi.set_index("merchant_category"))
with right:
    if table_exists("model_metrics"):
        st.subheader("Comparaison et réglage du modèle")
        st.dataframe(query("SELECT stage, technique, params, pr_auc, f1 FROM model_metrics"),
                     use_container_width=True, hide_index=True)
