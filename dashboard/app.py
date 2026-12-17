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


st.title("FraudStream : détection de fraude par carte bancaire en temps réel")


@st.fragment(run_every=REFRESH_SECONDS)
def live_section():
    summary = query("""
        SELECT count(*) AS scored, count(*) FILTER (WHERE is_alert) AS alerts,
               count(*) FILTER (WHERE is_alert AND is_fraud = 1) AS confirmed,
               count(*) FILTER (WHERE is_fraud = 1) AS frauds,
               round(avg(extract(epoch FROM (stored_at - ingested_at)))::numeric, 2) AS latency_s,
               max(stored_at) AS last_update
        FROM predictions""").iloc[0]
    cols = st.columns(5)
    cols[0].metric("Transactions notées", f"{int(summary.scored):,}".replace(",", " "))
    cols[1].metric("Alertes", f"{int(summary.alerts):,}".replace(",", " "))
    precision = summary.confirmed / summary.alerts if summary.alerts else 0
    recall = summary.confirmed / summary.frauds if summary.frauds else 0
    cols[2].metric("Alertes confirmées", f"{precision:.0%}")
    cols[3].metric("Fraudes détectées", f"{recall:.0%}")
    cols[4].metric("Délai moyen Kafka → base", f"{summary.latency_s or 0} s")

    left, right = st.columns(2)
    with left:
        st.subheader("Transactions notées par minute")
        latency = query("SELECT minute, events, avg_latency_s FROM stream_latency ORDER BY minute DESC LIMIT 30")
        if not latency.empty:
            st.bar_chart(latency.set_index("minute")[["events"]])
    with right:
        st.subheader("Alertes par canal")
        by_channel = query("""
            SELECT channel, count(*) AS alerts FROM predictions WHERE is_alert
            GROUP BY channel ORDER BY alerts DESC""")
        if not by_channel.empty:
            st.bar_chart(by_channel.set_index("channel"))

    st.subheader("Dernières alertes")
    st.dataframe(query("""
        SELECT transaction_id, user_id, card_id, event_time, amount, channel, merchant_city, merchant_state, mcc,
               new_mcc, fraud_probability, scored_at
        FROM alerts ORDER BY scored_at DESC, fraud_probability DESC LIMIT 15"""),
        use_container_width=True, hide_index=True)


live_section()

st.header("Indicateurs batch et modèle")
left, right = st.columns(2)
with left:
    if table_exists("kpi_fraud_by_channel"):
        st.subheader("Taux de fraude par canal (historique)")
        st.dataframe(query("SELECT channel, transactions, frauds, fraud_rate_pct FROM kpi_fraud_by_channel"),
                     use_container_width=True, hide_index=True)
with right:
    if table_exists("model_metrics"):
        st.subheader("Comparaison et réglage du modèle")
        st.dataframe(query("SELECT stage, technique, params, pr_auc, precision, recall, f1 FROM model_metrics"),
                     use_container_width=True, hide_index=True)
