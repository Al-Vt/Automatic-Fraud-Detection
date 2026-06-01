import logging
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable


def _generate_report(ti):
    # Connexion with PostgreSQL
    hook = PostgresHook(postgres_conn_id="fraud_postgres")
    conn = hook.get_conn()

    # Retrieves all transactions from the previous day
    df = pd.read_sql("""
        SELECT *
        FROM transactions
        WHERE DATE(transaction_time) = CURRENT_DATE - INTERVAL '1 day'
    """, conn)
    conn.close()

    # Calculs
    total        = len(df)
    total_fraud  = df["prediction"].sum()
    total_amount = df["amount"].sum()
    fraud_amount = df[df["prediction"] == 1]["amount"].sum()

    logging.info(f"Rapport : {total} transactions, {total_fraud} fraudes")

    # Give statistiques to email
    ti.xcom_push(key="total",        value=int(total))
    ti.xcom_push(key="total_fraud",  value=int(total_fraud))
    ti.xcom_push(key="total_amount", value=round(float(total_amount), 2))
    ti.xcom_push(key="fraud_amount", value=round(float(fraud_amount), 2))


with DAG(
    "daily_fraud_report",
    start_date=datetime(2024, 1, 1),
    schedule="0 8 * * *",  # every morning at 8am
    catchup=False
) as dag:

    generate_report = PythonOperator(
        task_id="generate_report",
        python_callable=_generate_report
    )

    send_report = EmailOperator(
        task_id="send_report",
        to=Variable.get("ALERT_EMAIL"),
        subject="Daily fraud report",
        html_content="""
            <h2>Daily report</h2>
            <table>
                <tr><td><b>Total transactions</b></td><td>{{ ti.xcom_pull(task_ids='generate_report', key='total') }}</td></tr>
                <tr><td><b>Total fraudes</b></td><td>{{ ti.xcom_pull(task_ids='generate_report', key='total_fraud') }}</td></tr>
                <tr><td><b>Montant total</b></td><td>{{ ti.xcom_pull(task_ids='generate_report', key='total_amount') }} $</td></tr>
                <tr><td><b>Montant frauduleux</b></td><td>{{ ti.xcom_pull(task_ids='generate_report', key='fraud_amount') }} $</td></tr>
            </table>
        """
    )

    generate_report >> send_report