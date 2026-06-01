import json
import logging
import joblib
import requests
import numpy as np
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.models import Variable



def _take_transaction(ti):
    # Call the API and retrieve a transaction
    url = "https://sdacelo-real-time-fraud-detection.hf.space/current-transactions"
    response = requests.get(url)
    data = json.loads(response.json()) # Because API return a JSON in a string
    df       = pd.DataFrame(data["data"], columns=data["columns"])
    ti.xcom_push(key="transaction", value=df.to_dict())


# Prediction 
def _predict(ti):
    # Loading model 
    model = joblib.load("/opt/airflow/models/fraud_model.pkl")
    preprocessor = joblib.load("/opt/airflow/models/preprocessor.pkl")
    # retrieve the transaction
    transaction_dict = ti.xcom_pull(task_ids="take_transaction", key="transaction")
    df = pd.DataFrame(transaction_dict)

    # Feature enginerring 
    df["hour"]     = pd.to_datetime(df["current_time"], unit="ms").dt.hour
    df["age"]      = (pd.to_datetime("today") - pd.to_datetime(df["dob"])).dt.days // 365
    df["distance"] = np.sqrt((df["lat"] - df["merch_lat"])**2 + (df["long"] - df["merch_long"])**2)
    df["unix_time"] = df["current_time"]  # different name 

    # Drop useless columns 
    cols_to_drop = ["cc_num", "merchant", "first", "last", "street",
                    "city", "job", "dob", "trans_num", "current_time",
                    "is_fraud", "state", "zip"]
    df = df.drop(columns=cols_to_drop, errors="ignore")

    # Prediction
    X = preprocessor.transform(df)
    prediction = int(model.predict(X)[0])
    probability = float(model.predict_proba(X)[0][1])

    logging.info(f"Prediction : {prediction} — Probability fraude : {probability:.4f}")

    ti.xcom_push(key="prediction",  value=prediction)
    ti.xcom_push(key="probability", value=probability)
    ti.xcom_push(key="amount",      value=float(df["amt"].values[0]))
    ti.xcom_push(key="category",    value=str(df["category"].values[0]))


# Save in PostgreSQL 
def _save_to_postgres(ti):
    prediction  = ti.xcom_pull(task_ids="predict", key="prediction")
    probability = ti.xcom_pull(task_ids="predict", key="probability")
    amount      = ti.xcom_pull(task_ids="predict", key="amount")
    category    = ti.xcom_pull(task_ids="predict", key="category")

    # Connect 
    hook = PostgresHook(postgres_conn_id="fraud_postgres")
    conn = hook.get_conn()

    # Write
    cur  = conn.cursor()
    cur.execute("""
        INSERT INTO transactions (transaction_time, amount, category, prediction, probability)
        VALUES (%s, %s, %s, %s, %s)
    """, (datetime.now(), amount, category, prediction, probability))

    conn.commit()
    cur.close()
    conn.close()

    logging.info("saved transaction")
    ti.xcom_push(key="prediction", value=prediction)

def _check_fraud(ti):
    prediction = ti.xcom_pull(task_ids="save_to_postgres", key="prediction")
    return "send_email" if prediction == 1 else "no_fraud"


# DAG 
with DAG(
    "realtime_fraud_detection",
    start_date=datetime(2024, 1, 1),
    schedule_interval="* * * * *",  # every minutes
    catchup=False
) as dag:

    create_table = PostgresOperator(
        task_id="create_table",
        postgres_conn_id="fraud_postgres",
        # Creating the table
        sql="""
            CREATE TABLE IF NOT EXISTS transactions (
                id               SERIAL PRIMARY KEY,
                transaction_time TIMESTAMP,
                amount           FLOAT,
                category         VARCHAR,
                prediction       INTEGER,
                probability      FLOAT,
                created_at       TIMESTAMP DEFAULT NOW()
            );
        """
    )

    take_transaction = PythonOperator(
        task_id="take_transaction",
        python_callable=_take_transaction
    )

    predict = PythonOperator(
        task_id="predict",
        python_callable=_predict
    )

    save_to_postgres = PythonOperator(
        task_id="save_to_postgres",
        python_callable=_save_to_postgres
    )

    # Alert email
    check_fraud = BranchPythonOperator(
    task_id="check_fraud",
    python_callable=_check_fraud
    )

    send_email = EmailOperator(
        task_id="send_email",
        to=Variable.get("ALERT_EMAIL"), 
        subject="fraud detected",
        html_content="<h3>A suspicious transaction has been detected.</h3>"
    )

    no_fraud = PythonOperator(
        task_id="no_fraud",
        python_callable=lambda: logging.info("non-suspicious transaction"),
        trigger_rule="one_success"
    )

    # Chaining
    create_table >> take_transaction >> predict >> save_to_postgres >> check_fraud
    check_fraud >> send_email
    check_fraud >> no_fraud