# Automatic Fraud Detection

Real-time fraud detection pipeline using Apache Airflow, XGBoost, MLflow and PostgreSQL.

## Project goals

* Detect fraudulent transactions in real-time and send an email alert
* Send a daily report every morning with the previous day's transactions and frauds

## Stack

| Component | Technology |
|----|----|
| Orchestration | Apache Airflow 2.8.0 |
| ML Model | XGBoost 3.2.0 + Optuna |
| Experiment tracking | MLflow |
| Database | PostgreSQL 13 |
| Containerization | Docker Compose |
| Notifications | Gmail SMTP |

## Model performance

| Metric | Score |
|----|----|
| F1 (fraud) | 0.87 |
| Recall (fraud) | 0.90 |
| Precision (fraud) | 0.84 |

## Installation

**1. Clone and create folders**

```bash
git clone <repo-url>
cd fraud-detection
mkdir dags logs plugins models
```

**2. Create** `.env`

```
FRAUD_POSTGRES_USER=fraud_user
FRAUD_POSTGRES_PASSWORD=your_password
FRAUD_POSTGRES_DB=fraud_db
AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com
AIRFLOW__SMTP__SMTP_USER=your_email@gmail.com
AIRFLOW__SMTP__SMTP_PASSWORD=your_app_password
AIRFLOW__SMTP__SMTP_PORT=587
AIRFLOW__SMTP__SMTP_MAIL_FROM=your_email@gmail.com
AIRFLOW__SMTP__SMTP_SSL=False
AIRFLOW__SMTP__SMTP_STARTTLS=True
```

**3. Train the model**

Run `fraud_detection.ipynb` — this generates `fraud_model.pkl` and `preprocessor.pkl` in `models/`.

**4. Launch**

```bash
docker-compose up airflow-init
docker-compose up --build
```

**5. Configure Airflow** at `http://localhost:8080` (login: `airflow` / `airflow`)

* **Admin → Connections** : add `fraud_postgres` (type Postgres, host `fraud-postgres`, port 5432, schema `fraud_db`)
* **Admin → Variables** : add `ALERT_EMAIL` with your email

**6. Enable both DAGs** on the home page.


