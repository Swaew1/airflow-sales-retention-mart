import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

http_conn = HttpHook.get_connection("http_conn_id")
API_KEY = http_conn.extra_dejson.get("api_key")
BASE_URL = http_conn.host

POSTGRES_CONN_ID = "postgresql_de"

API_NICKNAME = Variable.get("REPORT_API_NICKNAME", default_var="analytics_user")
API_COHORT = Variable.get("REPORT_API_COHORT", default_var="1")
S3_BASE_URL = Variable.get("REPORT_S3_BASE_URL", default_var="https://storage.yandexcloud.net/sales-reports")

HEADERS = {
    "X-Nickname": API_NICKNAME,
    "X-Cohort": API_COHORT,
    "X-Project": "True",
    "X-API-KEY": API_KEY,
    "Content-Type": "application/x-www-form-urlencoded",
}


def generate_report(ti):
    response = requests.post(f"{BASE_URL}/generate_report", headers=HEADERS, timeout=30)
    response.raise_for_status()
    task_id = response.json()["task_id"]
    ti.xcom_push(key="task_id", value=task_id)


def get_report(ti):
    task_id = ti.xcom_pull(key="task_id")
    report_id = None

    for _ in range(20):
        response = requests.get(f"{BASE_URL}/get_report?task_id={task_id}", headers=HEADERS, timeout=30)
        response.raise_for_status()
        payload = response.json()
        if payload["status"] == "SUCCESS":
            report_id = payload["data"]["report_id"]
            break
        time.sleep(10)

    if not report_id:
        raise TimeoutError(f"Report generation timed out for task_id={task_id}")

    ti.xcom_push(key="report_id", value=report_id)


def get_increment(date, ti):
    report_id = ti.xcom_pull(key="report_id")
    response = requests.get(
        f"{BASE_URL}/get_increment?report_id={report_id}&date={date}T00:00:00",
        headers=HEADERS,
        timeout=30,
    )
    response.raise_for_status()

    increment_id = response.json()["data"]["increment_id"]
    if not increment_id:
        raise ValueError("Increment is empty. Check API response.")

    ti.xcom_push(key="increment_id", value=increment_id)


def upload_data_to_staging(filename, date, pg_table, pg_schema, ti):
    increment_id = ti.xcom_pull(key="increment_id")
    s3_url = f"{S3_BASE_URL}/cohort_{API_COHORT}/{API_NICKNAME}/project/{increment_id}/{filename}"
    local_filename = f"{date.replace('-', '')}_{filename}"

    response = requests.get(s3_url, timeout=60)
    response.raise_for_status()

    with open(local_filename, "wb") as f:
        f.write(response.content)

    try:
        df = pd.read_csv(local_filename)
        df = df.drop("id", axis=1)
        df = df.drop_duplicates(subset=["uniq_id"])

        if "status" not in df.columns:
            df["status"] = "shipped"

        postgres_hook = PostgresHook(POSTGRES_CONN_ID)
        engine = postgres_hook.get_sqlalchemy_engine()
        row_count = df.to_sql(pg_table, engine, schema=pg_schema, if_exists="append", index=False)
        print(f"{row_count} rows inserted into {pg_schema}.{pg_table}")
    finally:
        if os.path.exists(local_filename):
            os.remove(local_filename)


default_args = {
    "owner": "data_engineer",
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

business_dt = "{{ ds }}"

with DAG(
    dag_id="sales_retention_mart",
    default_args=default_args,
    description="Incremental ETL pipeline for sales and weekly customer retention data marts",
    schedule_interval="@daily",
    catchup=True,
    start_date=datetime.now(tz=timezone.utc) - timedelta(days=7),
    end_date=datetime.now(tz=timezone.utc) - timedelta(days=1),
    tags=["dwh", "sales", "retention", "postgresql"],
) as dag:
    generate_report_task = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report,
    )

    get_report_task = PythonOperator(
        task_id="get_report",
        python_callable=get_report,
    )

    get_increment_task = PythonOperator(
        task_id="get_increment",
        python_callable=get_increment,
        op_kwargs={"date": business_dt},
    )

    upload_user_order_inc = PythonOperator(
        task_id="upload_user_order_inc",
        python_callable=upload_data_to_staging,
        op_kwargs={
            "date": business_dt,
            "filename": "user_order_log_inc.csv",
            "pg_table": "user_order_log",
            "pg_schema": "staging",
        },
    )

    update_d_item = PostgresOperator(
        task_id="update_d_item",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="sql/mart.d_item.sql",
    )

    update_d_customer = PostgresOperator(
        task_id="update_d_customer",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="sql/mart.d_customer.sql",
    )

    update_d_city = PostgresOperator(
        task_id="update_d_city",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="sql/mart.d_city.sql",
    )

    update_f_sales = PostgresOperator(
        task_id="update_f_sales",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="sql/mart.f_sales.sql",
        parameters={"date": business_dt},
    )

    update_f_customer_retention = PostgresOperator(
        task_id="update_f_customer_retention",
        postgres_conn_id=POSTGRES_CONN_ID,
        sql="sql/mart.f_customer_retention.sql",
    )

    (
        generate_report_task
        >> get_report_task
        >> get_increment_task
        >> upload_user_order_inc
        >> [update_d_item, update_d_city, update_d_customer]
        >> update_f_sales
        >> update_f_customer_retention
    )
