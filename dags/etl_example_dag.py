from datetime import datetime, timedelta
import os
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator


# Rutas base (asumiendo que ejecutas Airflow desde la raíz del repo)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_PATH = os.path.join(BASE_DIR, "data", "input", "customers.csv")
OUTPUT_PATH = os.path.join(BASE_DIR, "data", "output", "customers_clean.csv")


def extract(**context):
    """Lee el CSV de entrada y lo guarda en XCom como dict (lista de registros)."""
    df = pd.read_csv(INPUT_PATH)
    # Convertimos a registros para pasar por XCom (no se puede pasar un DataFrame directo)
    records = df.to_dict(orient="records")
    return records


def transform(**context):
    """Recibe los datos del extract, filtra mayores de 18 y devuelve los registros filtrados."""
    ti = context["ti"]
    records = ti.xcom_pull(task_ids="extract_task")

    df = pd.DataFrame(records)
    # Filtramos mayores de 18
    df_filtered = df[df["age"] >= 18]

    return df_filtered.to_dict(orient="records")


def load(**context):
    """Recibe los datos transformados y los guarda en el CSV de salida."""
    ti = context["ti"]
    records = ti.xcom_pull(task_ids="transform_task")

    df = pd.DataFrame(records)

    # Nos aseguramos de que exista la carpeta de salida
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)

    df.to_csv(OUTPUT_PATH, index=False)
    print(f"Archivo generado en: {OUTPUT_PATH}")


# Argumentos por defecto del DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="COURSE_etl_example_dag",
    default_args=default_args,
    description="DAG ETL sencillo: lee CSV, filtra mayores de 18 y guarda nuevo CSV",
    schedule_interval="@daily",      # o None si quieres lanzarlo solo manual
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "example"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
        provide_context=True,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform,
        provide_context=True,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load,
        provide_context=True,
    )

    # Definimos el flujo: extract -> transform -> load
    extract_task >> transform_task >> load_task
