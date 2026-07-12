"""
DAG: ecommerce_sales_pipeline
Pipeline d'industrialisation des ventes e-commerce.

Schéma attendu du fichier CSV source (colonnes minimales) :
date, produit, categorie, quantite, prix, montant, region, client, commande_id

La logique métier pure (pandas / pymongo) vit dans pipeline_logic.py, sans
dépendance à Airflow : ce fichier ne fait qu'orchestrer (sensors, branch,
XComs, trigger rules) et appeler cette logique.
"""
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

from pipeline_logic import (
    compute_quality,
    compute_global_kpis as _compute_global_kpis,
    compute_category_metrics,
    insert_report,
)

DATA_DIR = "/opt/airflow/data"
SOURCE_FILE = f"{DATA_DIR}/dataset.csv"
ERROR_FILE = f"{DATA_DIR}/errors.csv"
CLEAN_FILE = f"{DATA_DIR}/clean_dataset.csv"

MONGO_URI = "mongodb://mongodb:27017"
MONGO_DB = "ecommerce_analytics"
MONGO_COLLECTION = "sales_metrics"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def check_file_exists(**context):
    import os
    if not os.path.exists(SOURCE_FILE):
        raise FileNotFoundError(f"Fichier introuvable : {SOURCE_FILE}")
    return True


def check_file_not_empty(**context):
    df = pd.read_csv(SOURCE_FILE)
    context["ti"].xcom_push(key="file_empty", value=df.empty)
    return len(df)


def check_data_quality(**context):
    df = pd.read_csv(SOURCE_FILE)
    valid_rows, invalid_rows = compute_quality(df)

    invalid_rows.to_csv(ERROR_FILE, index=False)
    valid_rows.to_csv(CLEAN_FILE, index=False)

    ti = context["ti"]
    ti.xcom_push(key="nb_valid_rows", value=len(valid_rows))
    ti.xcom_push(key="nb_invalid_rows", value=len(invalid_rows))
    return {"valid": len(valid_rows), "invalid": len(invalid_rows)}


def branch_on_quality(**context):
    ti = context["ti"]
    file_empty = ti.xcom_pull(key="file_empty", task_ids="check_file_not_empty")
    nb_valid = ti.xcom_pull(key="nb_valid_rows", task_ids="check_data_quality")

    if file_empty:
        return "stop_pipeline_empty_file"
    if not nb_valid or nb_valid == 0:
        return "stop_pipeline_no_valid_data"
    return "load_data"


def load_data(**context):
    df = pd.read_csv(CLEAN_FILE)
    categories = sorted(df["categorie"].dropna().unique().tolist())
    return [{"categorie": c} for c in categories]


def compute_global_kpis(**context):
    df = pd.read_csv(CLEAN_FILE)
    metrics = _compute_global_kpis(df)
    context["ti"].xcom_push(key="global_metrics", value=metrics)
    return metrics


def analyze_category(categorie: str, **context):
    df = pd.read_csv(CLEAN_FILE)
    return compute_category_metrics(df, categorie)


def generate_final_report(**context):
    ti = context["ti"]
    metrics = ti.xcom_pull(key="global_metrics", task_ids="compute_global_kpis")
    nb_valid = ti.xcom_pull(key="nb_valid_rows", task_ids="check_data_quality")
    nb_invalid = ti.xcom_pull(key="nb_invalid_rows", task_ids="check_data_quality")

    category_results = ti.xcom_pull(task_ids="analyze_category_task")
    category_results = list(category_results) if category_results is not None else []

    report = {
        "execution_date": context["ds"],
        "dag_id": context["dag"].dag_id,
        "status": "success" if metrics else "partial",
        "global_metrics": metrics,
        "category_metrics": category_results,
        "quality": {
            "valid_rows": nb_valid,
            "invalid_rows": nb_invalid,
            "error_file": ERROR_FILE,
        },
    }
    ti.xcom_push(key="final_report", value=report)
    return report


def store_to_mongodb(**context):
    ti = context["ti"]
    report = ti.xcom_pull(key="final_report", task_ids="generate_final_report")
    if report is None:
        report = {
            "execution_date": context["ds"],
            "dag_id": context["dag"].dag_id,
            "status": "failed",
        }
    return insert_report(MONGO_URI, MONGO_DB, MONGO_COLLECTION, report)


def stop_empty_file(**context):
    print("Fichier vide : arrêt propre du pipeline.")


def stop_no_valid_data(**context):
    print("Aucune ligne valide : arrêt propre du pipeline.")


with DAG(
    dag_id="ecommerce_sales_pipeline",
    default_args=default_args,
    description="Pipeline d'analyse des ventes e-commerce",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ecommerce", "sales", "kpi"],
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath=SOURCE_FILE,
        poke_interval=30,
        timeout=60 * 10,
        mode="poke",
    )

    check_exists = PythonOperator(
        task_id="check_file_exists",
        python_callable=check_file_exists,
    )

    check_not_empty = PythonOperator(
        task_id="check_file_not_empty",
        python_callable=check_file_not_empty,
    )

    check_quality = PythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
    )

    branch = BranchPythonOperator(
        task_id="branch_on_quality",
        python_callable=branch_on_quality,
    )

    stop_pipeline_empty_file = PythonOperator(
        task_id="stop_pipeline_empty_file",
        python_callable=stop_empty_file,
    )

    stop_pipeline_no_valid_data = PythonOperator(
        task_id="stop_pipeline_no_valid_data",
        python_callable=stop_no_valid_data,
    )

    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data,
    )

    compute_kpis = PythonOperator(
        task_id="compute_global_kpis",
        python_callable=compute_global_kpis,
    )

    analyze_category_per_category = PythonOperator.partial(
        task_id="analyze_category_task",
        python_callable=analyze_category,
    ).expand(op_kwargs=load.output)

    generate_report = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_final_report,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    store_mongo = PythonOperator(
        task_id="store_to_mongodb",
        python_callable=store_to_mongodb,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    wait_for_file >> check_exists >> check_not_empty >> check_quality >> branch
    branch >> stop_pipeline_empty_file
    branch >> stop_pipeline_no_valid_data
    branch >> load >> compute_kpis >> analyze_category_per_category >> generate_report
    [stop_pipeline_empty_file, stop_pipeline_no_valid_data, generate_report] >> store_mongo