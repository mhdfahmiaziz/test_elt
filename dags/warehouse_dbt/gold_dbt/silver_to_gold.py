from datetime import datetime
from airflow.datasets import Dataset
from helper.callbacks.slack_notifier import slack_notifier

from cosmos.config import ProjectConfig, ProfileConfig, RenderConfig
from cosmos.profiles.postgres import PostgresUserPasswordProfileMapping
from cosmos import DbtDag

import os

DBT_PROJECT_PATH = f"{os.environ['AIRFLOW_HOME']}/dags/warehouse_dbt/gld_dbt"

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
    project_name="silver_to_gold"
)

profile_config = ProfileConfig(
    profile_name="warehouse",
    target_name="warehouse",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id='warehouse',
        profile_args={"schema": "gld"}
    )
)

dag = DbtDag(
    dag_id="bronze_to_silver",
    schedule=[
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_customers"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_orders"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_geolocation"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_products"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_order_reviews"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_order_payments"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_order_items"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_product_category_name_translation"),
        Dataset("postgres://warehouse-db:5432/warehouse.slv.slv_sellers"),
    ],
    catchup=False,
    start_date=datetime(2024, 10, 1),
    project_config=project_config,
    profile_config=profile_config,
    render_config=RenderConfig(
        dbt_executable_path="/opt/airflow/dbt_venv/bin",
        emit_datasets=True
    ),
    default_args={
        'on_failure_callback': slack_notifier
    }
)