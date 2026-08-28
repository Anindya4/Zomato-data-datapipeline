from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator


DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT = "/opt/airflow/dbt/Zomato"


COPY_RAW = [
    "USE WAREHOUSE ZOMATO_WH",
    
    # FOOD
    "COPY INTO ZOMATO.RAW.FOOD "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/food "
    "ON_ERROR = 'CONTINUE'",

    # MENU
    "COPY INTO ZOMATO.RAW.MENU "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/menu "
    "ON_ERROR = 'CONTINUE'",

    # USERS
    "COPY INTO ZOMATO.RAW.USERS "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/users "
    "ON_ERROR = 'CONTINUE'",

    # RESTAURANTS
    "COPY INTO ZOMATO.RAW.RESTAURANTS "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/restaurants "
    "ON_ERROR = 'CONTINUE'",

    # ORDERS
    "COPY INTO ZOMATO.RAW.ORDERS "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/orders "
    "ON_ERROR = 'ABORT_STATEMENT'",

    # ORDER ITEMS
    "COPY INTO ZOMATO.RAW.ORDER_ITEMS "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/order-item "
    "ON_ERROR = 'ABORT_STATEMENT'",

    # REVIEWS
    "COPY INTO ZOMATO.RAW.REVIEWS "
    "FROM @ZOMATO.RAW.ZOMATO_RAW_STAGE/raw/reviews "
    "ON_ERROR = 'ABORT_STATEMENT'",

]

with DAG(
    dag_id="zomato_batch",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["zomato", "dbt", "snowflake"],
) as dag:

    reload_raw = SQLExecuteQueryOperator(
        task_id="reload_raw",
        conn_id="snowflake_default",
        sql=COPY_RAW,
        autocommit=True,
    )

    dbt_build_core = BashOperator(
        task_id="dbt_build_core",
        bash_command=(
            f"{DBT} build "
            f"--exclude tag:ai "
            f"--project-dir {DBT_PROJECT} "
            f"--profiles-dir {DBT_PROJECT}"
        ),
    )
    enrich_reviews = BashOperator(
            task_id="enrich_reviews",
            bash_command=f"python /opt/airflow/ai/enrich_reviews.py",
    )

    dbt_build_ai = BashOperator(
        task_id = "dbt_build_ai",
        bash_command=f"{DBT} build --select tag:ai --project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}"
    )
    reload_raw >> dbt_build_core >> enrich_reviews >> dbt_build_ai