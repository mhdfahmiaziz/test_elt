from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException
from airflow import AirflowException

from helper.minio import CustomMinio
from datetime import timedelta

import pandas as pd


incremental_table = {
    "orders": "order_purchase_timestamp",
    "order_items": "shipping_limit_date",
    "customers": None,
    "products": None,
    "order_reviews": "review_answer_timestamp",
    "order_payments": None,
    "sellers": None,
    "geolocation": None,
    "product_category_name_translation": None,
}


class Extract:

    @staticmethod
    def _extract_source(table_name, incremental=False, **kwargs):

        try:
            pg_hook = PostgresHook(
                postgres_conn_id='source-database'
            )

            connection = pg_hook.get_conn()

            incremental_column = incremental_table.get(table_name)

            query = f"SELECT * FROM {table_name}"

            if incremental: #for check initial load

                # table supports incremental
                if incremental_column:

                    ds = kwargs['ds']

                    previous_day = (
                        pd.to_datetime(ds) - timedelta(days=1)
                    ).strftime("%Y-%m-%d")

                    query += f"""
                        WHERE {incremental_column}::DATE =
                        '{previous_day}'::DATE
                    """

                    object_name = (
                        f"/otten/{table_name}/"
                        f"{previous_day}.csv"
                    )

                # table does not support incremental
                else:
                    raise AirflowSkipException(
                        f"{table_name} does not support incremental load"
                    )

            # FULL LOAD
            else:

                object_name = f"/otten/{table_name}.csv"

            # EXTRACT
            df = pd.read_sql(query, connection)

            connection.close()

            if df.empty:
                raise AirflowSkipException(
                    f"{table_name} doesn't have new data"
                )

            CustomMinio._put_csv(
                df=df,
                bucket_name='extracted-data',
                object_name=object_name
            )

            print(
                f"Success extract {table_name} "
                f"with {len(df)} rows"
            )

        except AirflowSkipException as e:
            raise e

        except Exception as e:
            raise AirflowException(
                f"Error when extracting {table_name}: {str(e)}"
            )