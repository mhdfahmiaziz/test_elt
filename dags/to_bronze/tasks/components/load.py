from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException
from airflow import AirflowException

from helper.minio import CustomMinio

from sqlalchemy import create_engine, inspect, text
from pangres import upsert
from datetime import timedelta

import pandas as pd


class Load:

    @staticmethod
    def _map_dtype(dtype):

        dtype = str(dtype)

        if 'int' in dtype:
            return 'BIGINT'

        elif 'float' in dtype:
            return 'DOUBLE PRECISION'

        elif 'bool' in dtype:
            return 'BOOLEAN'

        elif 'datetime' in dtype:
            return 'TIMESTAMP'

        else:
            return 'TEXT'

    @staticmethod
    def _handle_schema_change(engine, df, schema, table_name):

        inspector = inspect(engine)

        # existing columns in postgres
        existing_columns = [
            col['name']
            for col in inspector.get_columns(
                table_name,
                schema=schema
            )
        ]

        # dataframe columns
        df_columns = df.columns.tolist()

        # detect new columns
        new_columns = [
            col for col in df_columns
            if col not in existing_columns
        ]

        if not new_columns:
            return

        with engine.begin() as conn:

            for column in new_columns:

                pg_dtype = Load._map_dtype(df[column].dtype)

                alter_query = f"""
                    ALTER TABLE {schema}.{table_name}
                    ADD COLUMN {column} {pg_dtype}
                """

                conn.execute(text(alter_query))

                print(
                    f"Added new column "
                    f"{column} {pg_dtype}"
                )

    @staticmethod
    def _load_data(table_name, incremental, **kwargs):

        try:

            date = kwargs.get('ds')
            table_pkey = kwargs.get('table_pkey')

            object_name = (
                f"/otten/{table_name}-"
                f"{(pd.to_datetime(date) - timedelta(days=1)).strftime('%Y-%m-%d')}.csv"
                if incremental
                else f"/otten/{table_name}.csv"
            )

            bucket_name = 'extracted-data'

            engine = create_engine(
                PostgresHook(
                    postgres_conn_id='warehouse'
                ).get_uri()
            )

            try:

                df = CustomMinio._get_dataframe(
                    bucket_name,
                    object_name
                )

                Load._handle_schema_change(
                    engine=engine,
                    df=df,
                    schema='brz',
                    table_name=table_name
                )

                df = df.set_index(
                    table_pkey[table_name]
                )

                upsert(
                    con=engine,
                    df=df,
                    table_name=table_name,
                    schema='brz',
                    if_row_exists='update'
                )

                print(
                    f"Success load {table_name} "
                    f"with {len(df)} rows"
                )

            except Exception as e:

                raise AirflowSkipException(
                    f"{table_name} doesn't have new data "
                    f"or failed to read object: {str(e)}"
                )

            finally:
                engine.dispose()

        except AirflowSkipException as e:
            raise e

        except Exception as e:
            raise AirflowException(
                f"Error when loading {table_name}: {str(e)}"
            )