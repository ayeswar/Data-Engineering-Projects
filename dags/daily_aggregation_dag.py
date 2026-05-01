from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'daily_transaction_aggregation',
    default_args=default_args,
    description='Aggregates transaction data daily',
    schedule_interval=None, # Set to None for manual trigger, or '@daily'
    catchup=False,
) as dag:

    create_summary_table = PostgresOperator(
        task_id='create_summary_table',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS daily_category_sales (
                sale_date DATE,
                category VARCHAR(50),
                total_amount DECIMAL(15, 2),
                transaction_count INTEGER,
                PRIMARY KEY (sale_date, category)
            );
        """,
    )

    aggregate_data = PostgresOperator(
        task_id='aggregate_data',
        postgres_conn_id='postgres_default',
        sql="""
            INSERT INTO daily_category_sales (sale_date, category, total_amount, transaction_count)
            SELECT 
                CAST(timestamp AS DATE) as sale_date,
                category,
                SUM(amount) as total_amount,
                COUNT(*) as transaction_count
            FROM transactions
            GROUP BY 1, 2
            ON CONFLICT (sale_date, category) DO UPDATE SET
                total_amount = EXCLUDED.total_amount,
                transaction_count = EXCLUDED.transaction_count;
        """,
    )

    create_summary_table >> aggregate_data
